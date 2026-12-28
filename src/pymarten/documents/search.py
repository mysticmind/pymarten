"""Full-text search, and the SQL of the indexes for it."""

import logging
import re
from enum import Enum
from typing import Any, override

import sqlalchemy as sa
from sqlalchemy.sql.compiler import SQLCompiler

from pymarten.documents.expressions import (
    Expression,
    column_or_text,
    dialect_of,
    is_text,
    json_text,
    locate,
    root_of,
)
from pymarten.documents.indexes import FullTextIndex, check_configuration
from pymarten.documents.mapping import DocumentMapping
from pymarten.errors import ConfigurationError
from pymarten.serialization import JsonSerializer

logger = logging.getLogger(__name__)

# Text and quoted names are matched first, so that nothing within them counts as a column.
_WORDS = re.compile(r"""'(?:[^']|'')*'|"(?:[^"]|"")*"|(?<![\w.])[a-zA-Z_]\w*(?!\w|\s*\()""")


class TextSearch(Enum):
    """How the text of a search is understood."""

    WEB = "websearch_to_tsquery"
    """As by search engines: ``"exact words" or other -without``. Nothing in it is an error."""
    PLAIN = "plainto_tsquery"
    """All of these words, wherever they are."""
    PHRASE = "phraseto_tsquery"
    """These words, one after the other."""
    PREFIX = "prefix"
    """Words that start with these."""
    RAW = "to_tsquery"
    """The syntax of PostgreSQL itself: ``fox & (snow | ice) & !desert``."""


class TextMatch(Expression):
    """The condition that a document has this text. Its `rank` tells how well it matches."""

    inherit_cache = False
    type: sa.types.TypeEngine[Any] = sa.Boolean()

    def __init__(self, document: Any, text: str, mode: TextSearch, config: str) -> None:  # noqa: ANN401
        root = root_of(document)
        if root is None:
            raise ConfigurationError("text_search looks at documents: text_search(fields(Article), ...)")
        check_configuration(config)
        self._alias, self._model = root
        self._config = config
        self._function = mode
        if mode is TextSearch.PREFIX:
            escaped = (word.replace("\\", "\\\\").replace("'", "''") for word in text.split())
            text = " & ".join(f"'{word}':*" for word in escaped)
        self._text = sa.literal(text, sa.Text())

    @property
    def rank(self) -> TextRank:
        """How well a document matches, for ``order_by(match.rank.desc())``."""
        return TextRank(self)

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        return f"{self.vector(compiler, **kw)} @@ {self.query(compiler, **kw)}"

    def vector(self, compiler: SQLCompiler, **kw: Any) -> str:  # noqa: ANN401
        """The words of a document, exactly as they are in the index."""
        alias, contents = locate(self._alias, self._model, kw.get("contents"))
        if not isinstance(contents, DocumentMapping):
            raise ConfigurationError("only documents can be searched for text")
        found = [index for index in contents.indexes if isinstance(index, FullTextIndex)]
        fitting = [index for index in found if index.config == self._config]
        if len(fitting) > 1:
            raise ConfigurationError(
                f"{contents.model.__name__} has several full-text indexes with the configuration {self._config!r},"
                " so it is not clear which fields to search"
            )
        search, known = (contents.model, self._config), dialect_of(compiler).searches_without_index
        if found and not fitting and search not in known:
            known.add(search)
            logger.warning(
                "%s has no full-text index with the configuration %r, only %s. Searching all of its text without one.",
                contents.model.__name__,
                self._config,
                ", ".join(sorted({repr(index.config) for index in found})),
            )
        index = fitting[0] if fitting else FullTextIndex(config=self._config)
        return vector_sql(contents, index, dialect_of(compiler).serializer, alias).replace("%", "%%")

    def query(self, compiler: SQLCompiler, **kw: Any) -> str:  # noqa: ANN401
        function = TextSearch.RAW if self._function is TextSearch.PREFIX else self._function
        return f"{function.value}('{self._config}'::regconfig, {compiler.process(self._text, **kw)})"


class TextRank(Expression):
    """How well a document matches a search."""

    inherit_cache = False
    type: sa.types.TypeEngine[Any] = sa.Float()

    def __init__(self, match: TextMatch) -> None:
        self._match = match

    @override
    def write(self, compiler: SQLCompiler, **kw: Any) -> str:
        return f"ts_rank({self._match.vector(compiler, **kw)}, {self._match.query(compiler, **kw)})"


def text_search(
    document: Any,  # noqa: ANN401
    text: str,
    *,
    mode: TextSearch = TextSearch.WEB,
    config: str = "english",
) -> TextMatch:
    """Find documents by their words::

        a = fields(Article)
        match = text_search(a, "snow fox")
        await session.query(Article).where(match).order_by(match.rank.desc()).to_list()

    This looks at the fields of the `FullTextIndex` with the same `config`, or at all text if there is none.
    """
    return TextMatch(document, text, mode, config)


def vector_sql(
    mapping: DocumentMapping[Any], index: FullTextIndex, serializer: JsonSerializer, alias: str | None = None
) -> str:
    """The words of a document that an index has."""
    # The words of a list are those of its JSON, even if it also has a column.
    fields = [
        (column_or_text if is_text(mapping, field) else json_text)(mapping, field, serializer, alias)
        for field in index.fields
    ]
    if index.weights:
        weights = (index.weights[field].value for field in index.fields)
        return " || ".join(
            f"setweight(to_tsvector('{index.config}', coalesce({text}, '')), '{weight}')"
            for text, weight in zip(fields, weights, strict=True)
        )
    if index.sql is not None:
        text = _with_alias(mapping, index.sql, alias)
    else:
        text = " || ' ' || ".join(f"({text})" for text in fields) or (f"{alias}.data" if alias else "data")
    return f"to_tsvector('{index.config}'::regconfig, {f'({text})' if fields or index.sql else text})"


def _with_alias(mapping: DocumentMapping[Any], text: str, alias: str | None) -> str:
    """The same expression in a query, where other tables can have columns with these names, too."""
    if alias is None:
        return text
    columns = {"id", "data", *mapping.duplicated_columns}
    return _WORDS.sub(
        lambda found: f"{alias}.{found[0]}" if found[0].strip('"') in columns else found[0],
        text,
    )
