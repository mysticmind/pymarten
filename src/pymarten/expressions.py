"""The fields that queries can use."""

import re
from typing import Any, cast

from pydantic import BaseModel

from pymarten.documents.expressions import DOCUMENT, EACH, Fields, Items
from pymarten.errors import ConfigurationError
from pymarten.events.expressions import RECORDS
from pymarten.events.model import Event, StreamState


def fields(model: type[BaseModel | Event[Any] | StreamState], *, alias: str | None = None) -> Any:  # noqa: ANN401
    """The fields of a document or event type, or of `Event` or `StreamState`, for use in queries.

    With an `alias`, they are those of a document type that is joined under this name.
    """
    if model in RECORDS:
        if alias is not None:
            raise ConfigurationError("events and streams cannot be joined, so they need no alias")
        return RECORDS[model]
    if alias is not None:
        _check_alias(alias)
    model = cast("type[BaseModel]", model)
    return Fields(alias or DOCUMENT, model, (), model)


def each(items: Any, *, alias: str | None = None) -> Any:  # noqa: ANN401
    """Stands for each item of a list in a document, once a query joins it::

        line = each(o.lines)
        session.query(Order).join(line).select(o.id, line.product, line.quantity)

    To join a list twice, give one of them an alias.
    """
    if not isinstance(items, Items):
        raise ConfigurationError("each() needs a list in a document, such as fields(Order).lines")
    if alias is not None:
        _check_alias(alias)
    return items.each(alias)


def _check_alias(alias: str) -> None:
    ours = re.fullmatch(rf"d\d*|i|i_.*|{EACH}.*", alias)
    if ours or not re.fullmatch(r"[a-z][a-z0-9_]*", alias):
        raise ConfigurationError(f"{alias!r} cannot be an alias; use a longer name in lower-case letters")
