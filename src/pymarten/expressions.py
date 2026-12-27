"""The fields that queries can use."""

import re
from typing import Any, cast

from pydantic import BaseModel

from pymarten.documents.expressions import DOCUMENT, Fields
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
    if alias is not None and (not re.fullmatch(r"[a-z]\w*", alias, re.ASCII) or re.fullmatch(r"d\d*|i+", alias)):
        raise ConfigurationError(f"{alias!r} cannot be an alias; use lower-case letters, but not only 'd' or 'i'")
    model = cast("type[BaseModel]", model)
    return Fields(alias or DOCUMENT, model, (), model)
