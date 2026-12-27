"""The fields that queries can use."""

from typing import Any, cast

from pydantic import BaseModel

from pymarten.documents.expressions import DOCUMENT, Fields
from pymarten.events.expressions import RECORDS
from pymarten.events.model import Event, StreamState


def fields(model: type[BaseModel | Event[Any] | StreamState]) -> Any:  # noqa: ANN401
    """The fields of a document or event type, or of `Event` or `StreamState`, for use in queries."""
    if model in RECORDS:
        return RECORDS[model]
    model = cast("type[BaseModel]", model)
    return Fields(DOCUMENT, model, (), model)
