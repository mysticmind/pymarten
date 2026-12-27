"""Expressions that stand for the fields of a document."""

from pydantic import BaseModel, create_model

from pymarten import fields
from pymarten.documents.expressions import Field, Fields


def test_every_name_can_be_a_field() -> None:
    """What `Fields` needs itself has names that Pydantic does not allow for a field."""
    names = sorted({name for name in dir(Fields) if not name.startswith("_")} | {"source", "alias", "path", "model"})
    model: type[BaseModel] = create_model("Anything", **dict.fromkeys(names, (str, "")))  # type: ignore[call-overload]
    for name in names:
        field = getattr(fields(model), name)
        assert isinstance(field, Field)
        assert [step.key for step in field.path] == [name]
