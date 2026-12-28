"""Expressions that stand for the fields of a document."""

from typing import Any
from uuid import UUID

import pytest
from pydantic import BaseModel, create_model

from pymarten.documents.expressions import Field, Fields
from tests.loose import fields


def test_every_name_can_be_a_field() -> None:
    """What `Fields` needs itself has names that Pydantic does not allow for a field."""
    names = sorted({name for name in dir(Fields) if not name.startswith("_")} | {"source", "alias", "path", "model"})
    model: type[BaseModel] = create_model("Anything", **dict.fromkeys(names, (str, "")))  # type: ignore[call-overload]
    for name in names:
        field = getattr(fields(model), name)
        assert isinstance(field, Field)
        assert [step.key for step in field.path] == [name]


class Shelf(BaseModel):
    id: UUID
    label: str = ""
    names: list[str] = []
    rows: list[list[int]] = []
    things: list[Any] = []
    prices: dict[str, int] = {}


def test_one_value_is_no_list_of_values() -> None:
    s = fields(Shelf)
    # These would find nothing, or look for single letters.
    with pytest.raises(TypeError, match="use contains_all"):
        s.names.contains(["a"])
    for take, method in (
        (s.label.in_, "in_"),
        (s.label.not_in, "in_"),
        (s.names.contains_all, "contains_all"),
        (s.names.is_subset_of, "is_subset_of"),
        (s.prices.keys().contains_all, "contains_all"),
    ):
        with pytest.raises(TypeError, match=rf"{method}\(\) needs a list"):
            take("abc")
    s.names.contains("a")
    s.rows.contains([1])
    s.things.contains([1])
