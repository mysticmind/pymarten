"""Projections get copies of the events that the daemon has read, so that one cannot change what another sees."""

from datetime import UTC, datetime

from pydantic import BaseModel, PrivateAttr

from pymarten.events.context import _is_flat


class Flat(BaseModel):
    name: str
    at: datetime | None = None


class Nested(BaseModel):
    names: list[str]


class Private(BaseModel):
    name: str
    _seen: list[str] = PrivateAttr(default_factory=list)


class Open(BaseModel, extra="allow"):
    name: str


def test_only_models_whose_values_cannot_change_are_copied_simply() -> None:
    assert _is_flat(Flat(name="a", at=datetime.now(UTC)))
    assert not _is_flat(Nested(names=["a"]))
    assert not _is_flat(Private(name="a"))
    assert not _is_flat(Open.model_validate({"name": "a", "tags": ["b"]}))
