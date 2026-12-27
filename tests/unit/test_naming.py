"""Names must match the ones .NET Marten gives, exported to ``type_names.json``."""

import json
from pathlib import Path

import pytest

from pymarten import Casing
from pymarten.naming import json_name, pascal, type_alias

NAMES = json.loads((Path(__file__).parents[1] / "compat/schema/type_names.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize(("name", "expected"), NAMES.items())
def test_type_aliases_match_marten(name: str, expected: dict[str, str]) -> None:
    assert {"event": type_alias(name), "aggregate": type_alias(name)} == expected


@pytest.mark.parametrize(
    ("casing", "expected"),
    [(Casing.DEFAULT, "CustomerId"), (Casing.CAMEL, "customerId"), (Casing.SNAKE, "customer_id")],
)
def test_field_names_follow_the_casing(casing: Casing, expected: str) -> None:
    assert json_name("customer_id", casing) == expected


def test_enum_members_become_dotnet_names() -> None:
    assert pascal("SAME_DAY") == "SameDay"
