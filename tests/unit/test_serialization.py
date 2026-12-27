from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from enum import IntEnum
from uuid import UUID

import pytest
from pydantic import BaseModel, Field, field_serializer

from pymarten import Casing, EnumStorage, JsonOptions, SerializationError
from pymarten.serialization import JsonSerializer, format_timespan, parse_timespan

SAMPLE_ID = UUID("0190a5b4-0000-7000-8000-000000000001")


class Priority(IntEnum):
    NORMAL = 0
    SAME_DAY = 2


class Address(BaseModel):
    street_name: str


class Order(BaseModel):
    customer_id: UUID
    total: Decimal
    priority: Priority
    window: timedelta | None = None
    addresses: list[Address] = []
    by_label: dict[str, Address] = {}
    order_id: int = Field(default=1, alias="OrderID")


ORDER = Order.model_construct(
    customer_id=SAMPLE_ID,
    total=Decimal("12345678901234567890.10"),
    priority=Priority.SAME_DAY,
    window=timedelta(hours=1),
    addresses=[Address(street_name="Mount Road")],
    by_label={"home_address": Address(street_name="Été")},
    order_id=7,
)


def test_writes_the_default_dotnet_format() -> None:
    assert JsonSerializer(JsonOptions()).dumps(ORDER) == (
        '{"CustomerId":"0190a5b4-0000-7000-8000-000000000001","Total":12345678901234567890.10,"Priority":2,'
        '"Window":"01:00:00","Addresses":[{"StreetName":"Mount Road"}],'
        '"ByLabel":{"home_address":{"StreetName":"Été"}},"OrderID":7}'
    )


@pytest.mark.parametrize("casing", Casing)
@pytest.mark.parametrize("enums", EnumStorage)
def test_round_trips_with_every_setting(casing: Casing, enums: EnumStorage) -> None:
    serializer = JsonSerializer(JsonOptions(casing=casing, enums=enums))

    assert serializer.loads(Order, serializer.dumps(ORDER)) == ORDER


def test_enums_can_be_stored_as_names() -> None:
    assert JsonSerializer(JsonOptions(enums=EnumStorage.STRING)).dumps(Priority.SAME_DAY) == '"SameDay"'


@pytest.mark.parametrize("stored", ["2", '"SameDay"'])
def test_reads_an_enum_in_either_form(stored: str) -> None:
    class Holder(BaseModel):
        priority: Priority

    assert JsonSerializer(JsonOptions()).loads(Holder, f'{{"Priority":{stored}}}').priority is Priority.SAME_DAY


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (timedelta(), "00:00:00"),
        (timedelta(days=1, hours=2, minutes=3, seconds=4, microseconds=500_000), "1.02:03:04.5000000"),
        (-timedelta(minutes=5), "-00:05:00"),
    ],
)
def test_timespans_use_the_dotnet_format(value: timedelta, text: str) -> None:
    assert format_timespan(value) == text
    assert parse_timespan(text) == value


def test_reads_the_extra_digit_of_a_dotnet_timestamp() -> None:
    class Holder(BaseModel):
        at: datetime

    loaded = JsonSerializer(JsonOptions()).loads(Holder, '{"At":"2026-12-27T10:00:00.1234567+05:30"}')

    assert loaded.at == datetime(2026, 12, 27, 10, 0, 0, 123456, tzinfo=timezone(timedelta(hours=5, minutes=30)))


def test_writes_dates_and_times() -> None:
    serializer = JsonSerializer(JsonOptions())

    assert serializer.dumps(date(2026, 12, 27)) == '"2026-12-27"'
    assert serializer.dumps(datetime(2026, 12, 27, 10, tzinfo=UTC)) == '"2026-12-27T10:00:00+00:00"'


@pytest.mark.parametrize("value", [datetime(2026, 1, 1), float("nan"), Decimal("Infinity"), object()])  # noqa: DTZ001
def test_refuses_values_without_a_safe_form(value: object) -> None:
    with pytest.raises(SerializationError):
        JsonSerializer(JsonOptions()).dumps(value)


def test_refuses_custom_serializers_rather_than_ignoring_them() -> None:
    class Custom(BaseModel):
        name: str

        @field_serializer("name")
        def _shout(self, name: str) -> str:
            return name.upper()

    with pytest.raises(SerializationError, match="custom Pydantic serializers"):
        JsonSerializer(JsonOptions()).dumps(Custom(name="a"))


def test_reports_json_that_does_not_fit_the_model() -> None:
    with pytest.raises(SerializationError, match="not a valid Address"):
        JsonSerializer(JsonOptions()).loads(Address, "{}")
