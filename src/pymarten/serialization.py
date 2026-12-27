"""Pydantic models to and from the JSON that .NET Marten stores.

Pydantic's own JSON differs from System.Text.Json: decimals become strings and durations use ISO 8601, both of which
.NET rejects. Models are therefore written here, strictly in the configured format. Reading is lenient where the
meaning is clear, and leaves validation to Pydantic.
"""

import base64
import json
import re
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from types import UnionType
from typing import Annotated, Any, TypeAliasType, Union, get_args, get_origin
from uuid import UUID

from pydantic import BaseModel, ValidationError

from pymarten.errors import SerializationError
from pymarten.naming import json_name, pascal
from pymarten.options import EnumStorage, JsonOptions

# .NET's constant TimeSpan format: [-][d.]hh:mm:ss[.fffffff]
_TIMESPAN = re.compile(r"(?P<sign>-)?(?:(?P<days>\d+)\.)?(?P<h>\d{2}):(?P<m>\d{2}):(?P<s>\d{2})(?:\.(?P<f>\d{1,7}))?")


def format_timespan(value: timedelta) -> str:
    sign, value = ("-", -value) if value < timedelta() else ("", value)
    minutes, seconds = divmod(value.seconds, 60)
    hours, minutes = divmod(minutes, 60)
    days = f"{value.days}." if value.days else ""
    fraction = f".{value.microseconds:06}0" if value.microseconds else ""
    return f"{sign}{days}{hours:02}:{minutes:02}:{seconds:02}{fraction}"


def parse_timespan(text: str) -> timedelta | None:
    if (match := _TIMESPAN.fullmatch(text)) is None:
        return None
    value = timedelta(
        days=int(match["days"] or 0),
        hours=int(match["h"]),
        minutes=int(match["m"]),
        seconds=int(match["s"]),
        microseconds=int((match["f"] or "").ljust(7, "0")[:6]),
    )
    return -value if match["sign"] else value


class JsonSerializer:
    """Reads and writes Pydantic models in the format of a .NET store with the same options."""

    def __init__(self, options: JsonOptions) -> None:
        self._options = options

    def dumps(self, value: object) -> str:
        """Write a value as JSON text. Text, because Python's JSON encoder cannot write an exact decimal."""
        match value:
            case Enum():
                return self._dump_enum(value)
            case None | bool() | int() | str():
                return json.dumps(value, ensure_ascii=False)
            case BaseModel():
                return self._dump_model(value)
            case float() | Decimal():
                return self._dump_number(value)
            case UUID():
                return f'"{value}"'
            case datetime():
                if value.tzinfo is None:
                    raise SerializationError(f"{value!r} has no time zone")
                return f'"{value.isoformat()}"'
            case date() | time():
                return f'"{value.isoformat()}"'
            case timedelta():
                return f'"{format_timespan(value)}"'
            case bytes():
                return f'"{base64.b64encode(value).decode()}"'
            case Mapping():
                return self._dump_object({self._dump_key(key): item for key, item in value.items()})
            case list() | tuple() | set() | frozenset():
                return f"[{','.join(map(self.dumps, value))}]"
            case _:
                raise SerializationError(f"cannot write a {type(value).__name__} as JSON")

    def loads[M: BaseModel](self, model: type[M], text: str) -> M:
        """Read a model from JSON text."""
        data = json.loads(text, parse_float=Decimal)
        try:
            return model.model_validate(self._to_python(model, data), by_name=True, by_alias=False)
        except ValidationError as error:
            raise SerializationError(f"stored JSON is not a valid {model.__name__}: {error}") from error

    def _dump_object(self, items: Mapping[str, object]) -> str:
        body = ",".join(f"{json.dumps(key, ensure_ascii=False)}:{self.dumps(item)}" for key, item in items.items())
        return f"{{{body}}}"

    def _dump_model(self, model: BaseModel) -> str:
        cls = type(model)
        decorators = cls.__pydantic_decorators__
        if decorators.field_serializers or decorators.model_serializers:
            raise SerializationError(f"{cls.__name__} has custom Pydantic serializers, which are not supported yet")
        names = self._field_names(cls)
        return self._dump_object({names[field]: getattr(model, field) for field in names})

    def _dump_key(self, key: object) -> str:
        match key:
            case Enum():
                raise SerializationError("enum dictionary keys are not supported yet")
            case str():
                return key
            case int() | UUID():
                return str(key)
            case _:
                raise SerializationError(f"cannot use a {type(key).__name__} as a JSON key")

    def _dump_enum(self, value: Enum) -> str:
        if self._options.enums is EnumStorage.STRING:
            return json.dumps(pascal(value.name))
        if isinstance(value.value, int):
            return str(int(value.value))
        raise SerializationError(f"{type(value).__name__} needs integer values, because enums are stored as integers")

    @staticmethod
    def _dump_number(value: float | Decimal) -> str:
        number = Decimal(repr(value)) if isinstance(value, float) else value
        if not number.is_finite():
            raise SerializationError(f"{value} has no JSON form")
        return repr(value) if isinstance(value, float) else format(number, "f")

    def _field_names(self, model: type[BaseModel]) -> dict[str, str]:
        """Each field's JSON name. An explicit alias wins over the configured casing."""
        return {
            name: field.serialization_alias or field.alias or json_name(name, self._options.casing)
            for name, field in model.model_fields.items()
        }

    def _to_python(self, annotation: Any, value: Any) -> Any:
        """Rename fields, and convert the values whose .NET form Pydantic would not recognise."""
        if value is None:
            return None
        if isinstance(annotation, TypeAliasType):
            return self._to_python(annotation.__value__, value)

        origin, args = get_origin(annotation), get_args(annotation)
        if origin is Annotated:
            return self._to_python(args[0], value)
        if origin in (Union, UnionType):
            return self._union_to_python(args, value)
        if isinstance(value, list) and args:
            if origin is tuple and args[-1] is not Ellipsis:
                return [self._to_python(a, v) for a, v in zip(args, value, strict=False)]
            return [self._to_python(args[0], item) for item in value]

        cls = origin or annotation
        if not isinstance(cls, type):
            return value
        if isinstance(value, dict):
            if issubclass(cls, BaseModel):
                return self._fields_to_python(annotation, value)
            return {key: self._to_python(args[1], item) for key, item in value.items()} if len(args) == 2 else value
        if isinstance(value, str) and issubclass(cls, Enum):
            return next((member for member in cls if pascal(member.name).casefold() == value.casefold()), value)
        if isinstance(value, str) and issubclass(cls, timedelta):
            return parse_timespan(value) or value
        return value

    def _fields_to_python(self, model: type[BaseModel], value: dict[str, Any]) -> dict[str, Any]:
        fields = {stored: name for name, stored in self._field_names(model).items()}
        return {
            fields.get(key, key): self._to_python(model.model_fields[fields[key]].annotation, item)
            if key in fields
            else item
            for key, item in value.items()
        }

    def _union_to_python(self, options: tuple[Any, ...], value: Any) -> Any:
        candidates = [option for option in options if option is not type(None)]
        if len(candidates) == 1:
            return self._to_python(candidates[0], value)
        if isinstance(value, dict) and any(isinstance(c, type) and issubclass(c, BaseModel) for c in candidates):
            raise SerializationError("fields that can be one of several models are not supported yet")
        return value
