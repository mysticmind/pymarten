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
from typing import Annotated, Any, NewType, TypeAliasType, Union, get_args, get_origin
from uuid import UUID

from pydantic import BaseModel, RootModel, TypeAdapter, ValidationError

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


def _check_serializers(cls: type[BaseModel]) -> None:
    decorators = cls.__pydantic_decorators__
    if decorators.field_serializers or decorators.model_serializers:
        raise SerializationError(f"{cls.__name__} has custom Pydantic serializers, which are not supported yet")


_UNKNOWN = "__pymarten_unknown__"
"""Where a loaded document keeps stored properties that its model does not have.

Like a cached property, it is in the instance's `__dict__`, so it follows copies of the document but takes no part in
comparing or printing it."""


class JsonSerializer:
    """Reads and writes Pydantic models in the format of a .NET store with the same options."""

    def __init__(self, options: JsonOptions) -> None:
        self._options = options

    @property
    def enums(self) -> EnumStorage:
        return self._options.enums

    def name_of(self, model: type[BaseModel], field: str) -> str:
        """The JSON name of a field."""
        return self._field_names(model)[field]

    def enum_value(self, value: Enum) -> str | int:
        """The stored form of an enum."""
        if self._options.enums is EnumStorage.STRING:
            return pascal(value.name)
        if isinstance(value.value, int):
            return int(value.value)
        raise SerializationError(f"{type(value).__name__} needs integer values, because enums are stored as integers")

    def dumps(self, value: object) -> str:
        """Write a value as JSON text. Text, because Python's JSON encoder cannot write an exact decimal."""
        match value:
            case Enum():
                return json.dumps(self.enum_value(value), ensure_ascii=False)
            case None | bool() | int() | str():
                return json.dumps(value, ensure_ascii=False)
            case RootModel():
                _check_serializers(type(value))
                return self.dumps(value.root)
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
                return self._dump_object({self.key_text(key): item for key, item in value.items()})
            case list() | tuple() | set() | frozenset():
                return f"[{','.join(map(self.dumps, value))}]"
            case _:
                raise SerializationError(f"cannot write a {type(value).__name__} as JSON")

    def dump_document(self, document: BaseModel, without: str | None) -> str:
        """Write a document as JSON text, except for one of its fields."""
        return self._dump_model(document, without)

    def loads[M: BaseModel](self, model: type[M], text: str, given: Mapping[str, object] | None = None) -> M:
        """Read a model from JSON text, except for the fields whose values are given."""
        data = json.loads(text, parse_float=Decimal)
        try:
            fields = {**self._to_python(model, data), **given} if given else self._to_python(model, data)
            return model.model_validate(fields, by_name=True, by_alias=False)
        except ValidationError as error:
            raise SerializationError(f"stored JSON is not a valid {model.__name__}: {error}") from error

    def load_document[M: BaseModel](self, model: type[M], text: str, given: Mapping[str, object] | None = None) -> M:
        """Read a model, and remember stored properties it does not know so that saving it does not remove them."""
        document = self.loads(model, text, given)
        self._keep_unknown(document, json.loads(text, parse_float=Decimal))
        return document

    def load_value(self, annotation: Any, text: str) -> Any:
        """Read a value of any type from JSON text."""
        try:
            data = self._to_python(annotation, json.loads(text, parse_float=Decimal))
            return TypeAdapter(annotation).validate_python(data, by_name=True, by_alias=False)
        except ValidationError as error:
            raise SerializationError(f"stored JSON is not a valid {annotation}: {error}") from error

    def read_column(self, annotation: Any, value: Any) -> Any:
        """A value from a column, as its enum or value type if it has one."""
        if isinstance(annotation, type) and issubclass(annotation, RootModel):
            return annotation(self.read_column(annotation.model_fields["root"].annotation, value))
        if not (isinstance(annotation, type) and issubclass(annotation, Enum)):
            return value
        return TypeAdapter(annotation).validate_python(self._to_python(annotation, value))

    def _keep_unknown(self, value: object, stored: object) -> None:
        match value, stored:
            case RootModel(), _:
                self._keep_unknown(value.root, stored)
            case BaseModel(), dict():
                model = type(value)
                names = self._field_names(model)
                known = {*names, *names.values()}
                unknown = {key: item for key, item in stored.items() if key not in known}
                if unknown and value.__pydantic_extra__ is None:
                    value.__dict__[_UNKNOWN] = unknown
                for field, name in names.items():
                    self._keep_unknown(getattr(value, field), stored.get(name))
            case ((list() | tuple()), list()):
                for item, stored_item in zip(value, stored, strict=False):
                    self._keep_unknown(item, stored_item)
            case dict(), dict():
                for key, item in value.items():
                    self._keep_unknown(item, stored.get(str(key)))

    def _dump_object(self, items: Mapping[str, object]) -> str:
        body = ",".join(f"{json.dumps(key, ensure_ascii=False)}:{self.dumps(item)}" for key, item in items.items())
        return f"{{{body}}}"

    def _dump_model(self, model: BaseModel, without: str | None = None) -> str:
        cls = type(model)
        _check_serializers(cls)
        names = self._field_names(cls)
        items = {names[field]: getattr(model, field) for field in names if field != without}
        unknown = {**model.__dict__.get(_UNKNOWN, {}), **(model.__pydantic_extra__ or {})}
        return self._dump_object({**items, **{key: item for key, item in unknown.items() if key not in items}})

    def key_text(self, key: object) -> str:
        """The JSON form of a dictionary key."""
        match key:
            case Enum():
                raise SerializationError("enum dictionary keys are not supported yet")
            case str():
                return key
            case int() | UUID():
                return str(key)
            case date() if not isinstance(key, datetime):
                return key.isoformat()
            case RootModel():
                return self.key_text(key.root)
            case _:
                raise SerializationError(f"cannot use a {type(key).__name__} as a JSON key")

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
        if isinstance(annotation, NewType):
            return self._to_python(annotation.__supertype__, value)

        origin, args = get_origin(annotation), get_args(annotation)
        if origin is Annotated:
            return self._to_python(args[0], value)
        if origin in (Union, UnionType):
            return self._union_to_python(args, value)
        if isinstance(annotation, type) and issubclass(annotation, RootModel):
            return self._to_python(annotation.model_fields["root"].annotation, value)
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
