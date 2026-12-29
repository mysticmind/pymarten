"""Pydantic models to and from the JSON that .NET Marten stores.

Pydantic's own JSON differs from System.Text.Json: decimals become strings and durations use ISO 8601, both of which
.NET rejects. Models are therefore written here, strictly in the configured format. Reading is lenient where the
meaning is clear, and leaves validation to Pydantic.
"""

import base64
import json
import re
from collections.abc import Callable, Collection, Iterator, Mapping
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from functools import cache, lru_cache
from ipaddress import IPv4Address, IPv6Address
from json.encoder import encode_basestring
from pathlib import PurePath
from types import NoneType, UnionType
from typing import Annotated, Any, Literal, NamedTuple, NewType, TypeAliasType, Union, get_args, get_origin
from uuid import UUID

from pydantic import AnyUrl, BaseModel, PlainSerializer, RootModel, TypeAdapter, ValidationError, WrapSerializer

from pymarten.errors import ConfigurationError, SerializationError
from pymarten.naming import json_name, pascal
from pymarten.options import EnumStorage, JsonOptions

# .NET's constant TimeSpan format: [-][d.]hh:mm:ss[.fffffff]
_TIMESPAN = re.compile(r"(?P<sign>-)?(?:(?P<days>\d+)\.)?(?P<h>\d{2}):(?P<m>\d{2}):(?P<s>\d{2})(?:\.(?P<f>\d{1,7}))?")


_ENUM_NAMES = "__pymarten_json_names__"

TEXT_LIKE = (AnyUrl, IPv4Address, IPv6Address, PurePath)
"""What is stored as its text. In .NET, the first is a `Uri`."""


def json_names[E: type[Enum]](**names: str) -> Callable[[E], E]:
    """Name members of an enum as .NET does with `[JsonStringEnumMemberName]`, where the JSON has names of enums::

        @json_names(PICK_UP="pick-up")
        class Delivery(Enum):
            HOME = 0
            PICK_UP = 1

    As in .NET, columns with names of enums still have `PickUp`. Queries compare with the right one.
    """

    def name(enum: E) -> E:
        if unknown := names.keys() - enum.__members__.keys():
            raise ConfigurationError(f"{enum.__name__} has no {', '.join(sorted(unknown))}")
        given = {enum.__members__[member].name: text for member, text in names.items()}
        texts = [given.get(member.name, pascal(member.name)) for member in enum]
        if len({text.casefold() for text in texts}) < len(texts) or any(
            pascal(other).casefold() == text.casefold()
            for member, text in given.items()
            for other in given.keys() - {member}
        ):
            raise ConfigurationError(f"two members of {enum.__name__} would have the same name")
        setattr(enum, _ENUM_NAMES, given)
        return enum

    return name


def _json_name_of(member: Enum) -> str:
    names: dict[str, str] = getattr(type(member), _ENUM_NAMES, {})
    return names.get(member.name) or pascal(member.name)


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
        raise SerializationError(f"{cls.__name__} is stored as the value it holds, so it cannot have serializers")


type _Mode = Literal["python", "json"]


@cache
def _own_serializers(cls: type[BaseModel]) -> Mapping[str, _Mode]:
    """The fields that the model writes in a way of its own, and how to ask for that. ``*`` stands for all fields."""
    decorators = cls.__pydantic_decorators__
    found = [
        *(("*", each.info.when_used) for each in decorators.model_serializers.values()),
        *((name, each.info.when_used) for each in decorators.field_serializers.values() for name in each.info.fields),
        *(
            (name, marker.when_used)
            for name, info in cls.model_fields.items()
            for marker in (*info.metadata, *_annotations(info.annotation))
            if isinstance(marker, PlainSerializer | WrapSerializer)
        ),
    ]
    # In the other mode, the values stay what they are, and are written as all others.
    return {name: "json" if when_used.startswith("json") else "python" for name, when_used in found}


def _annotations(annotation: Any) -> Iterator[Any]:
    """Everything that a type or a part of it is annotated with."""
    if get_origin(annotation) is Annotated:
        yield from annotation.__metadata__
    for part in get_args(annotation):
        yield from _annotations(part)


_UNKNOWN = "__pymarten_unknown__"
"""Where a loaded document keeps stored properties that its model does not have.

Like a cached property, it is in the instance's `__dict__`, so it follows copies of the document but takes no part in
comparing or printing it."""


_parse = json.JSONDecoder(parse_float=Decimal).decode

type _Reader = Callable[[Any], Any]
"""Converts a value from JSON, which is not None, to what Pydantic recognises."""


class _WritePlan(NamedTuple):
    names: Mapping[str, str]
    """The JSON names of the fields and computed fields."""
    custom: Mapping[str, _Mode]
    keys: tuple[tuple[str, str, str], ...] | None
    """Each field with its JSON name and that as text, if all of them are written the usual way."""


# What is written most, by its exact type.
_WRITERS: Mapping[type, Callable[[Any], str]] = {
    str: encode_basestring,
    int: int.__repr__,
    bool: lambda value: "true" if value else "false",
    NoneType: lambda _: "null",
    UUID: lambda value: f'"{value}"',
}


class JsonSerializer:
    """Reads and writes Pydantic models in the format of a .NET store with the same options."""

    def __init__(self, options: JsonOptions) -> None:
        self._options = options
        # What is known about each model is found out once.
        self._names: dict[type[BaseModel], Mapping[str, str]] = {}
        self._computed: dict[type[BaseModel], Mapping[str, str]] = {}
        self._known: dict[type[BaseModel], frozenset[str]] = {}
        self._read_plans: dict[type[BaseModel], Mapping[str, tuple[str, _Reader | None] | None]] = {}
        self._write_plans: dict[type[BaseModel], _WritePlan] = {}
        self._aliases: dict[TypeAliasType, _Reader | None] = {}

    @property
    def enums(self) -> EnumStorage:
        return self._options.enums

    @property
    def column_enums(self) -> EnumStorage:
        return self._options.column_enums or self._options.enums

    def name_of(self, model: type[BaseModel], field: str) -> str:
        """The JSON name of a field."""
        return self._field_names(model).get(field) or self._computed_names(model)[field]

    def enum_value(self, value: Enum) -> str | int:
        """The form of an enum in the JSON."""
        return _json_name_of(value) if self.enums is EnumStorage.STRING else self._number_of(value)

    def enum_in_column(self, value: Enum) -> str | int:
        """The form of an enum in a column, where its name is always that of the member."""
        return pascal(value.name) if self.column_enums is EnumStorage.STRING else self._number_of(value)

    def differs_in_columns(self, enum: type[Enum]) -> bool:
        """Whether columns have another form of this enum than the JSON."""
        if self.enums is not self.column_enums:
            return True
        return self.enums is EnumStorage.STRING and bool(getattr(enum, _ENUM_NAMES, None))

    @staticmethod
    def _number_of(value: Enum) -> int:
        if isinstance(value.value, int):
            return int(value.value)
        raise SerializationError(
            f"{type(value).__name__} needs integer values, because enums are stored as integers."
            " To store their names, set `json=JsonOptions(enums=EnumStorage.STRING)` in the StoreOptions"
        )

    def dumps(self, value: object) -> str:
        """Write a value as JSON text. Text, because Python's JSON encoder cannot write an exact decimal."""
        if writer := _WRITERS.get(type(value)):
            return writer(value)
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
            case _ if isinstance(value, TEXT_LIKE):
                return json.dumps(str(value), ensure_ascii=False)
            case Mapping():
                return self._dump_object({self.key_text(key): item for key, item in value.items()})
            case list() | tuple() | Collection():
                return f"[{','.join(map(self.dumps, value))}]"
            case _:
                raise SerializationError(f"cannot write a {type(value).__name__} as JSON")

    def dump_document(self, document: BaseModel, without: str | None) -> str:
        """Write a document as JSON text, except for one of its fields."""
        return self._dump_model(document, without)

    def loads[M: BaseModel](self, model: type[M], text: str, given: Mapping[str, object] | None = None) -> M:
        """Read a model from JSON text, except for the fields whose values are given."""
        return self._validate(model, _parse(text), given)

    def _validate[M: BaseModel](self, model: type[M], data: Any, given: Mapping[str, object] | None) -> M:
        try:
            fields = {**self._to_python(model, data), **given} if given else self._to_python(model, data)
            return model.model_validate(fields, by_name=True, by_alias=False)
        except ValidationError as error:
            raise SerializationError(f"stored JSON is not a valid {model.__name__}: {error}") from error

    def load_document[M: BaseModel](self, model: type[M], text: str, given: Mapping[str, object] | None = None) -> M:
        """Read a model, and remember stored properties it does not know so that saving it does not remove them."""
        data = _parse(text)
        document = self._validate(model, data, given)
        self._keep_unknown(document, data)
        return document

    def load_value(self, annotation: Any, text: str) -> Any:
        """Read a value of any type from JSON text."""
        try:
            data = self._to_python(annotation, _parse(text))
            return TypeAdapter(annotation).validate_python(data, by_name=True, by_alias=False)
        except ValidationError as error:
            raise SerializationError(f"stored JSON is not a valid {annotation}: {error}") from error

    def read_column(self, annotation: Any, value: Any) -> Any:
        """A value from a column, as its enum or value type if it has one."""
        if isinstance(annotation, type) and issubclass(annotation, RootModel):
            return annotation(self.read_column(annotation.model_fields["root"].annotation, value))
        if not (isinstance(annotation, type) and issubclass(annotation, (Enum, *TEXT_LIKE))):
            return value
        return TypeAdapter(annotation).validate_python(self._to_python(annotation, value))

    def _keep_unknown(self, value: object, stored: object) -> None:
        match value, stored:
            case RootModel(), _:
                self._keep_unknown(value.root, stored)
            case BaseModel(), dict():
                model = type(value)
                names = self._field_names(model)
                if (known := self._known.get(model)) is None:
                    known = frozenset({*names, *names.values(), *self._computed_names(model).values()})
                    self._known[model] = known
                if not stored.keys() <= known and value.__pydantic_extra__ is None:
                    value.__dict__[_UNKNOWN] = {key: item for key, item in stored.items() if key not in known}
                for field, name in names.items():
                    if type(item := getattr(value, field)) not in _WRITERS:
                        self._keep_unknown(item, stored.get(name))
            case ((list() | tuple()), list()):
                for item, stored_item in zip(value, stored, strict=False):
                    self._keep_unknown(item, stored_item)
            case dict(), dict():
                for key, item in value.items():
                    self._keep_unknown(item, stored.get(self.key_text(key)))

    def _dump_object(self, items: Mapping[str, object]) -> str:
        body = ",".join([f"{encode_basestring(key)}:{self.dumps(item)}" for key, item in items.items()])
        return f"{{{body}}}"

    def _dump_model(self, model: BaseModel, without: str | None = None) -> str:
        cls = type(model)
        names, custom, keys = self._write_plans.get(cls) or self._write_plan(cls)
        unknown = {**model.__dict__.get(_UNKNOWN, {}), **(model.__pydantic_extra__ or {})}
        if keys is not None and not unknown:
            items = [f"{key}:{self.dumps(getattr(model, field))}" for field, _, key in keys if field != without]
            return f"{{{','.join(items)}}}"
        if "*" in custom:
            written = model.model_dump(mode=custom["*"], exclude=None if without is None else {without})
            if not isinstance(written, dict):
                raise SerializationError(f"the serializer of {cls.__name__} must return a dictionary")
            return self._dump_object({names.get(key, key): value for key, value in written.items()})
        written = {
            names[field]: model.model_dump(mode=custom[field], include={field})[field]
            if field in custom
            else getattr(model, field)
            for field in names
            if field != without
        }
        return self._dump_object({**written, **{key: item for key, item in unknown.items() if key not in written}})

    def _write_plan(self, cls: type[BaseModel]) -> _WritePlan:
        names, custom = {**self._field_names(cls), **self._computed_names(cls)}, _own_serializers(cls)
        # If two fields have one name, the last one counts.
        is_usual = not custom and len(set(names.values())) == len(names)
        keys = tuple((field, name, encode_basestring(name)) for field, name in names.items()) if is_usual else None
        plan = self._write_plans[cls] = _WritePlan(names, custom, keys)
        return plan

    def key_text(self, key: object) -> str:
        """The JSON form of a dictionary key."""
        match key:
            case Enum():
                return _json_name_of(key)  # Also if enums are stored as numbers.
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

    def _field_names(self, model: type[BaseModel]) -> Mapping[str, str]:
        """Each field's JSON name. An explicit alias wins over the configured casing."""
        if (names := self._names.get(model)) is None:
            names = self._names[model] = {
                name: field.serialization_alias or field.alias or json_name(name, self._options.casing)
                for name, field in model.model_fields.items()
            }
        return names

    def _computed_names(self, model: type[BaseModel]) -> Mapping[str, str]:
        """The JSON names of computed fields, which .NET stores too, so that queries can use them."""
        if (names := self._computed.get(model)) is None:
            names = self._computed[model] = {
                name: field.alias or json_name(name, self._options.casing)
                for name, field in model.model_computed_fields.items()
            }
        return names

    def _to_python(self, annotation: Any, value: Any) -> Any:
        """Rename fields, and convert the values whose .NET form Pydantic would not recognise."""
        if value is None:
            return None
        if isinstance(annotation, type) and isinstance(value, dict) and annotation in self._read_plans:
            return self._fields_to_python(annotation, value)
        reader = self._reader(annotation)
        return reader(value) if reader else value

    def _reader(self, annotation: Any) -> _Reader | None:
        """What converts the values of a type, or None if they can stay as they are."""
        if isinstance(annotation, TypeAliasType):
            return self._alias_reader(annotation)
        if isinstance(annotation, NewType):
            return self._reader(annotation.__supertype__)
        origin, args = get_origin(annotation), get_args(annotation)
        if origin is Annotated:
            return self._reader(args[0])
        if origin in (Union, UnionType):
            return self._union_reader(args)
        if isinstance(annotation, type) and issubclass(annotation, RootModel):
            return self._reader(annotation.model_fields["root"].annotation)

        cls = origin or annotation
        from_list = self._list_reader(origin, args) if args else None
        from_dict = self._dict_reader(annotation, cls, args) if isinstance(cls, type) else None
        from_text: _Reader | None = None
        if isinstance(cls, type) and issubclass(cls, Enum):
            from_text = lambda text: _member(cls, text)  # noqa: E731
        elif isinstance(cls, type) and issubclass(cls, timedelta):
            from_text = lambda text: parse_timespan(text) or text  # noqa: E731
        readers = {kind: each for kind, each in ((list, from_list), (dict, from_dict), (str, from_text)) if each}
        if not readers:
            return None

        def read(value: Any) -> Any:
            reader = readers.get(type(value))
            return reader(value) if reader else value

        return read

    def _alias_reader(self, alias: TypeAliasType) -> _Reader | None:
        if alias not in self._aliases:
            # A type can contain itself.
            self._aliases[alias] = lambda value: self._to_python(alias.__value__, value)
            self._aliases[alias] = self._reader(alias.__value__)
        return self._aliases[alias]

    def _list_reader(self, origin: Any, args: tuple[Any, ...]) -> _Reader | None:
        if origin is tuple and args[-1] is not Ellipsis:
            readers = [self._reader(each) for each in args]
            return lambda items: [_read(reader, item) for reader, item in zip(readers, items, strict=False)]
        reader = self._reader(args[0])
        return (lambda items: [_read(reader, item) for item in items]) if reader else None

    def _dict_reader(self, annotation: Any, cls: type, args: tuple[Any, ...]) -> _Reader | None:
        if issubclass(cls, BaseModel):
            return lambda items: self._fields_to_python(annotation, items)
        if len(args) != 2:
            return None
        keys = args[0] if isinstance(args[0], type) and issubclass(args[0], Enum) else None
        reader = self._reader(args[1])
        if keys:
            return lambda items: {_member(keys, key): _read(reader, item) for key, item in items.items()}
        return (lambda items: {key: _read(reader, item) for key, item in items.items()}) if reader else None

    def _fields_to_python(self, model: type[BaseModel], value: dict[str, Any]) -> dict[str, Any]:
        plan = self._read_plans.get(model) or self._read_plan(model)
        fields = {}
        for key, item in value.items():
            if key not in plan:
                fields[key] = item
            elif found := plan[key]:
                name, reader = found
                fields[name] = reader(item) if reader and item is not None else item
        return fields

    def _read_plan(self, model: type[BaseModel]) -> Mapping[str, tuple[str, _Reader | None] | None]:
        """The field for each JSON name, and how to read it. There is None for computed fields, which are not read."""
        if not model.__pydantic_complete__:
            model.model_rebuild(raise_errors=False)
        plan: dict[str, tuple[str, _Reader | None] | None] = {
            stored: (name, self._reader(model.model_fields[name].annotation))
            for name, stored in self._field_names(model).items()
        }
        plan |= dict.fromkeys(self._computed_names(model).values())
        if model.__pydantic_complete__:  # Otherwise, the types of its fields are not known yet.
            self._read_plans[model] = plan
        return plan

    def _union_reader(self, options: tuple[Any, ...]) -> _Reader | None:
        candidates = [option for option in options if option is not NoneType]
        if len(candidates) == 1:
            return self._reader(candidates[0])
        return lambda value: self._best_fit(candidates, value) if isinstance(value, dict | list) else value

    def _best_fit(self, candidates: list[Any], value: dict[str, Any] | list[Any]) -> Any:
        """The value as one of these types: the one that knows most of what is stored, and has most of it."""
        fits: list[tuple[tuple[int, int], Any]] = []
        for candidate in candidates:
            converted = self._to_python(candidate, value)
            try:
                read = TypeAdapter(candidate).validate_python(converted, by_name=True, by_alias=False)
            except ValidationError:
                continue
            score = (0, 0)
            if isinstance(read, BaseModel) and isinstance(value, dict):
                names = {*self._field_names(type(read)).values(), *self._computed_names(type(read)).values()}
                score = (len(value.keys() - names), len(names - value.keys()))
            elif isinstance(value, dict):
                score = (len(value), 0)
            fits.append((score, read))
        # If nothing fits, the model that has this field tells why.
        return min(fits, key=lambda fit: fit[0])[1] if fits else value


def _read(reader: _Reader | None, value: Any) -> Any:
    return reader(value) if reader and value is not None else value


@lru_cache(maxsize=4096)
def _member(enum: type[Enum], name: str) -> Enum | str:
    """The member with this name in the JSON or in a column, or the name itself if there is none."""
    text = name.casefold()
    return next(
        (member for member in enum if text in (_json_name_of(member).casefold(), pascal(member.name).casefold())), name
    )
