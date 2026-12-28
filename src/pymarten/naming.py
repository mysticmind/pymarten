"""Names as Marten derives them."""

import re
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from itertools import pairwise
from typing import Annotated, Any, get_args, get_origin
from uuid import UUID

from pydantic import BaseModel

from pymarten.options import Casing

MAX_IDENTIFIER = 63

_RESERVED_WORDS = """
    all analyse analyze and any array as asc asymmetric authorization binary both case cast check collate collation
    column concurrently constraint create cross current_catalog current_date current_role current_schema current_time
    current_timestamp current_user default deferrable desc distinct do else end except false fetch for foreign freeze
    from full grant group having ilike in initially inner intersect into is isnull join lateral leading left like limit
    localtime localtimestamp natural not notnull null offset on only or order outer overlaps placing primary references
    returning right select session_user similar some symmetric system_user table tablesample then to trailing true union
    unique user using variadic verbose when where window with
"""
_RESERVED = frozenset(_RESERVED_WORDS.split())
"""What PostgreSQL 18 does not take as the name of a column."""

type Location = tuple[str, str]
"""The schema and the name of a table."""


def column_name(name: str) -> str:
    """The name of a column in SQL. After the name of a table and a dot, it can be used as it is."""
    return f'"{name}"' if name.lower() in _RESERVED else name


def _starts_word(previous: str, current: str, following: str) -> bool:
    # Marten treats digits and underscores like capitals: Order2Placed -> order_2_placed, but OrderV2 -> order_v2.
    return not current.islower() and (previous.islower() or following.islower())


def type_alias(name: str) -> str:
    """The alias Marten stores for an event, aggregate or subclass: ``OrderShipped`` becomes ``order_shipped``."""
    starts = [i for i in range(1, len(name)) if _starts_word(name[i - 1], name[i], name[i + 1 : i + 2])]
    words = [name[start:end] for start, end in pairwise([0, *starts, len(name)])]
    return "_".join(words).lower()


def event_alias(event_type: type[BaseModel]) -> str:
    """The name .NET Marten stores for an event type. It leaves that of a generic one as it is in C#."""
    generic = event_type.__pydantic_generic_metadata__
    if generic["origin"] is None:
        return type_alias(event_type.__name__)
    return _csharp_name(event_type)


def aggregate_alias(aggregate_type: type[BaseModel]) -> str:
    """The name .NET Marten stores for the type of a stream. The rules are those of events."""
    return event_alias(aggregate_type)


def nested_event_alias(event_type: type[BaseModel]) -> str:
    """The name .NET Marten stores with `EventNamingStyle.SmarterTypeName`: `user_events.created` for a nested class.

    If that is nested in another one in turn, only the innermost counts.
    """
    *_, outer, _ = ["", *_nesting(event_type)]
    return f"{type_alias(outer)}.{event_alias(event_type)}" if outer else event_alias(event_type)


def document_name(model: type[BaseModel]) -> str:
    """What .NET Marten names a table after: the class, and only the innermost of those around it."""
    *_, outer, _ = ["", *_nesting(model)]
    name = re.sub(r"[<>]", "", _dotnet_name(model)).replace(",", "_")
    return f"{outer}_{name}" if outer else name


def runtime_name(model: type[BaseModel]) -> str:
    """The name of a class in .NET, where that of a generic one only tells how many arguments it has."""
    generic = model.__pydantic_generic_metadata__
    if generic["origin"] is None:
        return model.__name__
    return f"{generic['origin'].__name__}`{len(generic['args'])}"


def _dotnet_name(value: Any) -> str:  # noqa: ANN401
    """The name of a type in .NET, which C# calls something else at times."""
    if get_origin(value) is Annotated:
        plain, *markers = get_args(value)
        return "Int64" if plain is int and markers else _dotnet_name(plain)
    if name := _DOTNET.get(value) or _CSHARP.get(value):
        return name
    generic = getattr(value, "__pydantic_generic_metadata__", None)
    args = generic["args"] if generic else get_args(value)
    origin = get_origin(value)
    name = _CSHARP.get(origin) or _nesting(origin or value)[-1]
    return f"{name}<{','.join(map(_dotnet_name, args))}>" if args else name


_DOTNET: dict[object, str] = {str: "String", int: "Int32", bool: "Boolean"}

_CSHARP: dict[object, str] = {
    str: "string",
    int: "int",
    bool: "bool",
    float: "double",
    Decimal: "Decimal",  # Not `decimal`, for whatever reason.
    UUID: "Guid",
    datetime: "DateTimeOffset",
    date: "DateOnly",
    time: "TimeOnly",
    timedelta: "TimeSpan",
    list: "List",
    dict: "Dictionary",
}


def _nesting(value: type) -> list[str]:
    """The name of a class after those that it is nested in, but not the functions."""
    generic = getattr(value, "__pydantic_generic_metadata__", None)
    if generic and generic["origin"] is not None:
        value = generic["origin"]
    return value.__qualname__.rpartition("<locals>.")[2].split(".")


def _csharp_name(value: Any) -> str:  # noqa: ANN401
    """What C# calls a type, as far as that can be known."""
    if get_origin(value) is Annotated:
        plain, *markers = get_args(value)
        return "long" if plain is int and markers else _csharp_name(plain)
    if name := _CSHARP.get(value):
        return name
    generic = getattr(value, "__pydantic_generic_metadata__", None)
    args = generic["args"] if generic else get_args(value)
    origin = get_origin(value)
    name = _CSHARP.get(origin) or ".".join(_nesting(origin or value))
    return f"{name}<{', '.join(map(_csharp_name, args))}>" if args else name


def shorten(name: str) -> str:
    """Fit a name into the 63 characters that PostgreSQL allows, ending in a hash that keeps it distinct."""
    if len(name) <= MAX_IDENTIFIER:
        return name
    digest = 2166136261  # FNV-1a, over UTF-16 as in .NET
    encoded = name.encode("utf-16-le")
    for i in range(0, len(encoded), 2):
        digest = ((digest ^ int.from_bytes(encoded[i : i + 2], "little")) * 16777619) & 0xFFFFFFFF
    return f"{name[: MAX_IDENTIFIER - 5]}_{digest & 0xFFFF:04x}"


def pascal(name: str) -> str:
    """The .NET form of a Python name: ``customer_id`` or ``SAME_DAY`` becomes ``CustomerId`` or ``SameDay``."""
    return "".join(word[:1].upper() + word[1:].lower() for word in name.split("_"))


def json_name(field: str, casing: Casing) -> str:
    """The JSON property for a Python field."""
    match casing:
        case Casing.SNAKE:
            return field
        case Casing.CAMEL:
            name = pascal(field)
            return name[:1].lower() + name[1:]
        case Casing.DEFAULT:
            return pascal(field)
