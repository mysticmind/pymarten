"""Names as Marten derives them."""

from itertools import pairwise

from pydantic import BaseModel

from pymarten.options import Casing

MAX_IDENTIFIER = 63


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


def _csharp_name(value: type) -> str:
    generic = getattr(value, "__pydantic_generic_metadata__", None)
    if not generic or generic["origin"] is None:
        return value.__name__
    return f"{generic['origin'].__name__}<{', '.join(map(_csharp_name, generic['args']))}>"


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
