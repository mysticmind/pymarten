"""Names as Marten derives them."""

from itertools import pairwise

from pymarten.options import Casing


def _starts_word(previous: str, current: str, following: str) -> bool:
    # Marten treats digits like capitals: Order2Placed -> order_2_placed, but OrderV2 -> order_v2.
    if previous.isalnum() != current.isalnum():
        return True
    if previous.islower():
        return current.isupper() or current.isdigit()
    return current.isupper() and following.islower()


def type_alias(name: str) -> str:
    """The alias Marten stores for an event or aggregate type: ``OrderShipped`` becomes ``order_shipped``."""
    starts = [i for i in range(1, len(name)) if _starts_word(name[i - 1], name[i], name[i + 1 : i + 2])]
    words = [name[start:end] for start, end in pairwise([0, *starts, len(name)])]
    return "_".join(words).lower()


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
