"""Storage parameters of tables, such as `fillfactor`."""

import re
from collections.abc import Mapping
from decimal import Decimal

from pymarten.errors import ConfigurationError

_MIN_FILL_FACTOR, _MAX_FILL_FACTOR = 10, 100

type StorageValue = bool | int | float | Decimal | str


def storage_parameters(given: Mapping[str, StorageValue]) -> dict[str, str]:
    """The parameters as PostgreSQL wants them."""
    result = {}
    for name, value in given.items():
        text = str(value).lower() if isinstance(value, bool) else str(value)
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", name) or not re.fullmatch(r"[\w.+-]+", text):
            raise ConfigurationError(f"{name} = {value!r} is not a storage parameter")
        if name == "fillfactor" and not (text.isdecimal() and _MIN_FILL_FACTOR <= int(text) <= _MAX_FILL_FACTOR):
            raise ConfigurationError(f"the fill factor must be from {_MIN_FILL_FACTOR} to {_MAX_FILL_FACTOR}")
        result[name] = text
    return result


def written(parameters: Mapping[str, str]) -> str:
    return ", ".join(f"{name} = {value}" for name, value in parameters.items())
