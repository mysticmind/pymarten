"""`fields` and `each` without their types.

Type checkers take ``c.name`` for a `str`, which has no ``desc()``. These are for tests of the methods that fields have
all the same. Other code uses the functions, such as ``desc(c.name)``, or `pymarten.col`.
"""

from collections.abc import Callable
from typing import Any

import pymarten

fields: Callable[..., Any] = pymarten.fields
each: Callable[..., Any] = pymarten.each
