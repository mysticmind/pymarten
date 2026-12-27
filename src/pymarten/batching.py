"""Work through many things a part at a time."""

from collections.abc import AsyncIterable, AsyncIterator, Iterable
from itertools import batched


async def batches[T](items: Iterable[T] | AsyncIterable[T], size: int = 1000) -> AsyncIterator[tuple[T, ...]]:
    if not isinstance(items, AsyncIterable):
        for batch in batched(items, size, strict=False):
            yield batch
        return
    waiting: list[T] = []
    async for item in items:
        waiting.append(item)
        if len(waiting) == size:
            yield tuple(waiting)
            waiting = []
    if waiting:
        yield tuple(waiting)
