# MIT License - Copyright (c) 2026 Salih Cantekin. See LICENSE.
"""The asyncio version of :func:`ruvio.with_fallback`."""

from __future__ import annotations

from typing import Awaitable, Callable, TypeVar

from ..errors import is_outage

_T = TypeVar("_T")


async def with_fallback(call: Callable[[], Awaitable[_T]], fallback: Callable[[Exception], Awaitable[_T]]) -> _T:
    """Awaits ``call`` and, when it fails because of an outage (:func:`ruvio.is_outage`), awaits ``fallback``.

    Every other exception and a cancelled task reach the caller. A write that timed out or lost its
    connection may already have run on the server, so a fallback that writes the same data elsewhere can
    apply it twice.

    Example:
        >>> name = await with_fallback(lambda: r.get("user:1:name"), lambda error: load_name(1))

    Args:
        call: Returns the awaitable Ruvio call.
        fallback: Returns the awaitable to use during an outage; it gets the outage error, to log it.

    Returns:
        The result of ``call``, or of ``fallback`` during an outage.
    """
    try:
        return await call()
    except Exception as error:
        if not is_outage(error):
            raise
        return await fallback(error)
