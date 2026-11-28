from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from functools import wraps
from typing import Any


class BaseActorMiddleware(ABC):
    """
    A layer around every actor of a facade: `__call__` gets the next callable, the actor itself or the middleware
    below, and the arguments the actor was sent. Listed in `BaseDramatiqFacade.actor_middlewares`, the first one
    is the outermost.
    """

    @abstractmethod
    async def __call__(self, call_next: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any: ...

    def wrap(self, func: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
        @wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            return await self(func, *args, **kwargs)

        return wrapper


__all__ = ('BaseActorMiddleware',)
