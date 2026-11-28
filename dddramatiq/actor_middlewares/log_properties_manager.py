from collections.abc import Awaitable, Callable
from typing import Any

from ddutils.scoped_registry import ScopedRegistry

from dddramatiq.actor_middlewares.base import BaseActorMiddleware


class LogPropertiesManagerMiddleware(BaseActorMiddleware):
    """
    Enters the scope of the log properties registry for the run of an actor: the properties are created on enter
    and removed when the run is over, so every log record of the run carries the same ones.
    """

    def __init__(self, log_properties_registry: ScopedRegistry) -> None:
        self.log_properties_registry = log_properties_registry

    async def __call__(self, call_next: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any:
        async with self.log_properties_registry.scope():
            return await call_next(*args, **kwargs)


__all__ = ('LogPropertiesManagerMiddleware',)
