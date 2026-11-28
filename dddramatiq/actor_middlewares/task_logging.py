import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from dramatiq import Retry

from dddramatiq.actor_middlewares.base import BaseActorMiddleware

logger = logging.getLogger(__name__)

DEFAULT_MAX_RESULT_LOG_SIZE = 1000  # characters of the result's repr

_COLLECTIONS = (list, tuple, set, dict)


def _get_filtered_params(fn: Callable, args: tuple, kwargs: dict) -> dict:
    """The arguments of a run under the names of the parameters they are bound to, collections left out."""
    try:
        params = inspect.signature(fn).bind_partial(*args, **kwargs).arguments
        return {name: value for name, value in params.items() if not isinstance(value, _COLLECTIONS)}
    except Exception as e:  # noqa: BLE001
        logger.error({'message': 'Getting params in dramatiq task failed', 'error': str(e)})
        return {}


class TaskLoggingMiddleware(BaseActorMiddleware):
    """
    Logs the start and the end of every actor run as a dict: `Started task <name>`, then `Finished task <name>`
    with the result when there is one, or `Failed task <name>` with the error. The scalar arguments of the run
    are added to each record under their names; lists, tuples, sets and dicts are left out.

    A result whose repr is longer than `max_result_log_size` characters is logged by its type and that size.
    A failure is a warning, without the traceback: the error itself is logged by dramatiq, with the traceback,
    and a second ERROR record would be a second event for whatever collects them. A `Retry` is not a failure.
    """

    def __init__(self, max_result_log_size: int = DEFAULT_MAX_RESULT_LOG_SIZE) -> None:
        self.max_result_log_size = max_result_log_size

    async def __call__(self, call_next: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any:
        task_name = call_next.__name__  # ty: ignore[unresolved-attribute]
        params = _get_filtered_params(call_next, args, kwargs)

        logger.info({'message': f'Started task {task_name}', **params})
        try:
            result = await call_next(*args, **kwargs)
        except Retry:
            raise
        except Exception as e:
            logger.warning({'message': f'Failed task {task_name}', 'error': repr(e), **params})
            raise

        logger.info({'message': f'Finished task {task_name}', **self._get_result_log(result), **params})
        return result

    def _get_result_log(self, result: Any) -> dict:
        if result is None:
            return {}
        size = len(repr(result))
        if size > self.max_result_log_size:
            return {'result': {'type': type(result).__name__, 'size': size}}
        return {'result': result}


__all__ = ('DEFAULT_MAX_RESULT_LOG_SIZE', 'TaskLoggingMiddleware')
