import asyncio
import logging
from typing import Any, cast
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock, call, patch

from ddutils.scoped_registry import ScopedRegistry, execution_scope
from dramatiq import Retry
from pydantic import BaseModel

from dddramatiq.actor_middlewares import (
    BaseActorMiddleware,
    LogPropertiesManagerMiddleware,
    SentryTagsMiddleware,
    TaskLoggingMiddleware,
)

LOGGER = 'dddramatiq.actor_middlewares.task_logging'
GET_CURRENT_SCOPE = 'dddramatiq.actor_middlewares.sentry_tags.sentry_sdk.get_current_scope'


class Worker(BaseModel):
    host: str | None = None
    queue: str = 'default'


class LogProperties(BaseModel):
    request_id: str = 'run-1'
    worker: Worker = Worker()


def build_registry() -> ScopedRegistry[LogProperties]:
    return ScopedRegistry[LogProperties](create_func=LogProperties, scope_func=execution_scope('log_properties'))


async def order_create_task(order_id: int, note: str = '', tags: list | None = None) -> dict:  # noqa: ARG001
    return {'order_id': order_id}


class TestBaseActorMiddleware(IsolatedAsyncioTestCase):
    async def test_wrap_keeps_the_function_and_calls_through_the_middleware(self):
        # Arrange
        class Doubling(BaseActorMiddleware):
            async def __call__(self, call_next, *args: Any, **kwargs: Any) -> Any:
                return [await call_next(*args, **kwargs)] * 2

        # Act
        wrapped = Doubling().wrap(order_create_task)

        # Assert
        self.assertEqual(getattr(wrapped, '__name__', None), 'order_create_task')
        self.assertEqual(await wrapped(7, note='gift'), [{'order_id': 7}, {'order_id': 7}])


class TestLogPropertiesManagerMiddleware(IsolatedAsyncioTestCase):
    async def test_properties_live_for_the_run(self):
        # Arrange
        registry = build_registry()
        seen = []

        async def task() -> str:
            seen.append(registry.get())
            return 'done'

        # Act
        result = await LogPropertiesManagerMiddleware(registry)(task)

        # Assert: the same object inside the run, nothing after it
        self.assertEqual(result, 'done')
        self.assertIsInstance(seen[0], LogProperties)
        self.assertEqual(registry.registry, {})

    async def test_properties_are_removed_when_the_run_fails(self):
        # Arrange
        registry = build_registry()

        async def task() -> None:
            raise RuntimeError('boom')

        # Act & Assert
        with self.assertRaisesRegex(RuntimeError, 'boom'):
            await LogPropertiesManagerMiddleware(registry)(task)
        self.assertEqual(registry.registry, {})


class TestSentryTagsMiddleware(IsolatedAsyncioTestCase):
    async def test_properties_become_tags_of_the_sentry_scope(self):
        # Arrange
        registry = build_registry()
        manager, tags = LogPropertiesManagerMiddleware(registry), SentryTagsMiddleware(registry)
        sentry_scope = MagicMock()

        # Act
        with patch(GET_CURRENT_SCOPE, return_value=sentry_scope):
            result = await manager(tags.wrap(order_create_task), 7)

        # Assert: nested fields are flattened, `None` is left out
        self.assertEqual(result, {'order_id': 7})
        self.assertEqual(sentry_scope.set_tag.call_args_list, [call('request_id', 'run-1'), call('worker.queue', 'default')])

    async def test_no_properties_no_tags(self):
        # Arrange: a registry scoped to the task, with nothing set in it
        registry = ScopedRegistry[LogProperties](create_func=LogProperties, scope_func=asyncio.current_task)
        sentry_scope = MagicMock()

        # Act
        with patch(GET_CURRENT_SCOPE, return_value=sentry_scope):
            result = await SentryTagsMiddleware(registry)(order_create_task, 7)

        # Assert
        self.assertEqual(result, {'order_id': 7})
        sentry_scope.set_tag.assert_not_called()

    def test_registry_of_a_model_is_required(self):
        # Arrange
        registry = ScopedRegistry[dict](create_func=dict, scope_func=asyncio.current_task)

        # Act & Assert
        with self.assertRaisesRegex(TypeError, 'Expected ScopedRegistry\\[BaseModel\\]'):
            SentryTagsMiddleware(registry)


class TestTaskLoggingMiddleware(IsolatedAsyncioTestCase):
    def setUp(self):
        self.middleware = TaskLoggingMiddleware()

    async def run_logged(self, task: Any, *args: Any, **kwargs: Any) -> tuple[Any, list[dict]]:
        with self.assertLogs(LOGGER, level=logging.INFO) as captured:
            result = await self.middleware(task, *args, **kwargs)
        return result, [cast('dict', record.msg) for record in captured.records]

    async def test_start_and_finish_are_logged_with_the_scalar_arguments(self):
        # Act
        result, logs = await self.run_logged(order_create_task, 7, note='gift', tags=['a'])

        # Assert: the list is left out, positional arguments get their names
        self.assertEqual(result, {'order_id': 7})
        self.assertEqual(
            logs,
            [
                {'message': 'Started task order_create_task', 'order_id': 7, 'note': 'gift'},
                {'message': 'Finished task order_create_task', 'result': {'order_id': 7}, 'order_id': 7, 'note': 'gift'},
            ],
        )

    async def test_no_result_is_not_logged(self):
        # Arrange
        async def cleanup_task() -> None: ...

        # Act
        _, logs = await self.run_logged(cleanup_task)

        # Assert
        self.assertEqual(logs, [{'message': 'Started task cleanup_task'}, {'message': 'Finished task cleanup_task'}])

    async def test_failure_is_logged_and_raised(self):
        # Arrange
        async def failing_task(order_id: int) -> None:  # noqa: ARG001
            raise RuntimeError('boom')

        # Act
        with self.assertLogs(LOGGER, level=logging.INFO) as captured, self.assertRaisesRegex(RuntimeError, 'boom'):
            await self.middleware(failing_task, 7)

        # Assert
        self.assertEqual(
            [record.msg for record in captured.records],
            [{'message': 'Started task failing_task', 'order_id': 7}, {'message': 'Failed task failing_task', 'order_id': 7}],
        )

    async def test_retry_is_not_a_failure(self):
        # Arrange
        async def retrying_task() -> None:
            raise Retry

        # Act
        with self.assertLogs(LOGGER, level=logging.INFO) as captured, self.assertRaises(Retry):
            await self.middleware(retrying_task)

        # Assert
        self.assertEqual([record.msg for record in captured.records], [{'message': 'Started task retrying_task'}])

    async def test_arguments_that_cannot_be_named_are_reported_and_skipped(self):
        # Arrange: more positional arguments than the function names
        async def bare_task(*args: Any) -> None: ...

        del bare_task.__annotations__['args']
        del bare_task.__annotations__['return']

        class Unreadable:
            __name__ = 'unreadable_task'

            @property
            def __annotations__(self) -> dict:
                raise RuntimeError('no annotations')

            async def __call__(self) -> None: ...

        # Act
        _, bare_logs = await self.run_logged(bare_task, 1, 2)
        _, unreadable_logs = await self.run_logged(Unreadable())

        # Assert
        self.assertEqual(bare_logs[0], {'message': 'Started task bare_task'})
        self.assertEqual(unreadable_logs[0], {'message': 'Getting params in dramatiq task failed', 'error': 'no annotations'})
        self.assertEqual(unreadable_logs[1], {'message': 'Started task unreadable_task'})
