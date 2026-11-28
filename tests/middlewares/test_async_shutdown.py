import asyncio
from unittest import TestCase

from dddramatiq.middlewares import AsyncShutdown
from tests.workers import EventLoopThreadMixin


class TestAsyncShutdown(EventLoopThreadMixin, TestCase):
    def test_hooks_run_on_the_event_loop_of_the_worker_in_their_order(self):
        # Arrange
        event_loop_thread = self.start_event_loop_thread()
        calls = []

        async def close_producer() -> None:
            calls.append(('producer', asyncio.get_running_loop()))

        async def close_clients() -> None:
            calls.append(('clients', asyncio.get_running_loop()))

        # Act
        AsyncShutdown(close_producer, close_clients).after_worker_shutdown(broker=None, worker=None)

        # Assert
        self.assertEqual([name for name, _ in calls], ['producer', 'clients'])
        self.assertTrue(all(loop is event_loop_thread.loop for _, loop in calls))

    def test_without_the_event_loop_thread_it_refuses(self):
        # Arrange
        async def close_clients() -> None: ...

        # Act & Assert
        with self.assertRaisesRegex(RuntimeError, 'AsyncShutdown must be placed after AsyncIO'):
            AsyncShutdown(close_clients).after_worker_shutdown(broker=None, worker=None)

    def test_no_hooks_is_fine(self):
        # Arrange
        self.start_event_loop_thread()

        # Act & Assert
        AsyncShutdown().after_worker_shutdown(broker=None, worker=None)
