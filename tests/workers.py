import logging
import sys
import tempfile
import textwrap
from pathlib import Path
from typing import Any
from unittest import TestCase

import dramatiq
from dramatiq.asyncio import EventLoopThread, get_event_loop_thread, set_event_loop_thread
from dramatiq.brokers.stub import StubBroker


class EventLoopThreadMixin:
    """The event loop thread dramatiq's `AsyncIO` middleware runs async actors on, for the duration of a test."""

    def start_event_loop_thread(self: Any) -> EventLoopThread:
        event_loop_thread = EventLoopThread(logging.getLogger('tests'))
        event_loop_thread.start(timeout=1.0)
        set_event_loop_thread(event_loop_thread)
        self.addCleanup(self.stop_event_loop_thread)
        return event_loop_thread

    @staticmethod
    def stop_event_loop_thread() -> None:
        event_loop_thread = get_event_loop_thread()
        if event_loop_thread is not None:
            event_loop_thread.stop()
            event_loop_thread.join()
            set_event_loop_thread(None)


class BrokerTestCase(EventLoopThreadMixin, TestCase):
    """A stub broker as the global one, an event loop thread, and a package of task modules on the import path."""

    package: str

    def setUp(self):
        previous_broker = dramatiq.broker.global_broker
        self.broker = StubBroker()
        dramatiq.set_broker(self.broker)
        self.addCleanup(setattr, dramatiq.broker, 'global_broker', previous_broker)
        self.start_event_loop_thread()

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base_dir = directory.name
        sys.path.insert(0, self.base_dir)
        self.addCleanup(sys.path.remove, self.base_dir)
        self.addCleanup(self.forget_modules)

    def forget_modules(self) -> None:
        for name in [name for name in sys.modules if name == self.package or name.startswith(f'{self.package}.')]:
            del sys.modules[name]

    def write_module(self, module: str, source: str = '') -> None:
        """A package at the dotted path, every package on the way included, with the source in its `__init__`."""
        path = Path(self.base_dir)
        for part in module.split('.'):
            path = path / part
            path.mkdir(exist_ok=True)
            init_file = path / '__init__.py'
            if not init_file.exists():
                init_file.write_text('')
        (path / '__init__.py').write_text(textwrap.dedent(source))
