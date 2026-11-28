import asyncio
import json
import os
import tempfile
import time
import urllib.error
import urllib.request
from http.server import HTTPServer
from threading import Thread
from types import SimpleNamespace
from typing import Any
from unittest import TestCase
from unittest.mock import patch

from dddramatiq.middlewares import HealthCheck, health_check
from tests.workers import EventLoopThreadMixin

MODULE = 'dddramatiq.middlewares.health_check'
STALE = 60


class HealthDirTestCase(EventLoopThreadMixin, TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.health_dir = directory.name
        for name, value in (('HEALTH_DIR', self.health_dir), ('HEALTH_STALE_THRESHOLD', STALE)):
            patcher = patch(f'{MODULE}.{name}', value)
            patcher.start()
            self.addCleanup(patcher.stop)
        health_check._shutting_down.clear()
        self.addCleanup(health_check._shutting_down.clear)

    def path(self, name: str) -> str:
        return os.path.join(self.health_dir, name)

    def write(self, name: str, content: str) -> None:
        with open(self.path(name), 'w') as file:
            file.write(content)


class TestCheckHealth(HealthDirTestCase):
    def test_no_worker_files_is_unhealthy(self):
        # Act & Assert
        self.assertEqual(
            health_check._check_health(),
            (False, {'status': 'unhealthy', 'errors': ['no worker files found'], 'workers': {}}),
        )

    def test_fresh_pings_are_healthy(self):
        # Arrange
        self.write('worker-10', str(time.time() - 5))
        self.write('worker-11', str(time.time()))

        # Act
        ok, result = health_check._check_health()

        # Assert
        self.assertTrue(ok)
        self.assertEqual((result['status'], result['errors']), ('healthy', []))
        self.assertTrue(result['workers']['worker-10']['healthy'])
        self.assertIn(result['workers']['worker-10']['last_ping_age_s'], (5, 6))

    def test_stale_or_unreadable_ping_is_unhealthy(self):
        # Arrange
        self.write('worker-10', str(time.time()))
        self.write('worker-11', str(time.time() - STALE - 30))
        self.write('worker-12', 'not a moment')

        # Act
        ok, result = health_check._check_health()

        # Assert
        self.assertFalse(ok)
        self.assertEqual(result['status'], 'unhealthy')
        stale, unreadable = sorted(result['errors'])
        self.assertRegex(stale, r'^worker-11: stale \(9[0-2]s\)$')
        self.assertEqual(unreadable, 'worker-12: unreadable')
        self.assertEqual(result['workers']['worker-12'], {'healthy': False, 'error': 'unreadable'})
        self.assertTrue(result['workers']['worker-10']['healthy'])

    def test_cleanup_removes_what_a_crashed_worker_left(self):
        # Arrange
        self.write('worker-10', str(time.time()))
        self.write('worker-11', str(time.time() - STALE - 1))
        self.write('worker-12', 'not a moment')

        # Act
        removed = health_check._cleanup_stale_files()

        # Assert
        self.assertEqual(sorted(removed), ['worker-11', 'worker-12'])
        self.assertEqual(os.listdir(self.health_dir), ['worker-10'])


class TestHealthServer(HealthDirTestCase):
    def setUp(self):
        super().setUp()
        self.server = HTTPServer(('127.0.0.1', 0), health_check._HealthHandler)
        thread = Thread(target=self.server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def get(self, path: str) -> tuple[int, dict]:
        url = f'http://127.0.0.1:{self.server.server_port}{path}'
        try:
            with urllib.request.urlopen(url, timeout=5) as response:  # noqa: S310
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            with error:
                body = error.read()
            return error.code, json.loads(body) if body else {}

    def test_probes_answer_200_while_the_workers_ping(self):
        # Arrange
        self.write('worker-10', str(time.time()))

        # Act & Assert
        for path in ('/livez', '/readyz', '/startupz'):
            status, body = self.get(path)
            self.assertEqual((status, body['status']), (200, 'healthy'), path)

    def test_probes_answer_503_with_the_reasons(self):
        # Act
        status, body = self.get('/livez')

        # Assert
        self.assertEqual((status, body), (503, {'status': 'unhealthy', 'errors': ['no worker files found'], 'workers': {}}))

    def test_other_paths_are_not_found(self):
        # Act & Assert
        self.assertEqual(self.get('/metrics'), (404, {}))


class TestHealthCheck(HealthDirTestCase):
    def setUp(self):
        super().setUp()
        patcher = patch(f'{MODULE}.HEALTH_PING_INTERVAL', 0.02)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.middleware = HealthCheck()
        self.ping_file = self.path(f'worker-{os.getpid()}')
        # The pinger threads are kept, to wait for them to finish: one left running would ping into the next test
        self.pingers: list[Thread] = []
        patcher = patch(f'{MODULE}.Thread', self.start_tracked)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(self.stop_pingers)

    def start_tracked(self, *args: Any, **kwargs: Any) -> Thread:
        thread = Thread(*args, **kwargs)
        self.pingers.append(thread)
        return thread

    def stop_pingers(self) -> None:
        health_check._shutting_down.set()
        for thread in self.pingers:
            thread.join(timeout=5)

    def wait_for(self, condition, timeout: float = 2.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if condition():
                return True
            time.sleep(0.01)
        return False

    def worker(self, *alive: bool) -> SimpleNamespace:
        return SimpleNamespace(workers=[SimpleNamespace(is_alive=lambda state=state: state) for state in alive])

    def test_server_is_a_fork_of_the_worker(self):
        # Act & Assert
        self.assertEqual(self.middleware.forks, [health_check._run_health_server])

    def test_healthy_worker_keeps_writing_its_ping(self):
        # Arrange
        self.start_event_loop_thread()

        # Act
        self.middleware.after_worker_boot(broker=None, worker=self.worker(True, True))

        # Assert
        self.assertTrue(self.wait_for(lambda: os.path.exists(self.ping_file)))
        with open(self.ping_file) as file:
            self.assertAlmostEqual(float(file.read()), time.time(), delta=5)
        self.stop_pingers()
        self.assertEqual(os.listdir(self.health_dir), [os.path.basename(self.ping_file)])

    def test_first_ping_does_not_wait_for_the_interval(self):
        # Arrange: an interval no test would wait out
        self.start_event_loop_thread()

        # Act
        with patch(f'{MODULE}.HEALTH_PING_INTERVAL', 60):
            started = time.time()
            self.middleware.after_worker_boot(broker=None, worker=self.worker(True))
            appeared = self.wait_for(lambda: os.path.exists(self.ping_file))
            self.stop_pingers()

        # Assert
        self.assertTrue(appeared)
        self.assertLess(time.time() - started, 5)

    def test_worker_with_a_dead_thread_does_not_ping(self):
        # Arrange
        self.start_event_loop_thread()

        # Act
        with self.assertLogs(MODULE, level='WARNING') as captured:
            self.middleware.after_worker_boot(broker=None, worker=self.worker(True, False))
            self.assertTrue(self.wait_for(lambda: bool(captured.records)))
            self.stop_pingers()

        # Assert
        self.assertIn('Dead worker threads detected: 1/2', captured.records[0].getMessage())
        self.assertFalse(os.path.exists(self.ping_file))

    def test_worker_whose_event_loop_does_not_answer_does_not_ping(self):
        # Arrange: a loop that is not running never completes the ping
        stuck_loop = asyncio.new_event_loop()
        self.addCleanup(stuck_loop.close)
        self.addCleanup(stuck_loop.run_until_complete, asyncio.sleep(0.05))

        # Act
        with (
            patch(f'{MODULE}.get_event_loop_thread', return_value=SimpleNamespace(loop=stuck_loop)),
            self.assertLogs(MODULE, level='WARNING') as captured,
        ):
            self.middleware.after_worker_boot(broker=None, worker=self.worker(True))
            self.assertTrue(self.wait_for(lambda: bool(captured.records)))
            self.stop_pingers()

        # Assert
        self.assertIn('Event loop ping failed', captured.records[0].getMessage())
        self.assertFalse(os.path.exists(self.ping_file))

    def test_worker_without_an_event_loop_does_not_ping(self):
        # Act
        self.middleware.after_worker_boot(broker=None, worker=self.worker(True))
        time.sleep(0.1)

        # Assert
        self.assertFalse(os.path.exists(self.ping_file))

    def test_shutdown_stops_the_pings_and_removes_the_file(self):
        # Arrange
        self.start_event_loop_thread()
        self.middleware.after_worker_boot(broker=None, worker=self.worker(True))
        self.assertTrue(self.wait_for(lambda: os.path.exists(self.ping_file)))

        # Act
        self.middleware.before_worker_shutdown(broker=None, worker=None)
        for thread in self.pingers:
            thread.join(timeout=5)
        self.middleware.after_worker_shutdown(broker=None, worker=None)

        # Assert: the pinger has stopped, nothing writes the file again
        self.assertFalse(any(thread.is_alive() for thread in self.pingers))
        self.assertFalse(os.path.exists(self.ping_file))

    def test_shutdown_of_a_worker_that_never_pinged_is_fine(self):
        # Act & Assert
        self.middleware.after_worker_shutdown(broker=None, worker=None)


class TestRunHealthServer(HealthDirTestCase):
    def test_server_cleans_up_serves_and_stops_on_interrupt(self):
        # Arrange
        self.write('worker-11', 'not a moment')
        server = SimpleNamespace(calls=[])
        server.serve_forever = lambda: (_ for _ in ()).throw(KeyboardInterrupt)
        server.shutdown = lambda: server.calls.append('shutdown')

        # Act
        with patch(f'{MODULE}.HTTPServer', return_value=server) as http_server, patch(f'{MODULE}.HEALTH_PORT', 9999):
            result = health_check._run_health_server()

        # Assert
        self.assertEqual(result, 0)
        self.assertEqual(http_server.call_args.args[0], ('0.0.0.0', 9999))  # noqa: S104
        self.assertEqual(server.calls, ['shutdown'])
        self.assertEqual(os.listdir(self.health_dir), [])
