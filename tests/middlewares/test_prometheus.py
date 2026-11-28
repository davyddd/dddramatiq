import os
from types import SimpleNamespace
from unittest import TestCase

from dramatiq.common import current_millis
from dramatiq.middleware import prometheus

from dddramatiq.middlewares import PrometheusMetrics


def message(**options) -> SimpleNamespace:
    return SimpleNamespace(
        queue_name='orders',
        actor_name='order_create_task',
        message_id='m-1',
        message_timestamp=current_millis() - 250,
        options=options,
    )


class TestPrometheusMetrics(TestCase):
    def setUp(self):
        os.makedirs(prometheus.DB_PATH, exist_ok=True)
        self.middleware = PrometheusMetrics()
        self.middleware.after_process_boot(broker=None)
        self.labels = {'queue_name': 'orders', 'actor_name': 'order_create_task'}

    def enqueued(self) -> float:
        return self.middleware.messages_enqueued.labels(**self.labels)._value.get()

    def queue_time(self) -> tuple[float, float]:
        histogram = self.middleware.queue_time.labels(**self.labels)
        return sum(bucket.get() for bucket in histogram._buckets), histogram._sum.get()

    def test_enqueued_messages_are_counted_once(self):
        # Arrange: the values outlive a middleware, they belong to the process
        before = self.enqueued()

        # Act
        self.middleware.after_enqueue(None, message(), delay=None)
        self.middleware.after_enqueue(None, message(), delay=5000)
        self.middleware.after_enqueue(None, message(retries=1), delay=None)

        # Assert: a retry is the same message again
        self.assertEqual(self.enqueued() - before, 2)

    def test_queue_time_is_observed_for_first_attempts(self):
        # Arrange
        count_before, total_before = self.queue_time()

        # Act
        self.middleware.before_process_message(None, message())

        # Assert
        count, total = self.queue_time()
        self.assertEqual(count - count_before, 1)
        self.assertGreaterEqual(total - total_before, 250)
        self.assertLess(total - total_before, 5000)

    def test_queue_time_skips_retries_and_delayed_messages(self):
        # Arrange
        before = self.queue_time()

        # Act
        self.middleware.before_process_message(None, message(retries=1))
        self.middleware.before_process_message(None, message(eta=current_millis()))

        # Assert
        self.assertEqual(self.queue_time(), before)

    def test_hooks_before_the_process_booted_do_nothing(self):
        # Arrange: the parent's own metrics exist, the added ones do not yet
        middleware = PrometheusMetrics()
        prometheus.Prometheus.after_process_boot(middleware, broker=None)

        # Act & Assert
        middleware.after_enqueue(None, message(), delay=None)
        middleware.before_process_message(None, message())
        self.assertFalse(hasattr(middleware, 'messages_enqueued'))
