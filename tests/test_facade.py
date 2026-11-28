from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from dramatiq import Message
from dramatiq.errors import ActorNotFound

from dddramatiq.actor_middlewares import BaseActorMiddleware
from dddramatiq.facade import BaseDramatiqFacade
from tests.workers import BrokerTestCase

CALLS: list[str] = []

ORDER_TASKS = """
    import dramatiq

    from dddramatiq.decorators import cron


    @dramatiq.actor(queue_name='orders', priority=5, max_retries=3)
    async def order_create_task(order_id: int, note: str = '') -> dict:
        return {'order_id': order_id, 'note': note}


    @cron('*/5 * * * *')
    @dramatiq.actor
    async def order_expire_periodic_task() -> None: ...
"""
PROFILE_TASKS = """
    import dramatiq


    @dramatiq.actor
    async def profile_sync_task(profile_id: str) -> str:
        return profile_id
"""


class Recording(BaseActorMiddleware):
    def __init__(self, name: str) -> None:
        self.name = name

    async def __call__(self, call_next: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any:
        CALLS.append(f'{self.name} in')
        result = await call_next(*args, **kwargs)
        CALLS.append(f'{self.name} out')
        return result


class TestDeclaration(BrokerTestCase):
    package = 'declared_app'

    def test_base_dir_and_module_pattern_are_required(self):
        # Act & Assert
        with self.assertRaisesRegex(ValueError, '`base_dir` class attribute must be set'):

            class NoBaseDir(BaseDramatiqFacade):
                module_pattern = 'app.*.tasks'

        with self.assertRaisesRegex(ValueError, '`module_pattern` class attribute must be set'):

            class NoPattern(BaseDramatiqFacade):
                base_dir = '/tmp'


class TestFacade(BrokerTestCase):
    package = 'facade_app'

    def setUp(self):
        super().setUp()
        CALLS.clear()
        self.write_module('facade_app.order_context.infrastructure.ports.tasks', ORDER_TASKS)
        self.write_module('facade_app.profile_context.infrastructure.ports.tasks', PROFILE_TASKS)
        self.write_module('facade_app.empty_context.infrastructure.ports')

        class Facade(BaseDramatiqFacade):
            base_dir = self.base_dir
            module_pattern = 'facade_app.*.infrastructure.ports.tasks'
            actor_middlewares = (Recording('outer'), Recording('inner'))

        self.facade = Facade()

    def read_message(self, queue_name: str) -> Message:
        return Message.decode(self.broker.queues[queue_name].get_nowait())

    def test_task_modules_are_found_by_the_pattern(self):
        # Act
        modules = sorted(self.facade.get_tasks_modules())

        # Assert: a context without a tasks package is not among them
        self.assertEqual(
            modules,
            [
                'facade_app.order_context.infrastructure.ports.tasks',
                'facade_app.profile_context.infrastructure.ports.tasks',
            ],
        )

    def test_pattern_without_a_wildcard_is_one_module(self):
        # Arrange
        class OneContextFacade(BaseDramatiqFacade):
            base_dir = self.base_dir
            module_pattern = 'facade_app.order_context.infrastructure.ports.tasks'

        class NowhereFacade(BaseDramatiqFacade):
            base_dir = self.base_dir
            module_pattern = 'facade_app.*.tasks'

        # Act & Assert
        self.assertEqual(list(OneContextFacade().get_tasks_modules()), ['facade_app.order_context.infrastructure.ports.tasks'])
        self.assertEqual(list(NowhereFacade().get_tasks_modules()), [])

    def test_setup_registers_the_actors_of_every_module(self):
        # Act
        self.facade.setup_tasks()

        # Assert
        self.assertEqual(set(self.broker.actors), {'order_create_task', 'order_expire_periodic_task', 'profile_sync_task'})

    def test_actor_runs_inside_the_middlewares_in_their_order(self):
        # Act
        result = self.facade.run_task_sync('order_create_task', 7, note='gift')

        # Assert: the first middleware is the outermost
        self.assertEqual(result, {'order_id': 7, 'note': 'gift'})
        self.assertEqual(CALLS, ['outer in', 'inner in', 'inner out', 'outer out'])

    def test_setup_runs_once(self):
        # Act
        self.facade.setup_tasks()
        self.facade.setup_tasks()
        self.facade.run_task_sync('profile_sync_task', 'p-1')

        # Assert: the middlewares wrap an actor once
        self.assertEqual(CALLS, ['outer in', 'inner in', 'inner out', 'outer out'])

    def test_another_facade_does_not_wrap_the_actors_again(self):
        # Arrange
        class SecondFacade(BaseDramatiqFacade):
            base_dir = self.base_dir
            module_pattern = 'facade_app.*.infrastructure.ports.tasks'
            actor_middlewares = (Recording('second'),)

        self.facade.setup_tasks()

        # Act
        SecondFacade().run_task_sync('profile_sync_task', 'p-1')

        # Assert: the actors keep the middlewares of the facade that set them up first
        self.assertEqual(CALLS, ['outer in', 'inner in', 'inner out', 'outer out'])

    def test_sync_actor_is_refused_by_name(self):
        # Arrange
        self.write_module(
            'facade_app.legacy_context.infrastructure.ports.tasks',
            """
            import dramatiq


            @dramatiq.actor
            def legacy_sync_task() -> None: ...
            """,
        )

        # Act & Assert
        with self.assertRaisesRegex(TypeError, "Actor 'legacy_sync_task' must be an async function"):
            self.facade.setup_tasks()

    def test_first_use_sets_the_tasks_up(self):
        # Act: no `setup_tasks()` before
        self.facade.send_task('profile_sync_task', 'p-1')

        # Assert
        self.assertEqual(self.read_message('default').args, ('p-1',))

    def test_sent_task_is_a_message_with_the_options_of_its_actor(self):
        # Act
        self.facade.send_task('order_create_task', 7, note='gift')

        # Assert
        message = self.read_message('orders')
        self.assertEqual((message.actor_name, message.queue_name), ('order_create_task', 'orders'))
        self.assertEqual((message.args, message.kwargs), ((7,), {'note': 'gift'}))
        self.assertEqual((message.options['max_retries'], message.options['priority']), (3, 5))

    def test_arguments_are_sent_the_way_json_carries_them(self):
        # Act
        self.facade.send_task('order_create_task', 7, note=('a', 'b'))

        # Assert: a tuple arrives as a list, as it would from a real broker
        self.assertEqual(self.read_message('orders').kwargs, {'note': ['a', 'b']})

    def test_argument_json_cannot_carry_is_refused(self):
        # Act & Assert
        with self.assertRaises(TypeError):
            self.facade.send_task('order_create_task', object())

    def test_delayed_task_goes_to_the_delay_queue(self):
        # Act
        self.facade.send_task('profile_sync_task', 'p-1', delay=timedelta(seconds=2))
        self.facade.send_task('profile_sync_task', 'p-2', delay=500)
        self.facade.send_task('profile_sync_task', 'p-3', delay=0)

        # Assert: a timedelta is milliseconds, no delay is the queue itself
        delayed = [self.read_message('default.DQ') for _ in range(2)]
        self.assertEqual([message.args for message in delayed], [('p-1',), ('p-2',)])
        self.assertTrue(all('eta' in message.options for message in delayed))
        self.assertEqual(self.read_message('default').args, ('p-3',))

    def test_positional_arguments_all_go_to_the_task(self):
        # Act: a number right after the name is an argument, not a delay
        self.facade.send_task('order_create_task', 7, 'gift')

        # Assert
        message = self.read_message('orders')
        self.assertEqual(message.args, (7, 'gift'))
        self.assertNotIn('eta', message.options)

    def test_unknown_task_is_refused(self):
        # Act & Assert
        with self.assertRaises(ActorNotFound):
            self.facade.send_task('nowhere_task')

    def test_cron_jobs_are_the_actors_marked_with_cron(self):
        # Act
        jobs = list(self.facade.get_cron_jobs())

        # Assert
        module = 'facade_app.order_context.infrastructure.ports.tasks'
        self.assertEqual(
            jobs, [(f'{module}:order_expire_periodic_task.send', '*/5 * * * *', f'{module}.order_expire_periodic_task')]
        )

    def test_broker_is_the_global_one(self):
        # Act & Assert
        self.assertIs(self.facade.broker, self.broker)
