from unittest import TestCase

from dddramatiq.decorators import cron
from dddramatiq.decorators.cron_decorator import CRONTAB_ATTRIBUTE


class TestCron(TestCase):
    def test_cron_marks_the_function_and_returns_it(self):
        # Arrange
        async def task() -> None: ...

        # Act
        marked = cron('*/1 * * * *')(task)

        # Assert
        self.assertIs(marked, task)
        self.assertEqual(getattr(task, CRONTAB_ATTRIBUTE), '*/1 * * * *')
