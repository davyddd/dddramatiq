CRONTAB_ATTRIBUTE = '__crontab__'


def cron(crontab: str):
    """
    Marks an actor as periodic: `BaseDramatiqFacade.get_cron_jobs()` yields it with this crontab, for a scheduler
    to send it by.

        @cron('*/1 * * * *')
        @dramatiq.actor
        async def some_cron_task(): ...
    """

    def decorator(func):
        setattr(func, CRONTAB_ATTRIBUTE, crontab)
        return func

    return decorator


__all__ = ('CRONTAB_ATTRIBUTE', 'cron')
