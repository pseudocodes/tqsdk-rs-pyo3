"""TqNotify（Python 3.10.4 `lib/notify.py` 的行为，代码重新写过）。

构造时通知表里已有的全部通知计为未读；内部任务在通知表有新条目的那一轮之后、下一次 wait_update 开始时运行，
之后 `get_notifies()` 才能取到这些通知（与原版相同的延迟）。
"""


class TqNotify:
    def __init__(self, api) -> None:
        self._api = api
        self._notify = api._notify_table
        self._unread = [k for k in self._notify]
        self._processed = set(self._notify)
        self._task = api.create_task(self._run())

    async def _run(self):
        async with self._api.register_update_notify(self._notify) as chan:
            async for _ in chan:
                current = list(self._notify)
                self._unread.extend(k for k in current if k not in self._processed)
                self._processed = set(current)

    def get_notifies(self):
        notifies = [self._notify[k] for k in self._unread if k in self._notify]
        self._unread = []
        return notifies
