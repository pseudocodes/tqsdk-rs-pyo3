"""最小调度器：在 api 的事件循环上运行任务，直到空闲。

"空闲"的判断照 Python 3.10.4 `baseApi.TqBaseApi`：给事件循环的 `call_soon` 计数，排入一个检查回调后运行
一轮；一轮之内没有新的 `call_soon` 即为空闲。由 api 创建的根任务未捕获的异常在下一次运行时抛出。
"""

import asyncio


class Scheduler:
    def __init__(self, loop):
        self._loop = loop
        self._events = 0
        self._checked = 0
        self._tasks = set()
        self._exceptions = []
        call_soon = loop.call_soon

        def counted_call_soon(callback, *args, **kwargs):
            self._events += 1
            return call_soon(callback, *args, **kwargs)

        loop.call_soon = counted_call_soon

    def create_task(self, coro, _caller_api=False):
        task = self._loop.create_task(coro)
        # 在任务内创建的子任务由父任务负责；同步代码创建的根任务由 api 管理。
        if asyncio.current_task(loop=self._loop) is None or _caller_api:
            self._tasks.add(task)
            task.add_done_callback(self._on_done)
        return task

    def _on_done(self, task):
        self._tasks.discard(task)
        if not task.cancelled() and task.exception() is not None:
            self._exceptions.append(task.exception())
        self._loop.stop()

    def _run_once(self):
        if not self._exceptions:
            self._loop.run_forever()
        if self._exceptions:
            raise self._exceptions.pop(0)

    def _check(self, events):
        self._checked = events
        self._loop.stop()

    def can_inline(self):
        """仅在空闲的默认 SelectorEventLoop 上同步完成一次已就绪的内部等待。
        有定时器、读写监听、第三方任务工厂或异常时仍由事件循环决定执行顺序。
        """
        loop = self._loop
        if (self._events != self._checked or self._exceptions or loop.is_running() or loop.is_closed()
                or loop.get_task_factory() is not None or loop.get_debug()
                or getattr(loop, "_ready", True) or getattr(loop, "_scheduled", True)):
            return False
        selector = getattr(loop, "_selector", None)
        if selector is None or len(selector.get_map()) != 1:  # 循环自己的唤醒管道
            return False
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return True
        return False

    def run_until_idle(self):
        while self._checked != self._events:
            handle = self._loop.call_soon(self._check, self._events + 1)
            try:
                self._run_once()
            finally:
                handle.cancel()
