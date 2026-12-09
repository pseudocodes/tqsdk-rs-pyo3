"""协程间通讯的通道：`send`、`send_nowait`、`recv`、`recv_nowait`、`recv_latest`、`close`、
`async for`、`async with`。行为照 Python 3.10.4 `tqsdk.channel.TqChan`，重新实现，不含日志。"""

import asyncio


class TqChan(asyncio.Queue):
    def __init__(self, api, last_only: bool = False, logger=None, chan_name: str = "") -> None:
        asyncio.Queue.__init__(self)
        self._last_only = last_only
        self._closed = False

    async def close(self) -> None:
        """关闭后 send 不起作用，recv 在收完剩余数据后立即返回 None。"""
        self._close_nowait()

    def _close_nowait(self):
        # 队列没有长度上限，原版 `await Queue.put` 不会让出；任务状态机的门面在事件循环之外关闭通道。
        if not self._closed:
            self._closed = True
            asyncio.Queue.put_nowait(self, None)

    async def send(self, item) -> None:
        if not self._closed:
            if self._last_only:
                while not self.empty():
                    asyncio.Queue.get_nowait(self)
            await asyncio.Queue.put(self, item)

    def send_nowait(self, item) -> None:
        if not self._closed:
            if self._last_only:
                while not self.empty():
                    asyncio.Queue.get_nowait(self)
            asyncio.Queue.put_nowait(self, item)

    async def recv(self):
        if self._closed and self.empty():
            return None
        return await asyncio.Queue.get(self)

    def recv_nowait(self):
        if self._closed and self.empty():
            return None
        return asyncio.Queue.get_nowait(self)

    def recv_latest(self, latest):
        while (self._closed and self.qsize() > 1) or (not self._closed and not self.empty()):
            latest = asyncio.Queue.get_nowait(self)
        return latest

    def __aiter__(self):
        return self

    async def __anext__(self):
        value = await asyncio.Queue.get(self)
        if self._closed and self.empty():
            raise StopAsyncIteration
        return value

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()
