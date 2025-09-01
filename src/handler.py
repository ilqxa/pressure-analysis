import asyncio
from datetime import datetime, timedelta

from loguru import logger


class Handler:
    def __init__(self, target_queues: list[asyncio.Queue]) -> None:
        self._source = asyncio.Queue(100_000)
        self._targets = target_queues

        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    @property
    def queue(self) -> asyncio.Queue:
        return self._source

    def start(self) -> None:
        if not self._task:
            self._task = asyncio.create_task(self._worker(), name="values handler")

    async def stop(self, timeout: float = 10.0) -> None:
        self._stop.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=timeout)
            except asyncio.TimeoutError:
                logger.warning("Handler: force cancel")
                self._task.cancel()
                await asyncio.gather(self._task, return_exceptions=True)

    async def _worker(
        self,
        source_timeout: float = 0.05,
        target_timeout: timedelta = timedelta(seconds=1),
        threshold: float = 90_000.0,
    ) -> None:
        last_val = 0.0
        last_ts = datetime.now()

        while not (self._stop.is_set() and self._source.empty()):
            try:
                ts, val = await asyncio.wait_for(
                    self._source.get(),
                    timeout=source_timeout,
                )
            except asyncio.CancelledError:
                continue
            except asyncio.TimeoutError:
                continue

            if val:
                val = round(float(val), 3)
                if val > threshold and (val != last_val or ts - last_ts >= target_timeout):
                    for t in self._targets:
                        t.put_nowait((ts, val))
                    last_val = val
                    last_ts = ts
            self._source.task_done()