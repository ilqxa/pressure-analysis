import asyncio
from datetime import datetime

import aioserial
from loguru import logger

from src.config import SerialConfig


class Catcher:
    def __init__(self, config: SerialConfig, target_queue: asyncio.Queue) -> None:
        self._cfg = config
        self._target = target_queue

        self._aio: aioserial.AioSerial | None = None

        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        if not self._task:
            try:
                self._aio = aioserial.AioSerial(
                    port=self._cfg.port,
                    baudrate=self._cfg.baudrate,
                    timeout=self._cfg.timeout,
                )
            except aioserial.SerialException as e:
                logger.critical("Couldn't connect to serial")
                raise e
            self._task = asyncio.create_task(self._worker(), name="serial-listener")

    async def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=timeout)
            except asyncio.TimeoutError:
                logger.warning("Catcher: force cancel")
                self._task.cancel()
                await asyncio.gather(self._task, return_exceptions=True)
        self._aio.close()

    async def _worker(self) -> None:
        while not self._stop.is_set():
            try:
                line = await self._aio.readline_async()
                message = line.decode("utf-8").rstrip()
                await self._target.put((datetime.now(), message))
            except asyncio.CancelledError:
                pass
