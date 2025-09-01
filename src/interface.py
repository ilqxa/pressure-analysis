import asyncio

import plotly.graph_objs as go
import plotly.subplots as sp
from ipywidgets import HBox, Label, Output, VBox
from loguru import logger


class JupyterInterface:
    def __init__(self, snapshot: list) -> None:
        self._q = asyncio.Queue(100)
        self._snp = snapshot

        self._fig = self._make_fig()
        self._text = Label()
        self._box = VBox([self._fig, self._text])

        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    @property
    def queue(self) -> asyncio.Queue:
        return self._q

    @property
    def box(self) -> VBox | HBox:
        return self._box

    def start(self) -> None:
        if not self._task:
            self._task = asyncio.create_task(self._worker(), name="painter")

    async def stop(self, timeout: float = 10.0) -> None:
        self._stop.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=timeout)
            except asyncio.TimeoutError:
                logger.warning("Handler: force cancel")
                self._task.cancel()
                await asyncio.gather(self._task, return_exceptions=True)

    async def _worker(self, timeout: float = 2.0) -> None:
        points_x = []
        points_y = []
        points_d = []

        abs_scatter = self._fig.data[-2]
        diff_scatter = self._fig.data[-1]

        while not (self._stop.is_set() and self._q.empty()):
            try:
                ts, val = await asyncio.wait_for(self._q.get(), timeout=timeout)
            except asyncio.CancelledError:
                continue
            except asyncio.TimeoutError:
                continue

            points_x.append(ts)
            points_y.append(val)
            points_d.append(points_y[-1] - points_y[-2] if len(points_y) >= 2 else 0)
            self._snp.append((ts, val))
            self._q.task_done()

            with self._fig.batch_update():
                abs_scatter.x = points_x
                abs_scatter.y = points_y
                diff_scatter.x = points_x
                diff_scatter.y = points_d

    def _make_fig(self) -> go.FigureWidget:
        base = sp.make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.1)
        fig = go.FigureWidget(base)

        fig.update_layout(
            xaxis_title="Time",
            hovermode="x unified",
            width=1400,
            height=900,
            uirevision=True,
        )

        fig.add_trace(
            go.Scatter(
                mode="lines",
                line_shape="hv",
                name="Abs Pressure, Pa"
            ),
            row=1,
            col=1,
        )

        fig.add_trace(
            go.Scatter(
                mode="lines",
                name="Diff Pressure, Pa"
            ),
            row=2,
            col=1,
        )

        return fig
