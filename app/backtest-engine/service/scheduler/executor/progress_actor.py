"""ProgressActor — centralised push-based progress collection.

A lightweight Ray actor that receives fire-and-forget progress reports
from individual :class:`BacktestRunnerActor` instances and buffers them.
The executor drains the buffer once per polling cycle via a single
remote call, replacing the O(N) per-actor ``get_progress()`` pull model
with an O(1) call.

The actor is created with ``num_cpus=0`` because it performs only
in-memory dict operations and should not block compute slots.
"""

import logging
from collections import deque

import ray

logger = logging.getLogger(__name__)


@ray.remote(num_cpus=0)
class ProgressActor:
    """Accumulates per-task progress updates pushed by worker actors.

    Workers call ``report.remote(task_id, current, total)`` as
    fire-and-forget.  The executor calls ``drain.remote()`` to retrieve
    and clear all accumulated updates in a single round-trip.
    """

    def __init__(self) -> None:
        self._buffer: deque[dict] = deque()

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )

    def report(self, task_id: str, current: int, total: int) -> None:
        """Record a progress update from a worker actor.

        Args:
            task_id: Identifier of the running task.
            current: Current bar index.
            total: Total number of bars.
        """
        self._buffer.append({
            "task_id": task_id,
            "current": current,
            "total": total,
        })

    def drain(self) -> list[dict]:
        """Return all buffered updates and clear the buffer.

        Returns:
            A list of progress dicts, each containing ``task_id``,
            ``current``, and ``total`` keys.  Empty list if no updates
            have been reported since the last drain.
        """
        updates = list(self._buffer)
        self._buffer.clear()
        return updates
