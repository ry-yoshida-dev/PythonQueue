from collections.abc import Collection, Mapping

from .resource_pool import ResourcePool
from .running_job import RunningJob
from .stop_reason import StopReason


class CapacityPlan:
    """
    Shares workers and resources among ready jobs during one scheduling pass.

    The queue offers its ready jobs in run order. Each one starts, waits for capacity that stopping jobs will free, or
    interrupts jobs of lower priority. Capacity a job waits for is reserved, so that no later job takes it first. Units
    of resources are reserved even while too few can be freed: otherwise small jobs could take each unit that becomes
    free, and a job that needs several would never start.

    Not thread-safe: the queue uses it under its lock.
    """

    def __init__(self, resources: ResourcePool, idle_worker_count: int, running: Collection[RunningJob]) -> None:
        """
        Count what is free now and what stopping jobs will free.

        Parameters
        ----------
        resources : ResourcePool
            Resources of the queue, acquired by the queue as it starts jobs.
        idle_worker_count : int
            Workers without a job.
        running : Collection[RunningJob]
            Jobs that hold workers and resources.
        """
        stopping: list[RunningJob] = [job for job in running if job.stop_reason is not None]
        self._resources: ResourcePool = resources
        self._idle_worker_count: int = idle_worker_count
        # Free now or soon, less what jobs of this pass reserved.
        self._spare_worker_count: int = idle_worker_count + len(stopping)
        self._spare_units: dict[str, int] = dict(resources.available)
        for job in stopping:
            self._add_units(job)
        self._interruptible: list[RunningJob] = sorted(
            (job for job in running if job.stop_reason is None and job.job.is_preemptible),
            key=lambda job: (job.job.priority, -job.job.sequence),
        )

    @property
    def is_exhausted(self) -> bool:
        """
        Whether no further job can start or wait for a worker in this pass.

        Returns
        -------
        bool
            True if every worker is taken or reserved and no running job may be interrupted.
        """
        return self._spare_worker_count < 1 and not self._interruptible

    def is_startable(self, required: Mapping[str, int]) -> bool:
        """
        Whether a job can start now without taking reserved capacity.

        Parameters
        ----------
        required : Mapping[str, int]
            Units of each resource the job holds.

        Returns
        -------
        bool
            True if a worker and the units are free and not reserved.
        """
        return self._idle_worker_count > 0 and not self._resources.shortage(required) and self._is_spare(required, ())

    def record_start(self, required: Mapping[str, int]) -> None:
        """
        Count a job the queue has just started.

        Parameters
        ----------
        required : Mapping[str, int]
            Units of each resource the job holds.
        """
        self._idle_worker_count -= 1
        self._take(required)

    def reserve(self, priority: int, required: Mapping[str, int]) -> bool:
        """
        Reserve capacity for a job that cannot start now, interrupting jobs of lower priority if that is needed.

        Nothing is interrupted when even that would not make room; the units are then reserved, but no worker, as one
        becomes free with the units.

        Parameters
        ----------
        priority : int
            Priority of the job.
        required : Mapping[str, int]
            Units of each resource the job holds.

        Returns
        -------
        bool
            Whether stopping jobs will make room for the job. If not, no job of the same needs and the same or a lower
            priority finds room in this pass either.
        """
        candidates: list[RunningJob] = [job for job in self._interruptible if job.job.priority < priority]
        chosen: list[RunningJob] = []
        for candidate in candidates:
            if self._is_spare(required, chosen):
                break
            chosen.append(candidate)
        if not self._is_spare(required, chosen):
            self._take_units(required)
            return False
        # Keep every job that turns out not to be needed, the most important ones first.
        for job in reversed(chosen.copy()):
            others: list[RunningJob] = [other for other in chosen if other is not job]
            if self._is_spare(required, others):
                chosen = others
        for job in chosen:
            job.request_stop(StopReason.INTERRUPT)
            self._interruptible.remove(job)
            self._spare_worker_count += 1
            self._add_units(job)
        self._take(required)
        return True

    def _is_spare(self, required: Mapping[str, int], interrupted: Collection[RunningJob]) -> bool:
        return self._spare_worker_count + len(interrupted) > 0 and all(
            self._spare_units[name] + sum(job.binding.resources.get(name, 0) for job in interrupted) >= units
            for name, units in required.items()
        )

    def _take(self, required: Mapping[str, int]) -> None:
        self._spare_worker_count -= 1
        self._take_units(required)

    def _take_units(self, required: Mapping[str, int]) -> None:
        for name, units in required.items():
            self._spare_units[name] -= units

    def _add_units(self, job: RunningJob) -> None:
        for name, units in job.binding.resources.items():
            self._spare_units[name] += units
