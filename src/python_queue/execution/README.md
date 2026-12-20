# execution

## Overview

`JobQueue` schedules jobs by priority, availability and resources, runs them on worker threads, preempts and retries
them, and publishes their changes. A `JobHandle` gives the submitter the typed result.

## Components

| Component | Description |
| --- | --- |
| [job_queue.py](job_queue.py) | `JobQueue`, the public interface of the queue. |
| [job_board.py](job_board.py) | `JobBoard`, the state the queue, its scheduler and its workers share, and the changes they make to jobs. |
| [scheduler.py](scheduler.py) | `Scheduler`, the thread that starts jobs, enforces time limits and deletes expired jobs. |
| [worker_pool.py](worker_pool.py) | `WorkerPool`, the threads that run jobs and decide how each run ends. |
| [job_handle.py](job_handle.py) | `JobHandle`, a submitted job with its typed result. |
| [lifecycle.py](lifecycle.py) | `QueueLifecycle`, the phase of a queue. |
| [orphan_policy.py](orphan_policy.py) | `OrphanPolicy`, what a starting queue does with jobs left running by an ended process. |
| [running_job.py](running_job.py) | `RunningJob`, a job while a worker runs it, with its stop request. |
| [stop_reason.py](stop_reason.py) | `StopReason`, why a running job is asked to stop. |
| [capacity_plan.py](capacity_plan.py) | `CapacityPlan`, which shares workers and resources among ready jobs and picks the jobs to interrupt. |
| [resource_pool.py](resource_pool.py) | `ResourcePool`, the units of named resources held by running jobs. |
| [outbox.py](outbox.py) | `Outbox`, which delivers events in order outside the lock of the queue. |
| [result_promise.py](result_promise.py) | `ResultPromise`, the future a finished job settles. |
| [settler.py](settler.py) | `Settler`, whatever waits for a job to finish. |
