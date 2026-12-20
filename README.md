# PythonQueue

## Overview

PythonQueue is a job queue that runs inside a Python application. Tasks are registered once, and each submitted job
runs on a pool of worker threads. Jobs are kept in a store, so with SQLite they survive a restart. A FastAPI router
lets a web server show, submit, cancel and reprioritize jobs and stream their changes.

| Feature | Behavior |
| --- | --- |
| Priorities | Highest priority first, then submission order. Resources a waiting job needs are kept for it, so smaller jobs cannot overtake it by taking them. |
| Preemption | A job may interrupt preemptible jobs of lower priority. The interrupted jobs resume from the payload they last stored. |
| Resources | Named resources with limited units (e.g. `{"database": 4}`) cap how many jobs that need them run at once. |
| Cancellation | Queued jobs end at once. Running tasks stop at their next `is_stop_requested` check. Cancelled jobs are not retried, not even after a restart. |
| Retries | Retries with exponential backoff, configured per task. Failed and cancelled jobs can be retried by hand. Jobs can also be delayed. |
| Time limits | A run over the time limit of its task is asked to stop, and fails. |
| Progress and partial results | Tasks report progress, which listeners and the store see, and can send partial results to the submitter. |
| Stores | `MemoryJobStore`, or `SqliteJobStore` for persistence. Other stores implement `JobStore`. A store serves one queue at a time; `SqliteJobStore` locks its file, so a second process cannot open it. |
| Retention | Finished jobs are kept until `purge`, or deleted after `retention_seconds`. |
| Events | Listeners receive every change in order, on the thread or asyncio loop their `Dispatcher` chooses. |

## Installation

```bash
uv add "python-queue @ git+https://github.com/ry-yoshida-dev/PythonQueue.git"
```

The core has no dependencies. Add the `pydantic` extra for `PydanticSerializer`, or the `web` extra for the FastAPI
router: `python-queue[web] @ git+...`.

## Usage

A task declares how its payload and result are stored as JSON, which resources it holds and how it retries. The
example below renders a report while holding the only printer.

```python
from pydantic import BaseModel

from python_queue import JobContext, JobQueue, PydanticSerializer, RetryPolicy, Serializer, SqliteJobStore, Task


class Report(BaseModel):
    title: str
    pages: int


class RenderReport(Task[Report, str, int]):  # payload, result, partial result
    @property
    def name(self) -> str:
        return "render-report"

    @property
    def payload_serializer(self) -> Serializer[Report]:
        return PydanticSerializer(Report)

    @property
    def result_serializer(self) -> Serializer[str]:
        return PydanticSerializer(str)

    @property
    def resources(self) -> dict[str, int]:
        return {"printer": 1}

    @property
    def retry_policy(self) -> RetryPolicy:
        return RetryPolicy(max_attempts=3, initial_delay_seconds=5)

    def run(self, payload: Report, context: JobContext[Report, int]) -> str:
        for page in range(1, payload.pages + 1):
            if context.is_stop_requested:
                return ""
            context.report_progress(page, payload.pages, f"page {page}")
            context.emit(page)
        return f"{payload.title}.pdf"


task = RenderReport()
with SqliteJobStore("jobs.db") as store, JobQueue(store, worker_count=4, resources={"printer": 1}) as queue:
    queue.register(task)
    handle = queue.submit(task, Report(title="annual", pages=3), priority=5, partial_listener=print)
    print(handle.result())  # annual.pdf
```

Leaving the `with` block interrupts running jobs and keeps queued ones for the next start. Call
`queue.wait_until_idle()` first to let them finish.

To serve the queue, run it for the lifetime of a FastAPI application and include the router. Use a single server
process, as the store serves one queue. The router has no authentication of its own, so pass the
application's through `dependencies`, which also guard the event WebSocket. The routes are listed in the docstring of
[JobApi](src/python_queue/web/job_api.py).

```python
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from fastapi.security import HTTPBearer

from python_queue import JobQueue, SqliteJobStore
from python_queue.web import JobApi

store = SqliteJobStore("jobs.db")
queue = JobQueue(store, worker_count=4, resources={"printer": 1})
queue.register(RenderReport())


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    with store, queue:
        yield


app = FastAPI(lifespan=lifespan)
app.include_router(
    JobApi(queue, submittable_task_names={"render-report"}).router,
    prefix="/queue",
    dependencies=[Depends(HTTPBearer())],  # replace with a check of the token
)
```
