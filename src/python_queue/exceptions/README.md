# exceptions

## Overview

Errors raised by the queue and by waiting on job handles.

## Components

| Component | Description |
| --- | --- |
| [job_not_found.py](job_not_found.py) | `JobNotFoundError`: no job has the identifier. |
| [unknown_task.py](unknown_task.py) | `UnknownTaskError`: the task is not registered, or the job belongs to another task. |
| [invalid_payload.py](invalid_payload.py) | `InvalidPayloadError`: the task cannot read an encoded payload. |
| [job_state.py](job_state.py) | `JobStateError`: the job's state does not allow the operation. |
| [job_failed.py](job_failed.py) | `JobFailedError`: the awaited job failed. |
| [job_cancelled.py](job_cancelled.py) | `JobCancelledError`: the awaited job was cancelled. |
| [queue_stopped.py](queue_stopped.py) | `QueueStoppedError`: the queue is stopping or stopped. |
