# views

## Overview

Pydantic models of what the web interface sends to clients.

## Components

| Component | Description |
| --- | --- |
| [job.py](job.py) | `JobView`, a job without its payload and result. |
| [progress.py](progress.py) | `ProgressView`, the progress of a job. |
| [failure.py](failure.py) | `FailureView`, the error of a job without its traceback. |
| [event.py](event.py) | `JobEventView`, a change sent over the event WebSocket. |
| [task.py](task.py) | `TaskView`, a registered task and whether clients may submit to it. |
