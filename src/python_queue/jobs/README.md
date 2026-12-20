# jobs

## Overview

The job model shared by stores, the queue and clients: immutable snapshots of jobs and what describes them.

## Components

| Component | Description |
| --- | --- |
| [job.py](job.py) | `Job`, a snapshot of a job with its payload, state, timing, progress, result and failure. |
| [job_id.py](job_id.py) | `JobId`, the identifier of a job. |
| [draft.py](draft.py) | `JobDraft`, a job before a store numbers it. |
| [state.py](state.py) | `JobState`, from queued through running to succeeded, failed or cancelled. |
| [progress.py](progress.py) | `JobProgress`, how far a running job has come. |
| [failure.py](failure.py) | `JobFailure`, the error that ended a run. |
| [query.py](query.py) | `JobQuery`, which jobs to list. |
| [limits.py](limits.py) | Largest priorities and delays every store can keep. |
| [text.py](text.py) | `to_storable`, which escapes text stores cannot write. |
| [order.py](order.py) | `JobOrder`, the order jobs are listed in. |
