# python_queue

## Overview

Embeddable job queue: the job model, tasks, stores, the queue that schedules and runs jobs, its events and its web
interface. The package root exports everything but the web interface, which needs the `web` extra;
`PydanticSerializer` needs the `pydantic` extra once it is imported.

## Components

| Component | Description |
| --- | --- |
| [jobs/](jobs/README.md) | Job snapshots, their states, progress, failures and queries. |
| [tasks/](tasks/README.md) | `Task`, the kind of work jobs run, and the context a running job gets. |
| [serialization/](serialization/README.md) | Serializers that turn payloads and results into JSON text. |
| [storage/](storage/README.md) | Stores that keep jobs, in memory or in SQLite. |
| [execution/](execution/README.md) | `JobQueue`, which schedules and runs jobs, and the handles it returns. |
| [events/](events/README.md) | Events sent to the listeners of a queue. |
| [dispatch/](dispatch/README.md) | Dispatchers that choose the thread or event loop listeners run on. |
| [exceptions/](exceptions/README.md) | Errors raised by the queue. |
| [web/](web/README.md) | FastAPI router exposing a queue over HTTP and WebSocket. |
| [py.typed](py.typed) | Marks the package as typed. |
