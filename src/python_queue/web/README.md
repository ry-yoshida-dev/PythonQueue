# web

## Overview

HTTP and WebSocket interface of a `JobQueue`, as a FastAPI router. Needs the `web` extra.

## Components

| Component | Description |
| --- | --- |
| [job_api.py](job_api.py) | `JobApi`, which builds the router and lists its routes. |
| [event_stream.py](event_stream.py) | `JobEventStream`, the events waiting for one WebSocket client, latest per job. |
| [views/](views/README.md) | Response bodies. |
| [requests/](requests/README.md) | Request bodies. |
