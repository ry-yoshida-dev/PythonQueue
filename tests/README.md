# tests

## Overview

Unit tests, run with `pytest`. Store tests run against every store.

## Components

| Component | Description |
| --- | --- |
| [conftest.py](conftest.py) | `store` fixture, once per store implementation. |
| [support/](support/README.md) | Test tasks and a polling helper. |
| [test_job_stores.py](test_job_stores.py) | Stores: numbering, run order, availability, queries and persistence. |
| [test_job_queue.py](test_job_queue.py) | Queue: priorities, preemption, resources, cancellation, retries, time limits, retention, events and lifecycle. |
| [test_resilience.py](test_resilience.py) | Queue under errors, limits, competing preemption and late stops. |
| [test_web.py](test_web.py) | Web interface: routes, refusals and the event WebSocket. |
| [test_parts.py](test_parts.py) | Serializers, retry policy, progress and subscriptions. |
| [test_refusals.py](test_refusals.py) | Values the queue, tasks and jobs refuse. |
