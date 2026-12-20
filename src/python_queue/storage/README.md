# storage

## Overview

Stores keep jobs and find the next one to run. The queue calls them from one thread at a time.

## Components

| Component | Description |
| --- | --- |
| [job_store.py](job_store.py) | `JobStore`, the abstract store. |
| [job_stores/](job_stores/README.md) | Stores in memory and in SQLite. |
