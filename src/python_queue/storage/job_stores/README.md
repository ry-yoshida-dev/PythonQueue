# job_stores

## Overview

Implementations of `JobStore`.

## Components

| Component | Description |
| --- | --- |
| [memory.py](memory.py) | `MemoryJobStore`, which keeps jobs in memory, indexed per task in run order. |
| [sqlite.py](sqlite.py) | `SqliteJobStore`, which keeps jobs in a versioned SQLite database that survives restarts. |
