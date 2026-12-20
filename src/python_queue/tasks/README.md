# tasks

## Overview

What the queue runs: a `Task` defines a kind of work, and each job calls it with a `JobContext` for stop requests,
progress, payload replacement and partial results.

## Components

| Component | Description |
| --- | --- |
| [task.py](task.py) | `Task`, the abstract kind of work with its serializers, resources, retry policy and time limit. |
| [context.py](context.py) | `JobContext`, the typed view of a running job handed to `Task.run`. |
| [runtime.py](runtime.py) | `JobRuntime`, what the queue offers a running job, behind `JobContext`. |
| [retry_policy.py](retry_policy.py) | `RetryPolicy`, when a failed job runs again and after which delay. |
| [binding.py](binding.py) | `TaskBinding`, a task with its types erased, as the queue runs it. |
