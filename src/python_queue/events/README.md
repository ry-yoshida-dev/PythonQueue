# events

## Overview

Changes of jobs, as listeners of a queue receive them.

## Components

| Component | Description |
| --- | --- |
| [event.py](event.py) | `JobEvent`, one change with the job right after it. |
| [kind.py](kind.py) | `JobEventKind`, what happened. |
| [subscription.py](subscription.py) | `Subscription`, the registration of a listener, closed to stop the deliveries. |
