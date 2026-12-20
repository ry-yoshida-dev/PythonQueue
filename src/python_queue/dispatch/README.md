# dispatch

## Overview

A `Dispatcher` decides where a listener runs, so a listener can stay on the thread or event loop that owns its state.

## Components

| Component | Description |
| --- | --- |
| [dispatcher.py](dispatcher.py) | `Dispatcher`, the protocol. |
| [dispatchers/](dispatchers/README.md) | Dispatchers that run listeners inline or on an asyncio loop. |
