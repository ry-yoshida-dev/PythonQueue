# dispatchers

## Overview

Implementations of `Dispatcher`.

## Components

| Component | Description |
| --- | --- |
| [inline.py](inline.py) | `InlineDispatcher`, which calls listeners at once on the thread causing the event. |
| [asyncio_loop.py](asyncio_loop.py) | `AsyncioLoopDispatcher`, which calls listeners on an asyncio event loop. |
