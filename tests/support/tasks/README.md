# tasks

## Overview

Implementations of `Task` whose behavior the tests control.

## Components

| Component | Description |
| --- | --- |
| [step.py](step.py) | `StepTask`, which runs as many steps as the test allows. |
| [flaky.py](flaky.py) | `FlakyTask`, which fails a number of times first. |
| [call.py](call.py) | `CallTask`, which runs a function given by the test. |
