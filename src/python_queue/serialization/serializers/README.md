# serializers

## Overview

Implementations of `Serializer`.

## Components

| Component | Description |
| --- | --- |
| [standard_json.py](standard_json.py) | `StandardJsonSerializer` for plain JSON values, using the `json` module. |
| [none.py](none.py) | `NoneSerializer` for tasks that take no input or return nothing. |
| [pydantic.py](pydantic.py) | `PydanticSerializer` for any type Pydantic validates; needs the `pydantic` extra. |
