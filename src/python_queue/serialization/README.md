# serialization

## Overview

Payloads and results are stored and sent as JSON text. A `Serializer` turns values of one type into JSON text and back.

## Components

| Component | Description |
| --- | --- |
| [serializer.py](serializer.py) | `Serializer`, the protocol every serializer follows. |
| [serializers/](serializers/README.md) | Serializers for plain JSON values, `None` and Pydantic-validated types. |
| [json_value.py](json_value.py) | `JsonValue`, the type of plain JSON values. |
