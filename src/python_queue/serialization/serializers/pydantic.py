import json
import math
from typing import cast

from pydantic import TypeAdapter

from ..serializer import Serializer


class PydanticSerializer[T](Serializer[T]):
    """
    Serializer of any type Pydantic can validate: models, dataclasses, typed dicts, lists of them and so on.

    Needs the ``pydantic`` extra. Decoding validates the text, so payloads received from clients are checked.
    Fields with an alias are written under it, as validation expects; a model whose serialization alias differs from its
    validation alias cannot be read back. NaN and infinities are refused unless the type writes them as something else
    than ``null``, e.g. with ``ser_json_inf_nan="strings"`` in the configuration of a model.
    """

    def __init__(self, value_type: type[T]) -> None:
        """
        Build the validator of a type.

        Parameters
        ----------
        value_type : type[T]
            Type of the values.
        """
        self._adapter: TypeAdapter[T] = TypeAdapter(value_type)

    def encode(self, value: T, /) -> str:
        """
        Write a value as JSON text.

        Parameters
        ----------
        value : T
            Value to write.

        Returns
        -------
        str
            JSON text.

        Raises
        ------
        ValueError
            If ``value`` cannot be written, e.g. holds NaN or an infinity that would become ``null``.
        """
        text: str = self._adapter.dump_json(value, by_alias=True).decode()
        # Most texts hold no null, so they need no second look.
        if "null" in text and self._is_losing_number(
            self._adapter.dump_python(value, mode="json", by_alias=True), json.loads(text)
        ):
            raise ValueError("NaN and infinities cannot be written as JSON numbers.")
        return text

    def decode(self, text: str, /) -> T:
        """
        Read and validate a value.

        Parameters
        ----------
        text : str
            JSON text.

        Returns
        -------
        T
            Validated value.

        Raises
        ------
        ValueError
            If ``text`` is not valid JSON of the type.
        """
        # Pydantic's ValidationError is a ValueError.
        return self._adapter.validate_json(text)

    @classmethod
    def _is_losing_number(cls, value: object, written: object) -> bool:
        match value, written:
            case float(), None:
                return not math.isfinite(value)
            case dict(), dict():
                values: dict[object, object] = cast(dict[object, object], value)
                written_values: dict[object, object] = cast(dict[object, object], written)
                return any(map(cls._is_losing_number, values.values(), written_values.values()))
            case list(), list():
                return any(map(cls._is_losing_number, cast(list[object], value), cast(list[object], written)))
            case _:
                return False
