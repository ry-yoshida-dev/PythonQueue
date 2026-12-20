import json
from typing import NoReturn, cast

from ..json_value import JsonValue
from ..serializer import Serializer


class StandardJsonSerializer(Serializer[JsonValue]):
    """Serializer of plain JSON values (dicts, lists, strings, numbers, booleans and ``None``), using ``json``."""

    def encode(self, value: JsonValue, /) -> str:
        """
        Write a JSON value as compact text.

        Parameters
        ----------
        value : JsonValue
            Value to write.

        Returns
        -------
        str
            JSON text.

        Raises
        ------
        ValueError
            If ``value`` holds NaN or an infinity, which JSON cannot express.
        """
        return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))

    def decode(self, text: str, /) -> JsonValue:
        """
        Read a JSON value.

        Parameters
        ----------
        text : str
            JSON text.

        Returns
        -------
        JsonValue
            Value read.

        Raises
        ------
        ValueError
            If ``text`` is not valid JSON, e.g. holds ``NaN``.
        """
        # json.loads only ever builds JSON values, which its signature cannot express.
        return cast(JsonValue, json.loads(text, parse_constant=self._refuse_constant))

    @staticmethod
    def _refuse_constant(name: str) -> NoReturn:
        raise ValueError(f"{name} is not valid JSON.")
