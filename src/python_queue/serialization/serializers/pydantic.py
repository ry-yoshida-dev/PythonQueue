from pydantic import TypeAdapter

from ..serializer import Serializer


class PydanticSerializer[T](Serializer[T]):
    """
    Serializer of any type Pydantic can validate: models, dataclasses, typed dicts, lists of them and so on.

    Needs the ``pydantic`` extra. Decoding validates the text, so payloads received from clients are checked.
    Fields with an alias are written under it, as validation expects; a model whose serialization alias differs from its
    validation alias cannot be read back.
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
        """
        return self._adapter.dump_json(value, by_alias=True).decode()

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
