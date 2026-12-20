from ..serializer import Serializer


class NoneSerializer(Serializer[None]):
    """Serializer for tasks that take no input or return nothing, written as JSON ``null``."""

    def encode(self, value: None, /) -> str:
        """
        Write ``None``.

        Parameters
        ----------
        value : None
            Value to write.

        Returns
        -------
        str
            ``"null"``.
        """
        return "null"

    def decode(self, text: str, /) -> None:
        """
        Read ``None``.

        Parameters
        ----------
        text : str
            JSON text, ``null`` with optional whitespace.

        Raises
        ------
        ValueError
            If ``text`` is not ``null``.
        """
        if text.strip() != "null":
            raise ValueError(f"Expected JSON null, got {text[:50]!r}.")
