from typing import Protocol


class Serializer[T](Protocol):
    """
    Turns values of one type into JSON text and back, so jobs can be stored and shown over the web.

    ``decode(encode(value))`` must equal ``value``.
    """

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
        ...

    def decode(self, text: str, /) -> T:
        """
        Read a value from JSON text.

        Parameters
        ----------
        text : str
            JSON text written by ``encode``, or received from a client.

        Returns
        -------
        T
            Value read.

        Raises
        ------
        ValueError
            If ``text`` does not describe a value of the type.
        """
        ...
