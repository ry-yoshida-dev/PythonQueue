def to_storable(text: str) -> str:
    """
    Escape what stores cannot write as UTF-8: lone surrogates, e.g. from undecodable file names.

    Parameters
    ----------
    text : str
        Any text.

    Returns
    -------
    str
        ``text`` with each lone surrogate replaced by its escape sequence.
    """
    return text.encode(errors="backslashreplace").decode()
