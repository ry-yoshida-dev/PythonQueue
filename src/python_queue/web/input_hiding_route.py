from collections.abc import Callable, Coroutine, Mapping
from typing import cast

from fastapi import Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute

from ..jobs import to_storable


class InputHidingRoute(APIRoute):
    """
    Route whose validation errors do not repeat what the client sent.

    FastAPI copies the refused input into its response and fails to write it, with status 500, if it holds NaN, an
    infinity or a lone surrogate.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[object, object, Response]]:
        """
        Wrap the handler of the route.

        Returns
        -------
        Callable[[Request], Coroutine[object, object, Response]]
            Handler that raises validation errors without the input.
        """
        handle: Callable[[Request], Coroutine[object, object, Response]] = super().get_route_handler()

        async def handle_hiding_input(request: Request) -> Response:
            try:
                return await handle(request)
            except RequestValidationError as error:
                errors: list[dict[str, object]] = [self._hide_input(item) for item in error.errors()]
                raise RequestValidationError(errors, body=error.body) from error

        return handle_hiding_input

    @staticmethod
    def _hide_input(error: Mapping[str, object]) -> dict[str, object]:
        hidden: dict[str, object] = {key: value for key, value in error.items() if key != "input"}
        location: object = hidden.get("loc")
        if isinstance(location, tuple):
            # Keys of the payload are input too.
            parts: tuple[object, ...] = cast(tuple[object, ...], location)
            hidden["loc"] = tuple(to_storable(part) if isinstance(part, str) else part for part in parts)
        return hidden
