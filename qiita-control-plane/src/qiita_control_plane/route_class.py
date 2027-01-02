"""The route class of every route the control plane declares."""

from fastapi.routing import APIRoute
from starlette.exceptions import HTTPException
from starlette.types import Receive, Scope, Send


class DeclaredMethodsRoute(APIRoute):
    """A route that answers only the methods it declares. A request with any other
    method, a HEAD to a GET route included, gets 405 with an `Allow` header naming
    the declared methods, raised before any dependency or the handler runs, so the
    app's exception handlers answer it. fastapi's `APIRoute` runs a GET route for a
    HEAD, with `request.method` left as HEAD
    (https://github.com/fastapi/fastapi/releases/tag/0.170.0), and lists HEAD in its
    405's `Allow`. Checks keyed by a request's method, such as the terms gate's
    exceptions (`auth.terms_gate`), list GET and not HEAD. A route that answers HEAD
    declares it (`methods=["GET", "HEAD"]`).

    Every router in `routes` and `pages` is made with `route_class` set to this
    class or a subclass, and so is the app's own router (`main`)."""

    async def handle(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.methods and scope["method"] not in self.methods:
            raise HTTPException(status_code=405, headers={"Allow": ", ".join(sorted(self.methods))})
        await super().handle(scope, receive, send)
