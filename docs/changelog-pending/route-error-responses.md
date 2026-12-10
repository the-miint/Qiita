### Changed

- **The OpenAPI spec lists the error statuses each route can answer (#TBD).** Every
  route's entry now names the 4xx and 5xx statuses it can answer, each with what it means
  and the `{"detail": ...}` body: 401 and 403 from the access guards, 404 and 409, the 412
  and 428 of an If-Match write, and 503 with its `Retry-After` header on the 33 routes
  that can ask a client to retry. A status a guard answers is declared once, on the guard,
  and reaches every route that depends on it. A 500 is not listed. Neither are the 409 and
  503 that signing in with a JWT can answer on any route (an email another identity holds,
  a deployment that cannot verify JWTs); the sign-in routes themselves list them. No route
  answers differently.
