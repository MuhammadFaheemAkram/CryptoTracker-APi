"""
SWAGGER'S "AUTHORIZE" BEHIND A PATH PREFIX (EC2: https://<domain>/<app>/).

Nginx serves this API under a prefix and strips it before the request
arrives; Uvicorn's --root-path tells the app what it was. FastAPI then lists
the prefix as the OpenAPI "server", so "Try it out" calls the right URL. But
the login form behind Swagger's Authorize button posts to the security
scheme's tokenUrl ("/api/v1/auth/login"), which Swagger UI treats as a path
from the site's root: https://<domain>/api/v1/auth/login, a 404.

serve_openapi_with_prefix() replaces FastAPI's /openapi.json route with one
that puts the request's root_path in front of every absolute tokenUrl. With
no prefix (local runs, the tests, Docker) the schema is exactly FastAPI's.
"""

import copy

from fastapi import FastAPI
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route


def schema_for_prefix(schema: dict, root_path: str) -> dict:
    """The schema as seen from under root_path ("" = unchanged)."""
    root_path = root_path.rstrip("/")
    if not root_path:
        return schema
    schema = copy.deepcopy(schema)
    servers = schema.get("servers", [])
    if root_path not in {server.get("url") for server in servers}:
        schema["servers"] = [{"url": root_path}, *servers]
    for scheme in schema.get("components", {}).get("securitySchemes", {}).values():
        for flow in scheme.get("flows", {}).values():
            for key in ("tokenUrl", "refreshUrl", "authorizationUrl"):
                url = flow.get(key)
                if isinstance(url, str) and url.startswith("/") and not url.startswith(root_path + "/"):
                    flow[key] = root_path + url
    return schema


def serve_openapi_with_prefix(app: FastAPI) -> None:
    """Swap FastAPI's own /openapi.json route for the prefix-aware one."""
    if not app.openapi_url:
        return

    async def openapi(request: Request) -> JSONResponse:
        return JSONResponse(schema_for_prefix(app.openapi(), request.scope.get("root_path", "")))

    app.router.routes = [
        route for route in app.router.routes
        if not (isinstance(route, Route) and route.path == app.openapi_url)
    ]
    app.add_route(app.openapi_url, openapi, include_in_schema=False)
