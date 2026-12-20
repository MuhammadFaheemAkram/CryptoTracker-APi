"""Swagger's Authorize behind the EC2 path prefix (app/core/openapi_paths.py)."""

from fastapi.testclient import TestClient

from app.core.openapi_paths import schema_for_prefix
from app.main import app


def _token_urls(schema: dict) -> list[str]:
    schemes = schema.get("components", {}).get("securitySchemes", {}).values()
    return [flow["tokenUrl"] for scheme in schemes for flow in scheme.get("flows", {}).values() if "tokenUrl" in flow]


def test_under_a_prefix_the_login_url_and_the_server_carry_it():
    schema = TestClient(app, root_path="/myapp").get("/openapi.json").json()
    assert schema["servers"][0] == {"url": "/myapp"}
    urls = _token_urls(schema)
    assert urls and all(url.startswith("/myapp/") for url in urls)


def test_without_a_prefix_the_schema_is_unchanged():
    schema = TestClient(app).get("/openapi.json").json()
    assert "servers" not in schema or all(s.get("url") != "/myapp" for s in schema["servers"])
    assert all(not url.startswith("/myapp") for url in _token_urls(schema))


def test_a_prefix_is_never_added_twice():
    schema = {"servers": [{"url": "/x"}], "components": {"securitySchemes": {"s": {"flows": {"password": {"tokenUrl": "/x/login"}}}}}}
    assert schema_for_prefix(schema, "/x") == schema
