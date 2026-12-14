"""
The plumbing every route shares: the one error shape, request ids, 405s,
health checks, and PATCH /me.
"""

from tests.conftest import API


async def test_health_and_ready(client):
    health = await client.get("/health")
    assert health.json() == {"status": "ok", "database": "ok", "redis": "ok"}
    ready = await client.get("/ready")
    assert ready.status_code == 200
    # No ingester has written yet: the market is "unknown", and that's not a 503.
    assert ready.json() == {"status": "ready", "postgres": "ok", "redis": "ok", "market": "unknown"}


async def test_every_error_has_the_one_shape_and_a_request_id(client):
    response = await client.get(f"{API}/nowhere")
    assert response.status_code == 404
    body = response.json()
    assert body["code"] == "NOT_FOUND"
    assert body["requestId"] == response.headers["X-Request-ID"]


async def test_a_client_request_id_is_kept_if_it_is_safe(client):
    kept = await client.get("/health", headers={"X-Request-ID": "android-42.abc"})
    assert kept.headers["X-Request-ID"] == "android-42.abc"
    replaced = await client.get("/health", headers={"X-Request-ID": "no spaces <script>"})
    assert replaced.headers["X-Request-ID"] != "no spaces <script>"


async def test_private_answers_are_never_cached(user_client, client):
    """The middleware adds the header to the first message going out, errors included."""
    assert (await user_client.get(f"{API}/me")).headers["Cache-Control"] == "private, no-store"
    assert (await client.get(f"{API}/me")).headers["Cache-Control"] == "private, no-store"  # the 401 too
    login_error = await client.post(f"{API}/auth/login", data={"username": "x@example.com", "password": "wrong-password"})
    assert login_error.headers["Cache-Control"] == "private, no-store"
    assert "cache-control" not in (await user_client.get("/health")).headers
    # Whole path segments only: an unknown /v1/meteor isn't "/v1/me".
    assert "cache-control" not in (await client.get(f"{API}/meteor")).headers


async def test_one_log_line_per_request_with_the_real_status_and_no_query_string(client, caplog):
    caplog.set_level("INFO", logger="app.requests")
    await client.get(f"{API}/nowhere?email=sara@example.com", headers={"X-Request-ID": "trace-7"})
    (record,) = [r for r in caplog.records if r.name == "app.requests"]
    assert (record.method, record.path, record.status) == ("GET", f"{API}/nowhere", 404)
    assert "sara" not in record.getMessage()
    assert record.duration_ms >= 0


async def test_405_lists_every_allowed_method(user_client):
    response = await user_client.delete(f"{API}/me")
    assert response.status_code == 405
    assert response.json()["code"] == "METHOD_NOT_ALLOWED"
    assert response.headers["Allow"] == "GET, HEAD, PATCH"


async def test_a_body_that_is_not_json_is_a_clean_error(user_client):
    response = await user_client.patch(f"{API}/me", content=b"{not json", headers={"Content-Type": "application/json"})
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"


async def test_nul_characters_are_a_422_not_a_500(user_client):
    response = await user_client.patch(f"{API}/me", json={"name": "Bad\u0000name"})
    assert response.status_code == 422


async def test_rename_me(user_client):
    response = await user_client.patch(f"{API}/me", json={"name": "  Sara A. "})
    assert response.status_code == 200
    assert response.json()["name"] == "Sara A."
    assert (await user_client.get(f"{API}/me")).json()["name"] == "Sara A."
