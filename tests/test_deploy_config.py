"""
Phase 8: the deployment rules that matter, pinned (as in FlagKit). Each check
was a decision or a finding in docs/PHASE_8A_SUMMARY.md: an edit to nginx.conf,
docker-compose.yml, the Dockerfile or Prometheus's files that undoes one
fails here, not in production. Plain text checks: no nginx or Docker needed.
"""

import re

import yaml

from app.core.config import PROJECT_ROOT, settings

NGINX = (PROJECT_ROOT / "deploy" / "nginx" / "nginx.conf").read_text()
COMPOSE_TEXT = (PROJECT_ROOT / "docker-compose.yml").read_text()
COMPOSE = yaml.safe_load(COMPOSE_TEXT)
SERVICES = COMPOSE["services"]
DOCKERFILE = (PROJECT_ROOT / "Dockerfile").read_text()
PROMETHEUS = yaml.safe_load((PROJECT_ROOT / "deploy" / "prometheus" / "prometheus.yml").read_text())
ALERTS = yaml.safe_load((PROJECT_ROOT / "deploy" / "prometheus" / "alerts.yml").read_text())


def directives(text: str) -> str:
    """The config without its comments (a rule mentioned in a comment doesn't count)."""
    return "\n".join(line.split("#", 1)[0] for line in text.splitlines())


def location(name: str) -> str:
    match = re.search(r"location " + re.escape(name) + r" \{(.*?)\n        \}", directives(NGINX), re.S)
    assert match is not None, name
    return match.group(1)


# ------------------------------------------------------------------ nginx


def test_the_websocket_is_upgraded_unbuffered_and_outlives_three_heartbeats():
    ws = location("= /v1/ws")
    assert "proxy_set_header Upgrade $http_upgrade;" in ws
    assert "proxy_set_header Connection $connection_upgrade;" in ws  # not the http block's Connection ""
    assert "proxy_http_version 1.1;" in ws
    assert "proxy_buffering off;" in ws
    seconds = int(re.search(r"proxy_read_timeout (\d+)s;", ws).group(1))
    assert 3 * settings.stream_heartbeat_seconds <= seconds <= 120
    # proxy_set_header in a location REPLACES the http block's: every header is repeated.
    for header in ("Host $host", "X-Forwarded-For $remote_addr", "X-Request-ID $request_id"):
        assert f"proxy_set_header {header};" in ws, header


def upstream(name: str) -> str:
    match = re.search(r"upstream " + re.escape(name) + r" \{(.*?)\n    \}", directives(NGINX), re.S)
    assert match is not None, name
    return match.group(1)


def test_a_replica_that_refused_one_socket_is_never_shut_out():
    """
    Phase 8's rolling-restart finding: with max_fails, a replica marked down
    comes back only when a probe request FINISHES, and a WebSocket probe
    finishes when the phone leaves (an hour). Both replicas were shut out
    (502 "no live upstreams") while idle. The stream has its own upstream.
    """
    assert "proxy_pass http://api_ws;" in location("= /v1/ws")
    stream = upstream("api_ws")
    assert re.search(r"server api:8016 resolve max_fails=0;", stream)
    assert "least_conn;" in stream  # after a rolling restart, new sockets fill the emptier replica
    assert "max_fails=1" in upstream("api")  # REST probes finish in ms: the passive check stays useful there


def test_nginx_can_hold_thousands_of_sockets():
    """Two connections per proxied socket: the default 512 a worker would refuse past ~250 phones."""
    connections = int(re.search(r"worker_connections (\d+);", directives(NGINX)).group(1))
    assert connections >= 16384
    assert SERVICES["proxy"]["ulimits"]["nofile"] >= 65536
    assert SERVICES["api"]["ulimits"]["nofile"] >= 65536


def test_the_client_address_is_overwritten_never_appended():
    """Appending ($proxy_add_x_forwarded_for) would let a phone choose its own IP for the per-IP limits."""
    config = directives(NGINX)
    assert "proxy_set_header X-Forwarded-For $remote_addr;" in config
    assert "proxy_add_x_forwarded_for" not in config
    assert "--forwarded-allow-ips '*'" in DOCKERFILE
    # ...which is only safe because nginx is the one way in: the API has no published port.
    assert "ports" not in SERVICES["api"]


def test_a_dead_replica_costs_half_a_second_and_then_the_other_one_answers():
    config = directives(NGINX)
    value = re.search(r"proxy_connect_timeout (\d+)(ms|s);", config)
    milliseconds = int(value.group(1)) * (1 if value.group(2) == "ms" else 1000)
    assert milliseconds <= 1000
    assert "proxy_next_upstream error timeout;" in config  # never non_idempotent: a POST isn't sent twice
    assert "non_idempotent" not in config
    assert "proxy_next_upstream_tries 2;" in config
    assert "resolve" in re.search(r"server api:8016[^;]*;", config).group(0)  # re-resolved: a recreated replica is found


def test_metrics_are_not_reachable_from_outside():
    assert "return 404;" in location("= /metrics")


# ------------------------------------------------------------------ Compose


def test_only_the_processes_that_need_the_internet_can_reach_it():
    """`internal` has no route out; an API replica (holding user data) can't call anywhere."""
    assert COMPOSE["networks"]["internal"]["internal"] is True
    for name in ("api", "redis", "migrate"):
        assert SERVICES[name]["networks"] == ["internal"], name
    for name in ("ingester", "worker"):  # the exchanges, CoinGecko, FCM
        assert "outside" in SERVICES[name]["networks"], name


def internal_aliases(service: str) -> list[str]:
    networks = SERVICES[service]["networks"]
    if isinstance(networks, list):
        return []
    return (networks.get("internal") or {}).get("aliases", [])


def test_processes_on_both_networks_talk_over_internal():
    """
    Phase 8's chaos finding: by the plain name `db`, the ingester (on both
    networks) reached PostgreSQL over `outside`; cutting its internet cut its
    database, and the market had no leader for 20 s. Names that exist on
    `internal` alone fix it, for every service on both networks.
    """
    environment = COMPOSE["x-app"]["environment"]
    database_host = re.search(r"@([\w.-]+):5432/", environment["DATABASE_URL"]).group(1)
    assert database_host == "db.internal" and database_host in internal_aliases("db")
    traces_host = re.search(r"//([\w.-]+):", environment["OTEL_EXPORTER_ENDPOINT"]).group(1)
    assert traces_host == "jaeger.internal" and traces_host in internal_aliases("jaeger")
    for name in ("ingester", "worker"):
        assert f"{name}.internal" in internal_aliases(name)
    for name, service in SERVICES.items():
        networks = service.get("networks", [])
        if isinstance(networks, dict) and "outside" in networks:
            assert networks["outside"] in ({}, None), name  # no alias on `outside`: nothing is reached by it


def test_published_ports_are_this_machine_only_except_the_front_door():
    for name, service in SERVICES.items():
        for port in service.get("ports", []):
            if name == "proxy":
                continue
            assert port.startswith("127.0.0.1:"), (name, port)


def test_the_connection_budget_fits_postgres():
    api = SERVICES["api"]
    api_pool = int(api["environment"]["DB_POOL_SIZE"]) * api["deploy"]["replicas"]
    worker_pool = int(SERVICES["worker"]["environment"]["DB_POOL_SIZE"])
    ingesters = SERVICES["ingester"]["deploy"]["replicas"] * 3  # the leader's lock + the DDL pool (1 + 1)
    assert api_pool + worker_pool + ingesters <= 80  # of PostgreSQL's 100: room for migrate, seed, psql
    for name in ("api", "worker"):
        assert SERVICES[name]["environment"]["DB_MAX_OVERFLOW"] == "0", name


def test_two_of_everything_that_can_fail_over():
    assert SERVICES["api"]["deploy"]["replicas"] >= 2
    assert SERVICES["ingester"]["deploy"]["replicas"] >= 2  # one leads, one waits for the lock


def test_shutdowns_have_time_to_drain():
    """The API says `closing` to every socket and spreads the reconnects (Phase 6B) before Docker kills it."""
    assert "--timeout-graceful-shutdown" in DOCKERFILE
    grace = int(re.search(r"--timeout-graceful-shutdown (\d+)", DOCKERFILE).group(1))
    assert int(SERVICES["api"]["stop_grace_period"].rstrip("s")) > grace


def test_no_secret_is_written_into_the_compose_file():
    for name in ("POSTGRES_PASSWORD", "JWT_SECRET_KEY", "DEMO_USER_PASSWORD"):
        for line in COMPOSE_TEXT.splitlines():
            if name in line and not line.strip().startswith("#") and ":" in line:
                assert "${" in line, line  # always from .env, never a value
    ignored = (PROJECT_ROOT / ".dockerignore").read_text().splitlines()
    assert ".env" in ignored and "secrets/" in ignored  # never baked into the image


def test_the_firebase_key_reaches_only_the_worker_as_a_secret_file():
    assert COMPOSE["secrets"]["firebase"]["file"] == "./secrets/firebase-service-account.json"
    for name, service in SERVICES.items():
        if name == "worker":
            assert service["secrets"] == ["firebase"]
            assert service["environment"]["FIREBASE_CREDENTIALS_FILE"] == "/run/secrets/firebase"
        else:
            assert "secrets" not in service, name


def test_tracing_is_on_in_compose_and_sampled():
    assert "OTEL_ENABLED: ${COMPOSE_OTEL_ENABLED:-true}" in COMPOSE_TEXT
    assert "OTEL_SAMPLE_RATIO: ${COMPOSE_OTEL_SAMPLE_RATIO:-0.1}" in COMPOSE_TEXT


def test_the_image_runs_as_a_user_not_root():
    assert re.search(r"^USER \w+", DOCKERFILE, re.M)


# ------------------------------------------------------------------ Prometheus


def test_prometheus_scrapes_every_replica_of_every_process():
    jobs = {job["job_name"]: job for job in PROMETHEUS["scrape_configs"]}
    assert set(jobs) >= {"api", "ingester", "worker"}
    for name in ("api", "ingester", "worker"):
        [discovery] = jobs[name]["dns_sd_configs"]  # every replica's address, not one picked by Docker's DNS
        expected = name if name == "api" else f"{name}.internal"  # api is on `internal` only anyway
        assert discovery["names"] == [expected]
    assert jobs["api"]["dns_sd_configs"][0]["port"] == 8016
    for name in ("ingester", "worker"):
        assert jobs[name]["dns_sd_configs"][0]["port"] == int(SERVICES[name]["environment"]["METRICS_PORT"])


def test_the_alerts_cover_each_way_the_market_fails_and_name_real_metrics():
    rules = {rule["alert"]: rule for group in ALERTS["groups"] for rule in group["rules"]}
    for name in ("NoLeadingIngester", "FeedLagHigh", "ManyQuotesStale", "PhonesBehind", "PushesFailing", "TargetDown"):
        assert name in rules, name
    # A polled price is ~30 s old by nature: the streamed-lag rule must leave it out.
    assert 'source!="coingecko"' in rules["FeedLagHigh"]["expr"]
    from app.core.metrics import REGISTRY

    known = set()
    for family in REGISTRY.collect():
        known.add(family.name)
    known = known | {
        # Read at scrape time from a running ingester / hub (not in an idle test process).
        "ct_ingester_leader", "ct_market_quotes_stale", "ct_market_coins", "ct_ticks", "ct_hub_events", "ct_feed_events",
    }
    for rule in rules.values():
        for metric in re.findall(r"\b(ct_[a-z0-9_]+)", rule["expr"]):
            base = re.sub(r"_(bucket|count|sum|total)$", "", metric)
            assert base in known, (rule["alert"], metric)
