"""Named Cloudflare tunnel (stable dashboard link) selection,
supervision, and token secrecy. Subprocess/threading are mocked —
no cloudflared is downloaded or run."""
import logging
from unittest import mock
from types import SimpleNamespace

import pytest

import bot.tunnel as tunnel

TOKEN = "eyJtest-secret-tunnel-token-do-not-log"
ENV_VARS = ("CLOUDFLARE_TUNNEL_TOKEN", "TUNNEL_TOKEN", "DASHBOARD_URL",
            "WEBSITE_URL", "NATIONBOT_TUNNEL", "RENDER",
            "RENDER_EXTERNAL_URL", "RENDER_EXTERNAL_HOSTNAME",
            "RENDER_SERVICE_ID",
            "NATIONBOT_TUNNEL_PROTOCOL",
            "NATIONBOT_TUNNEL_REGISTER_TIMEOUT")


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    tunnel._set_tunnel_url(None)
    tunnel._set_registered(False, pending_url="")
    yield
    tunnel._set_tunnel_url(None)
    tunnel._set_registered(False, pending_url="")


class FakeProcess:
    def __init__(self, lines=()):
        self.stdout = iter(lines)
        self.waited = False
        self.terminated = False

    def wait(self):
        self.waited = True
        return 0

    def poll(self):
        return 0 if self.waited or self.terminated else None

    def terminate(self):
        self.terminated = True


def _mock_supervisor(monkeypatch, lines=(), popen_error=None):
    """Mock ensure_cloudflared/Popen/sleep; return (calls, sleeps)."""
    calls, sleeps = [], []

    def fake_popen(argv, **kwargs):
        calls.append((argv, kwargs))
        if popen_error is not None:
            raise popen_error
        return FakeProcess(lines)

    monkeypatch.setattr(tunnel, "ensure_cloudflared",
                        lambda: "/cache/cloudflared")
    monkeypatch.setattr(tunnel, "subprocess", SimpleNamespace(
        Popen=fake_popen, PIPE="PIPE", STDOUT="STDOUT"))
    monkeypatch.setattr(tunnel, "time",
                        SimpleNamespace(sleep=sleeps.append))
    return calls, sleeps


def _mock_thread(monkeypatch):
    created = []

    class FakeThread:
        def __init__(self, target=None, args=(), name=None, daemon=None):
            self.target, self.args = target, args
            self.name, self.daemon = name, daemon
            self.started = False
            created.append(self)

        def start(self):
            self.started = True

    monkeypatch.setattr(tunnel, "threading",
                        SimpleNamespace(Thread=FakeThread))
    return created


# ---- env selection ----

def test_token_precedence_and_fallback(monkeypatch):
    assert tunnel.tunnel_token() is None
    monkeypatch.setenv("TUNNEL_TOKEN", " fallback-token ")
    assert tunnel.tunnel_token() == "fallback-token"
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", " primary-token ")
    assert tunnel.tunnel_token() == "primary-token"
    # Empty primary falls through to the fallback name.
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", "  ")
    assert tunnel.tunnel_token() == "fallback-token"


def test_mode_named_runs_even_with_dashboard_url(monkeypatch):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com/")
    assert tunnel.tunnel_mode() == "named"
    # Unlike plain configured mode, the tunnel must run: it is
    # what serves the stable hostname.
    assert tunnel.should_start_tunnel() is True
    assert tunnel.public_dashboard_url() == "https://map.example.com"


def test_mode_named_without_dashboard_url_still_starts(monkeypatch):
    monkeypatch.setenv("TUNNEL_TOKEN", TOKEN)
    assert tunnel.tunnel_mode() == "named"
    assert tunnel.should_start_tunnel() is True
    # Hostname unknown to the bot: no public URL until it is set.
    assert tunnel.public_dashboard_url() is None


def test_mode_named_website_url_fallback(monkeypatch):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("WEBSITE_URL", "https://map.example.com")
    assert tunnel.tunnel_mode() == "named"
    assert tunnel.public_dashboard_url() == "https://map.example.com"


def test_mode_configured_quick_and_off(monkeypatch):
    assert tunnel.tunnel_mode() == "quick"
    assert tunnel.should_start_tunnel() is True
    monkeypatch.setenv("DASHBOARD_URL", "https://example.com")
    assert tunnel.tunnel_mode() == "configured"
    assert tunnel.should_start_tunnel() is False
    monkeypatch.delenv("DASHBOARD_URL")
    # NATIONBOT_TUNNEL=0 disables the named tunnel too.
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("NATIONBOT_TUNNEL", "0")
    assert tunnel.tunnel_mode() == "off"
    assert tunnel.should_start_tunnel() is False


def test_render_external_url_is_default_and_kills_quick_tunnel(
        monkeypatch, caplog):
    monkeypatch.setenv("RENDER", "true")
    monkeypatch.setenv(
        "RENDER_EXTERNAL_URL", "https://nationbot.onrender.com/")
    assert tunnel.on_render() is True
    assert tunnel.configured_dashboard_url() == \
        "https://nationbot.onrender.com"
    assert tunnel.public_dashboard_url() == \
        "https://nationbot.onrender.com"
    assert tunnel.tunnel_mode() == "configured"
    assert tunnel.should_start_tunnel() is False
    created = _mock_thread(monkeypatch)
    with caplog.at_level(logging.INFO, logger="bot.tunnel"):
        assert tunnel.start_tunnel_async(10000) is False
    assert created == []
    assert "Render detected" in caplog.text
    assert "auto-disabled" in caplog.text


def test_render_detection_variants_and_explicit_url_wins(monkeypatch):
    # External URL alone (no RENDER flag) still means Render.
    monkeypatch.setenv(
        "RENDER_EXTERNAL_URL", "https://nationbot.onrender.com")
    assert tunnel.on_render() is True
    assert tunnel.tunnel_mode() == "configured"
    # Explicit DASHBOARD_URL overrides Render's default.
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com")
    assert tunnel.configured_dashboard_url() == \
        "https://map.example.com"
    assert tunnel.tunnel_mode() == "configured"
    # Hostname-only fallback.
    monkeypatch.delenv("DASHBOARD_URL")
    monkeypatch.delenv("RENDER_EXTERNAL_URL")
    monkeypatch.setenv(
        "RENDER_EXTERNAL_HOSTNAME", "nationbot.onrender.com")
    assert tunnel.configured_dashboard_url() == \
        "https://nationbot.onrender.com"
    # RENDER flag with no public URL: no quick tunnel either.
    monkeypatch.delenv("RENDER_EXTERNAL_HOSTNAME")
    monkeypatch.setenv("RENDER", "true")
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    assert tunnel.tunnel_mode() == "off"
    assert tunnel.should_start_tunnel() is False
    # Explicit force is the only way back to a tunnel on Render.
    monkeypatch.setenv("NATIONBOT_TUNNEL", "force")
    assert tunnel.tunnel_mode() == "named"
    monkeypatch.delenv("CLOUDFLARE_TUNNEL_TOKEN")
    assert tunnel.tunnel_mode() == "quick"


def test_tunnel_command_shapes():
    # Token is in argv (only way `tunnel run` accepts it) but the
    # command list must never be logged — see secrecy tests below.
    assert tunnel._tunnel_command("/bin/cloudflared", 5000, TOKEN) == [
        "/bin/cloudflared", "tunnel", "run", "--protocol", "http2",
        "--token", TOKEN]
    assert tunnel._tunnel_command(
        "/bin/cloudflared", 5000, TOKEN, protocol="quic") == [
        "/bin/cloudflared", "tunnel", "run", "--protocol", "quic",
        "--token", TOKEN]
    assert tunnel._tunnel_command("/bin/cloudflared", 25638) == [
        "/bin/cloudflared", "tunnel", "--no-autoupdate",
        "--protocol", "http2",
        "--url", "http://127.0.0.1:25638"]
    assert tunnel._tunnel_command(
        "/bin/cloudflared", 25638, protocol="quic")[-4:] == [
        "--protocol", "quic", "--url", "http://127.0.0.1:25638"]


def test_redact_scrubs_token():
    assert tunnel._redact(f"boom {TOKEN} boom", TOKEN) == "boom *** boom"
    assert tunnel._redact("plain", None) == "plain"


# ---- supervisor (mocked subprocess) ----

def test_named_supervisor_runs_token_command_and_retries(
        monkeypatch, caplog):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com")
    lines = [f"INF token echo {TOKEN}\n",
             "INF Registered tunnel connection connIndex=0\n"]
    calls, sleeps = _mock_supervisor(monkeypatch, lines)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(25638, _max_cycles=3)
    # Same supervision as the quick tunnel: 3 attempts, 15s apart.
    assert len(calls) == 3
    assert sleeps == [15, 15]
    for argv, kwargs in calls:
        assert argv == ["/cache/cloudflared", "tunnel", "run",
                        "--protocol", "http2", "--token", TOKEN]
        assert kwargs["stdout"] == "PIPE"
    # Token never logged, even when cloudflared output echoes it.
    assert TOKEN not in caplog.text
    assert "Named dashboard tunnel live: https://map.example.com/app" \
        in caplog.text
    # Stored URL cleared after the tunnel dies; the configured
    # stable URL is still what the button uses.
    assert tunnel.get_tunnel_url() is None
    assert tunnel.public_dashboard_url() == "https://map.example.com"


def test_named_supervisor_without_dashboard_url(monkeypatch, caplog):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    lines = ["INF Registered tunnel connection connIndex=0\n"]
    calls, _ = _mock_supervisor(monkeypatch, lines)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(5000, _max_cycles=3)
    assert len(calls) == 3  # tunnel still runs
    assert TOKEN not in caplog.text
    assert "DASHBOARD_URL unset" in caplog.text
    assert tunnel.public_dashboard_url() is None


def test_quick_tunnel_fallback_unchanged(monkeypatch, caplog):
    lines = ["INF | https://brave-otter-1234.trycloudflare.com |\n",
             "INF Registered tunnel connection connIndex=0 "
             "protocol=http2\n"]
    calls, sleeps = _mock_supervisor(monkeypatch, lines)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(5000, _max_cycles=3)
    assert len(calls) == 3
    assert sleeps == [15, 15]
    for argv, _kwargs in calls:
        assert argv == ["/cache/cloudflared", "tunnel",
                        "--no-autoupdate", "--protocol", "http2",
                        "--url", "http://127.0.0.1:5000"]
    assert "Dashboard tunnel live (backend): " \
        "https://brave-otter-1234.trycloudflare.com" in caplog.text
    assert tunnel.get_tunnel_url() is None  # cleared on exit


def test_popen_error_redacts_token(monkeypatch, caplog):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    _mock_supervisor(monkeypatch,
                     popen_error=OSError(f"exec failed: --token {TOKEN}"))
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(5000)  # must not raise
    assert TOKEN not in caplog.text
    assert "***" in caplog.text


# ---- start_tunnel_async ----

def test_start_named_missing_dashboard_url_warns_but_starts(
        monkeypatch, caplog):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    created = _mock_thread(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        assert tunnel.start_tunnel_async(5000) is True
    assert len(created) == 1
    assert created[0].started is True
    assert created[0].args == (5000, TOKEN)
    assert "DASHBOARD_URL" in caplog.text
    assert "will still run" in caplog.text
    assert TOKEN not in caplog.text


def test_start_named_with_dashboard_url_no_warning(monkeypatch, caplog):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com")
    created = _mock_thread(monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        assert tunnel.start_tunnel_async(5000) is True
    assert created[0].args == (5000, TOKEN)
    assert "stable dashboard URL https://map.example.com" in caplog.text
    assert TOKEN not in caplog.text


def test_start_quick_passes_no_token(monkeypatch):
    created = _mock_thread(monkeypatch)
    assert tunnel.start_tunnel_async(5000) is True
    assert created[0].args == (5000, None)


def test_start_configured_and_disabled_spawn_nothing(monkeypatch):
    created = _mock_thread(monkeypatch)
    monkeypatch.setenv("DASHBOARD_URL", "https://example.com")
    assert tunnel.start_tunnel_async(5000) is False
    monkeypatch.delenv("DASHBOARD_URL")
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    monkeypatch.setenv("NATIONBOT_TUNNEL", "0")
    assert tunnel.start_tunnel_async(5000) is False
    assert created == []


def test_quick_tunnel_respawns_forever_after_death(monkeypatch):
    # Random expiry: tunnel comes up, dies, must respawn with a
    # fresh URL — never "gave up" until bot restart.
    for var in ("CLOUDFLARE_TUNNEL_TOKEN", "TUNNEL_TOKEN",
                "DASHBOARD_URL", "WEBSITE_URL"):
        monkeypatch.delenv(var, raising=False)
    lines = ["INF https://brave-otter-1234.trycloudflare.com\n",
             "INF Registered tunnel connection connIndex=0\n"]
    calls, sleeps = _mock_supervisor(monkeypatch, lines)
    tunnel._run_tunnel(5000, _max_cycles=7)
    assert len(calls) == 7  # beyond old 3-attempt give-up cap
    assert sleeps == [15] * 6  # backoff resets: it came up


def test_health_monitor_kills_hung_tunnel():
    class FakeProcess:
        def __init__(self):
            self.killed = False
        def poll(self):
            return 0 if self.killed else None
        def terminate(self):
            self.killed = True
    proc = FakeProcess()
    failures = tunnel._health_monitor(
        proc, "https://map.example.com", interval=0,
        failures_to_kill=3, grace=0,
        healthy=lambda url: False, sleep=lambda s: None)
    assert proc.killed and failures == 3
    # Healthy tunnel is left alone (process exits on its own).
    proc2 = FakeProcess()
    checks = {"n": 0}
    def healthy(url):
        checks["n"] += 1
        if checks["n"] >= 3:
            proc2.killed = True  # simulate natural exit
        return True
    tunnel._health_monitor(
        proc2, "https://map.example.com", interval=0,
        failures_to_kill=3, grace=0, healthy=healthy,
        sleep=lambda s: None)
    assert checks["n"] >= 3


# ---- health probe: /health, reasons, local vs public ----

class _FakeResponse:
    def __init__(self, status):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _opener(status_by_path, calls):
    def open_fn(request, timeout=None):
        calls.append((request.full_url, timeout))
        status = status_by_path[request.full_url.rsplit(
            ".com", 1)[-1] or "/"]
        if status >= 400:
            raise tunnel.urllib.error.HTTPError(
                request.full_url, status, "err", None, None)
        return _FakeResponse(status)
    return open_fn


def test_probe_hits_health_not_map():
    calls = []
    ok, reason = tunnel._tunnel_healthy(
        "https://x.trycloudflare.com",
        opener=_opener({"/health": 200}, calls))
    assert ok and reason == "HTTP 200"
    assert calls == [("https://x.trycloudflare.com/health",
                      tunnel.HEALTH_TIMEOUT_SECONDS)]


def test_probe_reason_http_502_and_exception():
    calls = []
    ok, reason = tunnel._tunnel_healthy(
        "https://x.trycloudflare.com",
        opener=_opener({"/health": 502}, calls))
    assert not ok and reason == "HTTP 502"

    def boom(request, timeout=None):
        raise TimeoutError("timed out")
    ok, reason = tunnel._tunnel_healthy(
        "https://x.trycloudflare.com", opener=boom)
    assert not ok and reason.startswith("TimeoutError")


def test_probe_health_404_falls_back_to_root():
    calls = []
    ok, reason = tunnel._tunnel_healthy(
        "https://x.trycloudflare.com",
        opener=_opener({"/health": 404, "/": 200}, calls))
    assert ok and "404" in reason
    assert [c[0] for c in calls] == [
        "https://x.trycloudflare.com/health",
        "https://x.trycloudflare.com/"]
    # Both 404: something else is serving — unhealthy.
    ok, reason = tunnel._tunnel_healthy(
        "https://x.trycloudflare.com",
        opener=_opener({"/health": 404, "/": 404}, []))
    assert not ok and "404" in reason


def test_local_probe_url_and_timeout():
    calls = []

    def open_fn(request, timeout=None):
        calls.append((request.full_url, timeout))
        return _FakeResponse(200)
    ok, _reason = tunnel._local_healthy(25638, opener=open_fn)
    assert ok
    assert calls == [("http://127.0.0.1:25638/health",
                      tunnel.LOCAL_HEALTH_TIMEOUT_SECONDS)]


class _HealthProcess:
    def __init__(self, max_polls=100):
        self.killed = False
        self.polls = 0
        self.max_polls = max_polls

    def poll(self):
        self.polls += 1
        if self.killed or self.polls > self.max_polls:
            return 0
        return None

    def terminate(self):
        self.killed = True


def test_monitor_local_down_never_kills(caplog):
    # Dashboard down locally + public failing: respawn cannot
    # fix it, so cloudflared must survive every check.
    proc = _HealthProcess(max_polls=6)
    with caplog.at_level(logging.WARNING, logger="bot.tunnel"):
        failures = tunnel._health_monitor(
            proc, "https://x.trycloudflare.com", interval=0,
            failures_to_kill=3, grace=0,
            healthy=lambda url: (False, "HTTP 502"),
            local_healthy=lambda: (False, "URLError: refused"),
            sleep=lambda s: None)
    assert not proc.killed and failures == 0
    assert "NOT killing cloudflared" in caplog.text
    assert "URLError: refused" in caplog.text
    assert "HTTP 502" in caplog.text


def test_monitor_public_down_local_ok_kills_with_reason(caplog):
    proc = _HealthProcess()
    with caplog.at_level(logging.WARNING, logger="bot.tunnel"):
        failures = tunnel._health_monitor(
            proc, "https://x.trycloudflare.com", interval=0,
            failures_to_kill=3, grace=0,
            healthy=lambda url: (False, "HTTP 530"),
            local_healthy=lambda: (True, "HTTP 200"),
            sleep=lambda s: None)
    assert proc.killed and failures == 3
    assert "health check failed (1/3)" in caplog.text
    assert "HTTP 530" in caplog.text
    assert "local dashboard healthy" in caplog.text


def test_monitor_local_down_resets_banked_failures():
    # 2 public failures, then local dies: banked failures reset,
    # so recovery of localhost doesn't instantly kill the tunnel.
    proc = _HealthProcess(max_polls=8)
    public = iter([(False, "HTTP 502"), (False, "HTTP 502")]
                  + [(False, "HTTP 502")] * 10)
    local = iter([(True, "HTTP 200"), (True, "HTTP 200"),
                  (False, "down")] + [(True, "HTTP 200")] * 10)
    failures = tunnel._health_monitor(
        proc, "https://x.trycloudflare.com", interval=0,
        failures_to_kill=3, grace=0,
        healthy=lambda url: next(public),
        local_healthy=lambda: next(local),
        sleep=lambda s: None)
    # After reset it needs 3 fresh failures: checks 4,5,6 kill.
    assert proc.killed and failures == 3


def test_probe_dns_failure_labelled():
    import socket
    import urllib.error

    def dns_boom(request, timeout=None):
        raise urllib.error.URLError(
            socket.gaierror(-2, "Name or service not known"))
    ok, reason = tunnel._tunnel_healthy(
        "https://x.trycloudflare.com", opener=dns_boom)
    assert not ok and reason.startswith("DNS")
    assert tunnel._reason_is_dns(reason)
    assert tunnel._reason_is_dns(
        "URLError: <urlopen error [Errno -2] Name or service "
        "not known>")
    assert not tunnel._reason_is_dns("HTTP 502")
    assert not tunnel._reason_is_dns("TimeoutError: timed out")


def test_monitor_dns_inconclusive_never_kills(caplog):
    # Container DNS cannot resolve *.trycloudflare.com while
    # local /health is 200: inconclusive, tunnel kept, one info.
    proc = _HealthProcess(max_polls=8)
    with caplog.at_level(logging.INFO, logger="bot.tunnel"):
        failures = tunnel._health_monitor(
            proc, "https://x.trycloudflare.com", interval=0,
            failures_to_kill=3, grace=0,
            healthy=lambda url: (
                False, "DNS: <urlopen error [Errno -2] Name or "
                       "service not known>"),
            local_healthy=lambda: (True, "HTTP 200"),
            sleep=lambda s: None)
    assert not proc.killed and failures == 0
    assert caplog.text.count("inconclusive") == 1
    assert "health check failed" not in caplog.text


def test_monitor_dns_does_not_reset_banked_failures():
    # 2 real failures, DNS blip, 1 real failure: still kills.
    proc = _HealthProcess(max_polls=10)
    public = iter([(False, "HTTP 502"), (False, "HTTP 502"),
                   (False, "DNS: Name or service not known"),
                   (False, "HTTP 502")] + [(True, "HTTP 200")] * 10)
    failures = tunnel._health_monitor(
        proc, "https://x.trycloudflare.com", interval=0,
        failures_to_kill=3, grace=0,
        healthy=lambda url: next(public),
        local_healthy=lambda: (True, "HTTP 200"),
        sleep=lambda s: None)
    assert proc.killed and failures == 3


# ---- registration gating / protocol fallback / output logging ----

def test_protocol_env_override(monkeypatch):
    assert tunnel.tunnel_protocols() == ["http2", "quic"]
    monkeypatch.setenv("NATIONBOT_TUNNEL_PROTOCOL", "quic")
    assert tunnel.tunnel_protocols() == ["quic"]
    monkeypatch.setenv("NATIONBOT_TUNNEL_PROTOCOL", "HTTP2")
    assert tunnel.tunnel_protocols() == ["http2"]
    monkeypatch.setenv("NATIONBOT_TUNNEL_PROTOCOL", "auto")
    assert tunnel.tunnel_protocols() == ["http2", "quic"]
    monkeypatch.setenv("NATIONBOT_TUNNEL_PROTOCOL", "bogus")
    assert tunnel.tunnel_protocols() == ["http2", "quic"]


def test_quick_url_alone_not_live_and_retries_other_protocol(
        monkeypatch, caplog):
    # URL printed, never registers: NOT announced live, stored
    # URL stays None, supervisor switches http2 -> quic fast.
    lines = ["INF | https://dead-host-1234.trycloudflare.com |",
             "ERR Failed to dial edge error=\"UDP blocked\" "
             "protocol=quic"]
    calls, sleeps = _mock_supervisor(monkeypatch, lines)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(5000, _max_cycles=3)
    protocols = [argv[argv.index("--protocol") + 1]
                 for argv, _ in calls]
    assert protocols == ["http2", "quic", "http2"]
    assert sleeps[0] == tunnel.PROTOCOL_RETRY_DELAY_SECONDS
    assert "Dashboard tunnel live" not in caplog.text
    assert "NOT live yet" in caplog.text
    # Relevant cloudflared output is logged so failure is visible.
    assert "cloudflared: ERR Failed to dial edge" in caplog.text
    assert tunnel.get_tunnel_url() is None
    assert not tunnel.tunnel_registered()


def test_quick_registered_before_url_still_announces(
        monkeypatch, caplog):
    lines = ["INF Registered tunnel connection connIndex=0",
             "INF | https://brave-otter-1234.trycloudflare.com |"]
    _mock_supervisor(monkeypatch, lines)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(5000, _max_cycles=1)
    assert "Dashboard tunnel live (backend): " \
        "https://brave-otter-1234.trycloudflare.com" in caplog.text


def test_output_logging_redacts_token_and_caps(monkeypatch, caplog):
    monkeypatch.setenv("CLOUDFLARE_TUNNEL_TOKEN", TOKEN)
    lines = [f"ERR connection failed token={TOKEN} n={i}"
             for i in range(tunnel.MAX_LOGGED_LINES + 5)]
    lines.append("INF Registered tunnel connection connIndex=0")
    _mock_supervisor(monkeypatch, lines)
    with caplog.at_level(logging.DEBUG, logger="bot.tunnel"):
        tunnel._run_tunnel(5000, _max_cycles=1)
    assert TOKEN not in caplog.text
    assert "***" in caplog.text
    assert caplog.text.count("cloudflared: ERR") == \
        tunnel.MAX_LOGGED_LINES
    assert "suppressed (rate limit)" in caplog.text


def test_registration_watchdog_kills_unregistered():
    import threading as real_threading
    proc = _HealthProcess(max_polls=1000)
    proc.poll = lambda: 0 if proc.killed else None
    registered = real_threading.Event()
    done = real_threading.Event()

    def terminate():
        proc.killed = True
        done.set()  # reader loop ended, as in _run_one_tunnel
    proc.terminate = terminate
    killed = tunnel._registration_watchdog(
        proc, registered, done, timeout=0.01, protocol="http2",
        pending={"url": "https://x.trycloudflare.com"})
    assert killed and proc.killed


def test_registration_watchdog_spares_registered():
    import threading as real_threading
    proc = _HealthProcess(max_polls=1000)
    registered = real_threading.Event()
    registered.set()
    done = real_threading.Event()
    killed = tunnel._registration_watchdog(
        proc, registered, done, timeout=0.01, protocol="quic",
        pending={"url": None})
    assert not killed and not proc.killed


def test_monitor_dns_unregistered_counts_as_failure(caplog):
    # DNS failure + never registered = hostname never published:
    # real failure, kills after 3 (supervisor retries protocol).
    proc = _HealthProcess(max_polls=10)
    with caplog.at_level(logging.WARNING, logger="bot.tunnel"):
        failures = tunnel._health_monitor(
            proc, "https://x.trycloudflare.com", interval=0,
            failures_to_kill=3, grace=0,
            healthy=lambda url: (
                False, "DNS: Name or service not known"),
            local_healthy=lambda: (True, "HTTP 200"),
            registered=lambda: False,
            sleep=lambda s: None)
    assert proc.killed and failures == 3
    assert "health check failed (1/3)" in caplog.text


def test_monitor_dns_registered_still_inconclusive(caplog):
    proc = _HealthProcess(max_polls=6)
    with caplog.at_level(logging.INFO, logger="bot.tunnel"):
        failures = tunnel._health_monitor(
            proc, "https://x.trycloudflare.com", interval=0,
            failures_to_kill=3, grace=0,
            healthy=lambda url: (
                False, "DNS: Name or service not known"),
            local_healthy=lambda: (True, "HTTP 200"),
            registered=lambda: True,
            sleep=lambda s: None)
    assert not proc.killed and failures == 0
    assert "inconclusive" in caplog.text


def test_render_startup_pushes_render_url_to_worker(monkeypatch):
    monkeypatch.setenv("RENDER", "true")
    monkeypatch.setenv(
        "RENDER_EXTERNAL_URL", "https://nationbot.onrender.com")
    # Even with DASHBOARD_URL wrongly set to the Worker front door,
    # the backend pushed is the real Render URL, never workers.dev.
    monkeypatch.setenv(
        "DASHBOARD_URL",
        "https://nationbot.multibots.workers.dev")
    assert tunnel.backend_url_for_worker() == \
        "https://nationbot.onrender.com"
    with mock.patch(
            "bot.cf_worker.push_startup_backend_url",
            return_value=True) as push:
        assert tunnel.start_tunnel_async(10000) is False
    push.assert_called_once_with(
        "https://nationbot.onrender.com",
        source="RENDER_EXTERNAL_URL")


def test_configured_startup_pushes_dashboard_url(monkeypatch):
    monkeypatch.setenv("DASHBOARD_URL", "https://map.example.com")
    with mock.patch(
            "bot.cf_worker.push_startup_backend_url",
            return_value=True) as push:
        assert tunnel.start_tunnel_async(5000) is False
    push.assert_called_once_with(
        "https://map.example.com",
        source="DASHBOARD_URL/WEBSITE_URL")
