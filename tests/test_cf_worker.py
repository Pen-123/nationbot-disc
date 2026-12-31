"""Cloudflare Worker BACKEND_URL auto-updater (mocked API)."""
import io
import json
import os
import unittest
from unittest import mock

from bot import cf_worker


class _Response:
    def __init__(self, status=200, payload=None):
        self.status = status
        self._payload = json.dumps(
            payload if payload is not None
            else {"success": True, "errors": [], "result": {}}
        ).encode()

    def read(self):
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


ENV = {"CF_API_TOKEN": "test-token-123",
       "CF_ACCOUNT_ID": "a" * 32,
       "CF_WORKER_NAME": "nationbot"}


class CfWorkerTests(unittest.TestCase):
    def setUp(self):
        cf_worker._reset_state_for_tests()

    def test_off_without_env(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertFalse(cf_worker.configured())
            self.assertFalse(cf_worker.notify_backend_url(
                "https://x-y.trycloudflare.com"))

    def test_invalid_url_rejected(self):
        with mock.patch.dict(os.environ, ENV, clear=True):
            for bad in ("", None, "notaurl", "ftp://x.com",
                        "https://user:pass@x.com", "https://x.com/?q=1"):
                self.assertFalse(cf_worker.notify_backend_url(bad))

    def test_push_once_patch_secrets_bulk(self):
        seen = {}

        def opener(request, timeout=None):
            seen["url"] = request.full_url
            seen["method"] = request.get_method()
            seen["auth"] = request.headers.get("Authorization")
            seen["body"] = json.loads(request.data.decode())
            return _Response()

        with mock.patch.dict(os.environ, ENV, clear=True):
            ok, detail = cf_worker._push_once(
                "https://abc-def.trycloudflare.com/", opener=opener)
        self.assertTrue(ok, detail)
        self.assertEqual(seen["method"], "PATCH")
        self.assertTrue(seen["url"].endswith(
            "/workers/scripts/nationbot/secrets-bulk"))
        self.assertEqual(seen["auth"], "Bearer test-token-123")
        secret = seen["body"]["secrets"]["BACKEND_URL"]
        self.assertEqual(secret["type"], "secret_text")
        self.assertEqual(secret["text"],
                         "https://abc-def.trycloudflare.com")

    def test_api_error_reported_without_token(self):
        import urllib.error

        def opener(request, timeout=None):
            raise urllib.error.HTTPError(
                request.full_url, 403, "Forbidden", {},
                io.BytesIO(json.dumps({
                    "success": False,
                    "errors": [{"code": 10000,
                                "message": "Authentication error"}],
                }).encode()))

        with mock.patch.dict(os.environ, ENV, clear=True):
            ok, detail = cf_worker._push_once(
                "https://abc.trycloudflare.com", opener=opener)
        self.assertFalse(ok)
        self.assertIn("403", detail)
        self.assertIn("Authentication error", detail)
        self.assertNotIn("test-token-123", detail)

    def test_retry_then_success(self):
        calls = {"n": 0}

        def opener(request, timeout=None):
            calls["n"] += 1
            if calls["n"] < 3:
                return _Response(500, {"success": False,
                                       "errors": []})
            return _Response()

        with mock.patch.dict(os.environ, ENV, clear=True):
            ok = cf_worker._push_with_retry(
                "https://abc.trycloudflare.com",
                opener=opener, sleep=lambda s: None)
        self.assertTrue(ok)
        self.assertEqual(calls["n"], 3)
        self.assertEqual(cf_worker._state["last_pushed"],
                         "https://abc.trycloudflare.com")

    def test_notify_dedupes_and_runs_in_thread(self):
        started = []

        class FakeThread:
            def __init__(self, target):
                self.target = target

            def start(self):
                started.append(self.target)

        with mock.patch.dict(os.environ, ENV, clear=True), \
                mock.patch.object(cf_worker, "_push_with_retry",
                                  return_value=True) as push:
            self.assertTrue(cf_worker.notify_backend_url(
                "https://abc.trycloudflare.com",
                _thread_factory=lambda t: FakeThread(t)))
            # Same URL again while in flight: no second thread.
            self.assertTrue(cf_worker.notify_backend_url(
                "https://abc.trycloudflare.com",
                _thread_factory=lambda t: FakeThread(t)))
            self.assertEqual(len(started), 1)
            started[0]()  # run the worker body
            push.assert_called_once()

    def test_tunnel_url_change_notifies(self):
        from bot import tunnel
        with mock.patch("bot.cf_worker.notify_backend_url") as notify:
            tunnel._set_tunnel_url(None)
            tunnel._set_tunnel_url("https://one.trycloudflare.com")
            tunnel._set_tunnel_url("https://one.trycloudflare.com")
            tunnel._set_tunnel_url("https://two.trycloudflare.com")
            tunnel._set_tunnel_url(None)
        self.assertEqual(
            [c.args[0] for c in notify.call_args_list],
            ["https://one.trycloudflare.com",
             "https://two.trycloudflare.com"])


if __name__ == "__main__":
    unittest.main()


class PublicUrlTests(unittest.TestCase):
    def setUp(self):
        cf_worker._reset_state_for_tests()

    def test_public_url_from_subdomain_env(self):
        env = dict(ENV, CF_WORKERS_SUBDOMAIN="multibots")
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(
                cf_worker.public_url(),
                "https://nationbot.multibots.workers.dev")

    def test_public_url_explicit_env_wins(self):
        env = dict(ENV, CF_WORKERS_SUBDOMAIN="multibots",
                   CF_PUBLIC_URL="https://map.example.com/")
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(cf_worker.public_url(),
                             "https://map.example.com")

    def test_public_url_none_without_env(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(cf_worker.public_url())

    def test_subdomain_discovery_via_api(self):
        seen = {}

        def opener(request, timeout=None):
            seen["url"] = request.full_url
            return _Response(payload={
                "success": True, "errors": [],
                "result": {"subdomain": "multibots"}})

        with mock.patch.dict(os.environ, ENV, clear=True):
            self.assertEqual(
                cf_worker._fetch_subdomain(opener=opener),
                "multibots")
            self.assertTrue(seen["url"].endswith(
                "/workers/subdomain"))
            self.assertEqual(
                cf_worker.public_url(),
                "https://nationbot.multibots.workers.dev")

    def test_player_links_never_show_tunnel_when_cf_configured(self):
        import bot.tunnel as tunnel
        from bot.commands.map_cog import dashboard_map_url
        tunnel._set_tunnel_url(
            "https://brave-otter-1234.trycloudflare.com")
        try:
            env = dict(ENV, CF_WORKERS_SUBDOMAIN="multibots")
            with mock.patch.dict(os.environ, env, clear=True):
                self.assertEqual(
                    tunnel.public_dashboard_url(),
                    "https://nationbot.multibots.workers.dev")
                self.assertEqual(
                    dashboard_map_url(),
                    "https://nationbot.multibots.workers.dev/app")
            # CF configured, hostname unknown yet: hide, don't leak.
            with mock.patch.dict(os.environ, ENV, clear=True), \
                    mock.patch.object(
                        cf_worker, "_ensure_subdomain_discovery",
                        return_value=False):
                self.assertIsNone(tunnel.public_dashboard_url())
            # No CF at all: tunnel fallback unchanged.
            with mock.patch.dict(os.environ, {}, clear=True):
                self.assertEqual(
                    tunnel.public_dashboard_url(),
                    "https://brave-otter-1234.trycloudflare.com")
        finally:
            tunnel._set_tunnel_url(None)
