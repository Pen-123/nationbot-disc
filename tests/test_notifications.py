"""Notification preferences: categories, de-ping, server mute,
critical never suppressed. Fake in-memory DB."""
import unittest

from bot import notifications as notif


class _Doc:
    def __init__(self, data):
        self._data = data
        self.exists = data is not None

    def to_dict(self):
        return dict(self._data or {})


class _Ref:
    def __init__(self, store, key):
        self.store, self.key = store, key

    def get(self):
        return _Doc(self.store.get(self.key))

    def set(self, data, merge=False):
        if merge and self.key in self.store:
            self.store[self.key] = {**self.store[self.key], **data}
        else:
            self.store[self.key] = dict(data)


class _Collection:
    def __init__(self, store):
        self.store = store

    def document(self, key):
        return _Ref(self.store, str(key))


class FakeDB:
    def __init__(self):
        self.cols = {}

    @property
    def client(self):
        outer = self

        class _Client:
            def collection(self, name):
                return _Collection(
                    outer.cols.setdefault(name, {}))
        return _Client()

    def get_civilization(self, user_id):
        return {"name": "Free Norge"} if str(user_id) == "42" \
            else None


class NotificationTests(unittest.TestCase):
    def setUp(self):
        self.db = FakeDB()

    def test_categorize(self):
        self.assertEqual(notif.categorize(
            "⚔️ X declared war on Y"), "wars")
        self.assertEqual(notif.categorize(
            "🔥 Rebels seized a province"), "rebels")
        self.assertEqual(notif.categorize(
            "💰 Tribute paid: 500 gold"), "economy")
        self.assertEqual(notif.categorize("🌤️ Nice day"), "other")

    def test_default_on_and_persist(self):
        self.assertTrue(all(
            notif.user_prefs(self.db, "42").values()))
        notif.set_user_pref(self.db, "42", "wars", False)
        prefs = notif.user_prefs(self.db, "42")
        self.assertFalse(prefs["wars"])
        self.assertTrue(prefs["rebels"])

    def test_muted_user_depigned_not_suppressed(self):
        notif.set_user_pref(self.db, "42", "wars", False)
        out = notif.apply(
            self.db, "⚔️ <@42> war declared on you!", guild_id=7)
        self.assertEqual(out, "⚔️ **Free Norge** war declared on you!")
        # Other categories still ping.
        out = notif.apply(
            self.db, "🔥 <@42> rebels seized land", guild_id=7)
        self.assertIn("<@42>", out)

    def test_master_off_depings_everything(self):
        notif.set_user_pref(self.db, "42", "all", False)
        out = notif.apply(
            self.db, "💰 <@42> loan due", guild_id=7)
        self.assertNotIn("<@", out)

    def test_server_mute_suppresses_post(self):
        notif.set_server_pref(self.db, 7, "economy", False)
        self.assertIsNone(notif.apply(
            self.db, "💰 Market crashed", guild_id=7))
        self.assertIsNotNone(notif.apply(
            self.db, "💰 Market crashed", guild_id=8))
        self.assertIsNotNone(notif.apply(
            self.db, "⚔️ War declared", guild_id=7))

    def test_critical_never_suppressed_or_depigned(self):
        notif.set_user_pref(self.db, "42", "all", False)
        notif.set_server_pref(self.db, 7, "all", False)
        text = "🏛️💥 CAPITAL FALLEN: <@42> your capital fell!"
        self.assertEqual(notif.apply(self.db, text, guild_id=7),
                         text)
        text = "🚨 <@42> justified and declared war!"
        self.assertEqual(notif.apply(self.db, text, guild_id=7),
                         text)


if __name__ == "__main__":
    unittest.main()


class ActivityResponsiveCssTests(unittest.TestCase):
    """Tablet Activity: login must never scroll off-screen."""

    def test_header_wraps_with_safe_areas(self):
        import pathlib
        html = pathlib.Path(
            "web/templates/activity.html").read_text()
        self.assertIn("viewport-fit=cover", html)
        self.assertIn("flex-wrap:wrap", html)
        self.assertIn("env(safe-area-inset-top)", html)
        self.assertIn("grid-template-rows:auto minmax(0,1fr) auto",
                      html)
        # The old clipped-header combo must not return.
        self.assertNotIn("overflow-x:auto", html)
        self.assertNotIn("grid-template-rows:52px", html)
        # Tablet/mobile breakpoints keep panels off the map.
        self.assertIn("@media(max-width:1180px)", html)
        self.assertIn("@media(max-width:640px)", html)
        self.assertIn("max-height:38dvh", html)
