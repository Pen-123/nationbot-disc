# Operation D-T-A — Discord To App

NationBot's HOI4-style map as a Discord **Activity** (embedded web
app inside Discord) and as a normal web page. No new Discord app is
needed: Pen enables Activities on the **existing NationBot
application** he owns.

- Page: `/app` (alias `/activity`; Discord loads it at
  `/?frame_id=...`) — full-screen province map
  (existing `data/map_polygons.json` geometry), click province →
  nation panel, top resource bar + date, Diplomacy / Economy /
  Military / Wars tabs, active-fronts panel with war momentum,
  live polling of `/api/ownership` + `/api/wars` every 10s.
- Outside Discord it is a normal read-only web page ("Web mode").
  Inside Discord (`frame_id` in the URL) it loads the Embedded App
  SDK, runs OAuth `identify`, and selects your nation.

## Website-first login (temporary, works today)

No Activity approval or stable domain needed to log in on the
website `/app` page. Two routes, same signed httpOnly session
cookie (7 days, `Logout` in the top bar), your Discord name +
nation shown and your nation auto-selected:

1. **Login with Discord** (`/auth/discord` → callback
   `/auth/discord/callback`): OAuth2 `identify` only, CSRF
   `state` cookie, server-side code exchange, access token
   discarded after fetching `/users/@me`. Needs
   `DISCORD_CLIENT_ID`/`DISCORD_CLIENT_SECRET` env **and** the
   exact redirect URI registered in Developer Portal →
   OAuth2 → Redirects: `{DASHBOARD_URL}/auth/discord/callback`.
   Discord matches redirect URIs verbatim, so when the
   trycloudflare quick-tunnel hostname changes, this route
   breaks until Pen updates the portal (or a stable domain
   lands). That is expected — use route 2 meanwhile.
2. **`.link` code** (alias `.weblogin`, `/info link`): bot DMs
   you (ephemeral on slash) a one-time code, valid 10 minutes;
   type it in the `.link code` box on `/app`. Works on ANY
   current website URL — no portal change when the tunnel
   rotates. Only an HMAC of the code is stored, redemption
   consumes it atomically, issuing a new code kills the old
   one, and repeated wrong guesses are rate-limited per IP.
   Never share a code; it logs in as you.

Set `FLASK_SECRET_KEY` on the host so sessions/codes survive
restarts (otherwise a per-process key logs everyone out on
redeploy). Optional `WEB_LOGIN_SECRET` overrides the code HMAC
key. Login unlocks the **⚔ Attack tab** and the **⌨ Command
Centre** (below).

## Attacking from the website

Logged in on `/app`, click a foreign province/nation → **⚔ Attack**
tab: domain (land/sea/air/combined), formation, campaign strategy
and intensity 1-10, with the exact Discord `.tactics` preview
(win chance, expected losses, costs, campaign capture meter,
blockers). Buttons run **Justify** (goal picker, 1 minute) →
**Declare** → **Launch** (two-step confirm), result toast + battle
log, map refreshes. Bot nations are valid targets.

Server side (`bot/web_attack.py` + `POST /api/app/attack/preview`
and `/api/app/attack/action`): session required (401 logged out),
CSRF token + same-origin (403), per-user/IP rate limits (preview
30/min, actions 12/min), validated inputs. Execution invokes the
real Discord callbacks (`.justify` core, `.declare`, tactics launch
router into `.attack`/`.airattack`/`.navalattack`/`.navalblockade`)
— union/ally/coalition, truce/ceasefire, war-state, range, campaign
direct-strategy gate, costs, fatigue and the 5s cooldown all re-run
exactly as in Discord; there is no web-only bypass. In the bot
process actions are scheduled onto the bot event loop, so per-user
locks and cooldowns are shared with Discord. Every action writes an
audit event (`web_justify`/`web_declare`/`web_attack`).

## Command Centre — everything in the app

Top bar **⌨ Commands** opens the palette: search + category
filter over all **277** catalogued commands, quick-action
buttons (economy, military, dropship/corp, market/bank/loans,
research, pacts…), an arguments form per command and an output
log. **245 are runnable** from the app; 32 stay Discord-only
(admin/host control, destructive typed-confirm flows, attachment
/ DM / gateway commands) and are listed in the palette with the
reason. Execution (`POST /api/app/command`, `bot/web_commands.py`)
is whitelist-only (the `.warhelp` catalogue), converts arguments
per the callback's declared parameters (nation names resolve to
members, bots included), and invokes the **real Discord
callbacks** — guards, costs, internal cooldowns and per-user
locks re-run; discord.py decorator cooldowns are re-enforced
server-side. Session + CSRF + origin + rate limit required;
every run writes a `web_command` audit event. Button/menu-only
flows render their embed as text — use the text-arguments form
(e.g. `.dropship source Name | pitch`, `.corp register tech llc`).

## Pen: exact Developer Portal steps

1. Go to <https://discord.com/developers/applications> and open the
   **NationBot** application (the one whose bot token the host runs).
2. Left sidebar → **Activities** → **Enable Activities** (one-time;
   if a "request access" form appears, submit it and wait for
   approval before continuing).
3. **Activities → Settings**: set the activity name/description,
   supported platforms (Web + Desktop + iOS + Android), and max
   participants if asked.
4. **Activities → URL Mappings** — add exactly, **longest
   prefix first, root `/` LAST** (Discord globbing: a `/` mapping
   listed first shadows `/sdk` and `/api`):
   | Prefix | Target |
   |---|---|
   | `/sdk` | `cdn.jsdelivr.net/npm/@discord/embedded-app-sdk@1.6.1/+esm` |
   | `/api` | `your-stable-domain.example/api` |
   | `/` | `your-stable-domain.example` |
   Target is hostname (+path) only — no `https://`, no port.
   **Root target is the bare domain, never `domain/app`:** the
   proxy joins request paths onto the target, so `domain/app`
   turns the initial load into `domain/app/` and every fetch
   into `domain/app/api/...` (the 2026-12-31 Activity 404).
   Discord loads the Activity at `/?frame_id=...`; Flask serves
   the app there directly. `/app`, `/app/`, `/activity/` also
   work on the web, and proxy-joined `/app/api/...` paths are
   rewritten server-side as a safety net.
5. **OAuth2 → General**: add redirect URIs
   `https://your-stable-domain.example/` (Activity) **and**
   `https://your-stable-domain.example/auth/discord/callback`
   (website login; while on a quick tunnel, add the current
   trycloudflare callback too and expect to re-add it whenever
   the hostname rotates — `.link` codes cover the gap).
   Copy **Client ID** and **Client Secret** from OAuth2
   (secret = password-grade, see env below).
6. **Installation**: enable **Guild Install** (and User Install if
   wanted). Install link scopes: `bot` + `applications.commands`
   for the bot itself; the Activity itself only requests the
   `identify` OAuth scope at runtime. No extra privileged intents
   are needed for the Activity.
7. Test: Discord → User Settings → Advanced → **Developer Mode**
   on. Join a voice channel in a test server → rocket (Activities)
   button → Developer Activity Shelf → NationBot. It should load
   the map, ask to authorize `identify`, then show
   `Discord: <your name>` in the top bar and select your nation.
8. Publish when happy: Activities settings → make it public /
   submit for review if Discord asks. Until then only the app
   owner/team sees it on the shelf.

## Host env (set on the bot host, never commit)

```
DISCORD_CLIENT_ID=<application/client id — public>
DISCORD_CLIENT_SECRET=<oauth2 client secret — SECRET>
```

The client id is rendered into the page; the secret is used only
server-side (`POST /api/activity/token` and the website OAuth
callback; env-gated, `Cache-Control: no-store`). Without these
env vars the page still works in web mode, the token endpoint
returns 503, **Login with Discord** hides, and `.link` codes
still log players in.

## Stable HTTPS domain (required)

Discord iframes the mapping target over HTTPS and the target must
not change. The random `*.trycloudflare.com` quick-tunnel URL
changes on restart and will break the Activity — use one of:

- **Named Cloudflare tunnel** (already supported): set
  `CLOUDFLARE_TUNNEL_TOKEN` + `DASHBOARD_URL=https://map.your-domain`
  and point the tunnel's public hostname at the dashboard port.
- **VPS / Render / any HTTPS host** running the same Flask
  dashboard, with the domain above as its public hostname.

Then use that hostname in the URL mappings (step 4) and set
`DASHBOARD_URL=https://your-stable-domain.example` so bot links
agree. Fresh hostnames can take ~10 minutes to resolve — do not
restart repeatedly while waiting.

## Local dev

Run the dashboard, tunnel it (`cloudflared tunnel --url
http://127.0.0.1:5000`), temporarily set the `/` mapping to the
tunnel hostname, launch from the Developer Activity Shelf, then
restore the production mapping. Never leave a mapping pointing at
a hostname you do not control.

## Security notes

- Dashboard POSTs are only auth (`/api/activity/token`,
  `/auth/code`, `/auth/logout`), the authenticated attack
  endpoints and `POST /api/app/command`, all CSRF-token +
  same-origin checked (discordsays.com Activity origin allowed).
  Sessions are signed httpOnly cookies (SameSite=Lax on the web,
  SameSite=None; Partitioned inside the Activity iframe); no
  Discord access token is stored.
- The access token returned is the authorizing user's own
  `identify` token, handed back to their client for
  `sdk.commands.authenticate` — standard Activity flow.
- Attacking + the command centre are wired. Inside the
  Activity, the SDK token exchange also establishes the web
  session, so both work in the iframe after authorize.
