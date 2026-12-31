"""Terms of Service + Privacy Policy content (single source).

Served at /tos and /pp on the dashboard (stable Workers URL),
linked by .tos / .pp. Keep accurate to what the bot actually
does: Discord IDs + game state in Turso, login cookies, no
selling data, virtual gold only.
"""

TOS_SECTIONS = [
    ("1. The game", [
        "NationBot is a free, fan-made civilization game played "
        "through Discord commands, the website, and the Discord "
        "Activity. By using it you agree to these terms and to "
        "Discord's own Terms of Service and Community Guidelines.",
        "You must meet Discord's minimum age for your country "
        "(13+, higher where local law requires). If you are under "
        "that age, do not use NationBot.",
    ]),
    ("2. Virtual gold is not money", [
        "Gold, cards, companies, provinces and every other item "
        "in NationBot are fictional game state. They have no "
        "real-world value, cannot be bought from us, cashed out, "
        "or transferred outside the game, and may be changed, "
        "reset (for example at a season reset) or removed as the "
        "game is balanced. Gambling-style commands use only this "
        "virtual gold.",
    ]),
    ("3. Fair play", [
        "No cheating: no exploiting bugs for gain, automating "
        "play with self-bots or scripts, using multiple accounts "
        "to farm or dodge consequences, or attacking the bot, "
        "website or other players' accounts. Found a bug? Report "
        "it instead of abusing it.",
        "Nation names, flags and messages must follow Discord's "
        "rules: no harassment, hate, extremist symbols, sexual "
        "content involving minors, or impersonation. Historic "
        "nation names are game flavour, not endorsements.",
    ]),
    ("4. Enforcement", [
        "We may warn, reset, suspend or permanently ban a nation "
        "or account, and remove content, for breaking these "
        "terms — with or without notice where abuse is ongoing. "
        "Server admins control the bot in their own servers and "
        "may remove it at any time.",
    ]),
    ("5. Availability", [
        "NationBot is provided 'as is', for free, with no "
        "guarantee of uptime, saved progress, or that any feature "
        "stays. Hosting or database failures can cause downtime "
        "or rollbacks. To the extent the law allows, we are not "
        "liable for losses from using or being unable to use the "
        "game.",
    ]),
    ("6. Changes & contact", [
        "These terms may change; the date at the top shows the "
        "latest version and big changes are announced with "
        ".updates. Continuing to play after a change means you "
        "accept it. Questions: ask in a server where the bot "
        "runs, or contact the bot owner through Discord.",
    ]),
]

PP_SECTIONS = [
    ("What we store", [
        "To run your nation we store your Discord user ID, "
        "username/display name, the servers (guild IDs) where "
        "you play, and your game state: nation name, provinces, "
        "gold, army, wars, diplomacy, economy, settings such as "
        "notification preferences, and logs of in-game events "
        "and commands. Website/Activity login stores a session "
        "so the site knows which nation is yours.",
        "We do not ask for or store your Discord password, "
        "email, real name, payment details, or private messages "
        "outside bot commands. Login with Discord uses Discord's "
        "OAuth — we receive your Discord ID and username only.",
    ]),
    ("Cookies", [
        "The website sets essential cookies only: a login "
        "session cookie, a CSRF security cookie, a short-lived "
        "OAuth state cookie, and a language preference cookie. "
        "No advertising or cross-site tracking cookies.",
    ]),
    ("Where it lives & who sees it", [
        "Game data is stored in a Turso database. The bot and "
        "website run on X Systems hosting, fronted by Cloudflare "
        "(Workers/tunnel), which processes requests to deliver "
        "the site. These providers process data only to run the "
        "service.",
        "We never sell your data. Public game information — "
        "nation names, rankings, wars, the world map — is "
        "visible to other players and on the public website by "
        "design. Don't put private information in your nation "
        "name, flag or public messages.",
    ]),
    ("How long & deletion", [
        "Data is kept while you play. To delete your nation and "
        "its game data, use the in-game reset/delete options "
        "where available, or ask the bot owner through Discord "
        "support in a server where the bot runs and we will "
        "delete your stored game data. Some records (for "
        "example ban records or aggregated, anonymised stats) "
        "may be kept to prevent abuse. Removing the bot from a "
        "server stops new data from that server; ask us to "
        "delete stored server settings.",
    ]),
    ("Your choices", [
        ".notifications controls announcement pings. You can "
        "stop using the bot at any time, log out of the website "
        "to clear your session, and revoke NationBot's access "
        "in Discord's Authorized Apps settings.",
    ]),
    ("Children & changes", [
        "NationBot is for users who meet Discord's minimum age "
        "in their country. This policy may change; the date at "
        "the top shows the latest version and big changes are "
        "announced with .updates. Questions: contact the bot "
        "owner through Discord.",
    ]),
]
