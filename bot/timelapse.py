"""Map timelapse: ownership snapshots + animated GIF.

Snapshots live in collection ``map_snapshots``, one doc per
timestamp (doc id = zero-padded epoch seconds, so ids sort
chronologically):

    {"ts": iso, "epoch": int,
     "owners": {province: owner_id, ...},          # compact
     "civs": {owner_id: {"name": str, "color": "#rrggbb"|None,
                          "capital": province|None}}}

Only the newest ``MAX_SNAPSHOTS`` are kept (pruned on write).
``take_snapshot_if_due`` is the lazy hourly tick: the parent wires
it into whatever periodic loop / command path it likes; the
``.timelapse`` command also calls it, so history accrues even if
no tick is wired yet.

``render_timelapse`` replays snapshots through the existing
``bot.map_render.render_map_png`` (ownership dict reconstructed
from snapshot metadata — no live civ docs needed, so dead nations
still appear in old frames), stamps each frame with its date, and
returns GIF bytes. First/last frames hold longer; there are no
black bookend frames.
"""
import logging
from datetime import datetime, timezone
from io import BytesIO

logger = logging.getLogger(__name__)

COLLECTION = "map_snapshots"
MAX_SNAPSHOTS = 60
SNAPSHOT_INTERVAL_SECONDS = 3600  # hourly-ish
MAX_FRAMES = 24
GIF_WIDTH, GIF_HEIGHT = 960, 600
FRAME_MS = 450
HOLD_MS = 1200


def _now(now=None):
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


def _parse(value):
    try:
        dt = datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def build_snapshot(db, now=None):
    """Current ownership as a snapshot dict (not stored).

    Province ownership comes from the territories collection
    (``owner_id`` per province — same source as .map); if that is
    empty (fresh/test DB) it falls back to each civ's
    ``owned_territories``. Civ name/colour/capital are snapshotted
    too so old frames render after a nation renames or dies."""
    now = _now(now)
    civs = []
    try:
        civs = db.get_all_civilizations() or []
    except Exception:
        logger.exception("timelapse: civ read failed")
    civ_by_id = {str(c.get("user_id")): c for c in civs
                 if isinstance(c, dict) and c.get("user_id")}
    owners = {}
    try:
        territories = db.get_all_territories() or {}
    except Exception:
        territories = {}
    for province, data in territories.items():
        owner = (data or {}).get("owner_id") \
            if isinstance(data, dict) else None
        if owner:
            owners[str(province)] = str(owner)
    if not owners:
        for uid, civ in civ_by_id.items():
            for province in civ.get("owned_territories") or []:
                owners[str(province)] = uid
    meta = {}
    for owner in set(owners.values()):
        civ = civ_by_id.get(owner) or {}
        meta[owner] = {
            "name": civ.get("name") or owner[:6],
            "color": civ.get("map_color") or civ.get("color"),
            "capital": civ.get("capital_province"),
        }
    return {"ts": now.isoformat(), "epoch": int(now.timestamp()),
            "owners": owners, "civs": meta}


def _doc_id(epoch):
    return f"{int(epoch):010d}"


def list_snapshots(db, limit=None):
    """Stored snapshots, oldest first ({}-safe, junk docs dropped)."""
    try:
        docs = db.client.collection(COLLECTION).stream()
        snaps = []
        for doc in docs:
            data = doc.to_dict() or {}
            if not isinstance(data.get("owners"), dict):
                continue
            epoch = data.get("epoch")
            if epoch is None:
                parsed = _parse(data.get("ts"))
                epoch = int(parsed.timestamp()) if parsed else 0
            data["epoch"] = int(epoch)
            data["_id"] = doc.id
            snaps.append(data)
    except Exception:
        logger.exception("timelapse: snapshot list failed")
        return []
    snaps.sort(key=lambda s: (s["epoch"], str(s.get("_id"))))
    if limit:
        snaps = snaps[-int(limit):]
    return snaps


def snapshot(db, now=None, max_snapshots=MAX_SNAPSHOTS):
    """Take + store a snapshot now, prune to the newest
    ``max_snapshots``. Returns the stored snapshot dict."""
    snap = build_snapshot(db, now=now)
    doc_id = _doc_id(snap["epoch"])
    db.client.collection(COLLECTION).document(doc_id).set(
        {k: v for k, v in snap.items() if not k.startswith("_")})
    snap["_id"] = doc_id
    # Prune oldest beyond the cap (never the one just written).
    stored = list_snapshots(db)
    excess = stored[:-max_snapshots] if len(stored) > max_snapshots \
        else []
    for old in excess:
        if old.get("_id") == doc_id:
            continue
        try:
            db.client.collection(COLLECTION).document(
                old["_id"]).delete()
        except Exception:
            logger.exception("timelapse: prune failed for %s",
                             old.get("_id"))
    return snap


def take_snapshot_if_due(db, now=None,
                         interval=SNAPSHOT_INTERVAL_SECONDS):
    """Snapshot if the newest stored one is at least ``interval``
    seconds old (or none exists). Returns the new snapshot, or
    None when not due. This is the tick entry point."""
    now = _now(now)
    stored = list_snapshots(db, limit=1)
    if stored and now.timestamp() - stored[-1]["epoch"] < interval:
        return None
    return snapshot(db, now=now)


def ensure_snapshots(db, now=None):
    """(snapshots, seeded): snapshots oldest-first; when fewer
    than 2 exist, seed one from current ownership so the GIF has
    a starting frame and history starts accruing. ``seeded`` is
    True when this call wrote the seed (caller explains to the
    user that the timelapse is just getting started)."""
    snaps = list_snapshots(db)
    if len(snaps) >= 2:
        return snaps, False
    # Seed only if the existing frame (if any) isn't already
    # essentially "now" — a second identical frame adds nothing
    # but the render still holds it (see render_timelapse).
    seeded = take_snapshot_if_due(db, now=now, interval=0)
    if seeded is not None:
        snaps = list_snapshots(db)
        return snaps, True
    return snaps, False


def ownership_from_snapshot(snap):
    """Snapshot -> render_map_png ownership dict."""
    ownership = {}
    meta = (snap or {}).get("civs") or {}
    for province, owner in ((snap or {}).get("owners") or {}).items():
        owner = str(owner)
        info = meta.get(owner) or {}
        entry = ownership.setdefault(owner, {
            "name": info.get("name") or owner[:6],
            "provinces": [],
            "color": info.get("color"),
            "capital_province": info.get("capital"),
            "rebel_provinces": [],
            "at_war_with": [],
        })
        entry["provinces"].append(str(province))
    return ownership


def _select_frames(snaps, frames):
    """Evenly sample <=frames snapshots, always incl. first+last."""
    frames = max(2, min(int(frames or MAX_FRAMES), MAX_FRAMES))
    if len(snaps) <= frames:
        return list(snaps)
    idx = sorted({round(i * (len(snaps) - 1) / (frames - 1))
                  for i in range(frames)})
    return [snaps[i] for i in idx]


def _frame_label(snap, index, total):
    parsed = _parse(snap.get("ts"))
    when = parsed.strftime("%Y-%m-%d %H:%M UTC") if parsed \
        else str(snap.get("ts") or "?")
    return f"{when}   ·   frame {index}/{total}"


def _stamp(image, text):
    """Date in the map's title bar, right-aligned (brass on the
    existing dark chrome — a bottom banner would cover the
    renderer's legend)."""
    from PIL import ImageDraw, ImageFont
    draw = ImageDraw.Draw(image, "RGBA")
    try:
        font = ImageFont.load_default(size=24)
    except TypeError:
        font = ImageFont.load_default()
    # Title bar is TITLE_H=58 of 1000px tall, scaled to GIF height.
    bar_h = max(30, int(58 * image.height / 1000))
    draw.text((image.width - 16, bar_h / 2), text,
              fill=(216, 183, 106), font=font, anchor="rm")
    return image


def render_timelapse(db, frames=MAX_FRAMES, now=None,
                     snapshots=None):
    """GIF bytes replaying stored snapshots (oldest -> newest).

    With <2 snapshots a current frame is seeded first; if that
    still leaves one unique frame it is held (duplicated) so the
    GIF always has >1 frame and never a black bookend. Callers
    that want to explain the seeding should call
    ensure_snapshots() first and pass snapshots=."""
    from PIL import Image
    from bot.map_render import render_map_png

    if snapshots is None:
        snapshots, _seeded = ensure_snapshots(db, now=now)
    snaps = _select_frames(list(snapshots or []), frames)
    if not snaps:  # DB unreadable: render current ownership once
        snaps = [build_snapshot(db, now=now)]
    images = []
    total = len(snaps) if len(snaps) > 1 else 2
    for i, snap in enumerate(snaps):
        png = render_map_png(ownership_from_snapshot(snap))
        image = Image.open(BytesIO(png)).convert("RGB")
        image = image.resize((GIF_WIDTH, GIF_HEIGHT), Image.LANCZOS)
        images.append(_stamp(image, _frame_label(snap, i + 1, total)))
        if len(snaps) == 1:
            # Held frame, re-stamped frame 2/2 so GIF optimisers
            # don't merge the identical pair into one frame.
            held = Image.open(BytesIO(png)).convert("RGB")
            held = held.resize((GIF_WIDTH, GIF_HEIGHT),
                               Image.LANCZOS)
            images.append(_stamp(held, _frame_label(snap, 2, 2)))
    durations = [FRAME_MS] * len(images)
    durations[0] = durations[-1] = HOLD_MS
    buf = BytesIO()
    images[0].save(buf, format="GIF", save_all=True,
                   append_images=images[1:], duration=durations,
                   loop=0, optimize=True)
    return buf.getvalue()
