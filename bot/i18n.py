"""i18n for key strings: English / Arabic / Urdu / Spanish.

Scope (loop round 3): dashboard nav + headline strings and the
`.language` / `.season info` bot replies. Full command translation
is deliberately out of scope — `t()` falls back to English, then to
the key itself, so untranslated surfaces degrade gracefully.

A player's choice lives on their civ doc as `language` (preserved
across seasonal soft resets); the dashboard uses `?lang=` + an
`nb_lang` cookie. Arabic and Urdu are RTL.
"""

LANGUAGES = {
    "en": {"name": "English", "native": "English", "rtl": False},
    "ar": {"name": "Arabic", "native": "العربية", "rtl": True},
    "ur": {"name": "Urdu", "native": "اردو", "rtl": True},
    "es": {"name": "Spanish", "native": "Español", "rtl": False},
}
DEFAULT_LANGUAGE = "en"

STRINGS = {
    "en": {
        "dashboard": "Dashboard", "world_map": "World Map",
        "marketplace": "Marketplace", "auctions": "Auctions",
        "wars": "Wars", "logs": "Logs", "updates": "Updates",
        "agents": "Agents", "roadmap": "Roadmap",
        "language": "Language", "choose_language": "Choose your language",
        "language_set": "Language set to {name}. Key dashboard and "
                        "season strings will use it.",
        "global_statistics": "Global Statistics",
        "top_civilizations": "Top Civilizations by Power",
        "recent_events": "Recent Events",
        "ideology_distribution": "Ideology Distribution",
        "active_alliances": "Active Alliances", "servers": "Servers",
        "season": "Season", "season_info": "Season info",
        "season_standings": "Standings", "season_archive": "Archive",
        "season_ends": "Ends", "season_length": "Length",
        "days": "days", "not_started": "No season running yet",
        "soft_reset_note": "Season end = soft reset: stats/territory "
                           "reset, bank account, cards and credit "
                           "score are kept.",
    },
    "ar": {
        "dashboard": "لوحة التحكم", "world_map": "خريطة العالم",
        "marketplace": "السوق", "auctions": "المزادات",
        "wars": "الحروب", "logs": "السجلات", "updates": "التحديثات",
        "agents": "الوكلاء", "roadmap": "خارطة الطريق",
        "language": "اللغة", "choose_language": "اختر لغتك",
        "language_set": "تم تعيين اللغة إلى {name}. ستستخدمها نصوص "
                        "لوحة التحكم والموسم الرئيسية.",
        "global_statistics": "الإحصائيات العالمية",
        "top_civilizations": "أقوى الحضارات",
        "recent_events": "الأحداث الأخيرة",
        "ideology_distribution": "توزيع الأيديولوجيات",
        "active_alliances": "التحالفات النشطة", "servers": "الخوادم",
        "season": "الموسم", "season_info": "معلومات الموسم",
        "season_standings": "الترتيب", "season_archive": "الأرشيف",
        "season_ends": "ينتهي", "season_length": "المدة",
        "days": "يوم", "not_started": "لا يوجد موسم جارٍ بعد",
        "soft_reset_note": "نهاية الموسم = إعادة تعيين خفيفة: تُصفَّر "
                           "الإحصائيات والأراضي، ويبقى الحساب "
                           "البنكي والبطاقات ونقاط الائتمان.",
    },
    "ur": {
        "dashboard": "ڈیش بورڈ", "world_map": "عالمی نقشہ",
        "marketplace": "بازار", "auctions": "نیلامی",
        "wars": "جنگیں", "logs": "ریکارڈ", "updates": "اپڈیٹس",
        "agents": "ایجنٹس", "roadmap": "روڈ میپ",
        "language": "زبان", "choose_language": "اپنی زبان منتخب کریں",
        "language_set": "زبان {name} مقرر کر دی گئی۔ ڈیش بورڈ اور "
                        "سیزن کے اہم الفاظ اسی میں ہوں گے۔",
        "global_statistics": "عالمی اعداد و شمار",
        "top_civilizations": "طاقت کے لحاظ سے سرفہرست تہذیبیں",
        "recent_events": "حالیہ واقعات",
        "ideology_distribution": "نظریات کی تقسیم",
        "active_alliances": "فعال اتحاد", "servers": "سرورز",
        "season": "سیزن", "season_info": "سیزن کی معلومات",
        "season_standings": "درجہ بندی", "season_archive": "آرکائیو",
        "season_ends": "اختتام", "season_length": "مدت",
        "days": "دن", "not_started": "ابھی کوئی سیزن جاری نہیں",
        "soft_reset_note": "سیزن کا اختتام = نرم ری سیٹ: اعداد و شمار "
                           "اور علاقہ ری سیٹ، بینک اکاؤنٹ، کارڈ اور "
                           "کریڈٹ اسکور محفوظ رہتے ہیں۔",
    },
    "es": {
        "dashboard": "Panel", "world_map": "Mapa mundial",
        "marketplace": "Mercado", "auctions": "Subastas",
        "wars": "Guerras", "logs": "Registros",
        "updates": "Novedades", "agents": "Agentes",
        "roadmap": "Hoja de ruta",
        "language": "Idioma", "choose_language": "Elige tu idioma",
        "language_set": "Idioma cambiado a {name}. Los textos clave "
                        "del panel y la temporada lo usarán.",
        "global_statistics": "Estadísticas globales",
        "top_civilizations": "Civilizaciones más poderosas",
        "recent_events": "Eventos recientes",
        "ideology_distribution": "Distribución de ideologías",
        "active_alliances": "Alianzas activas",
        "servers": "Servidores",
        "season": "Temporada", "season_info": "Info de temporada",
        "season_standings": "Clasificación",
        "season_archive": "Archivo",
        "season_ends": "Termina", "season_length": "Duración",
        "days": "días", "not_started": "Aún no hay temporada activa",
        "soft_reset_note": "Fin de temporada = reinicio suave: se "
                           "reinician stats/territorio; se conservan "
                           "cuenta bancaria, tarjetas y crédito.",
    },
}


def normalize_language(code):
    """'ar-EG'/'UR'/'spanish' -> supported code, else None."""
    if not code:
        return None
    raw = str(code).strip().lower().replace("_", "-")
    if raw in LANGUAGES:
        return raw
    head = raw.split("-")[0]
    if head in LANGUAGES:
        return head
    for code_, meta in LANGUAGES.items():
        if raw in (meta["name"].lower(), meta["native"].lower()):
            return code_
    return None


def is_rtl(code):
    return bool(LANGUAGES.get(normalize_language(code) or
                              DEFAULT_LANGUAGE, {}).get("rtl"))


def t(code, key, **fmt):
    """Translate `key`; English fallback, then the key itself."""
    lang = normalize_language(code) or DEFAULT_LANGUAGE
    text = STRINGS.get(lang, {}).get(key) \
        or STRINGS[DEFAULT_LANGUAGE].get(key) or key
    if fmt:
        try:
            return text.format(**fmt)
        except (KeyError, IndexError):
            return text
    return text


def language_of(civ):
    return normalize_language((civ or {}).get("language")) \
        or DEFAULT_LANGUAGE


def set_language(db, user_id, code):
    """Persist a player's language on their civ doc.

    Returns {"status": "ok", "language": code} or a reason dict
    ("bad_language" / "no_civilization")."""
    lang = normalize_language(code)
    if lang is None:
        return {"status": "error", "reason": "bad_language",
                "supported": sorted(LANGUAGES)}
    civ = db.get_civilization(str(user_id))
    if not civ:
        return {"status": "error", "reason": "no_civilization"}
    db.update_civilization(str(user_id), {"language": lang})
    return {"status": "ok", "language": lang}
