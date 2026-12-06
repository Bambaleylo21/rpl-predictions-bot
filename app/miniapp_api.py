from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import math
import os
import asyncio
import random
from datetime import datetime, timezone, timedelta
from typing import Any
from urllib.parse import parse_qs, urlencode

from aiohttp import web
from aiogram import Bot, types
from sqlalchemy import case, false, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from app.audience import is_blocked_send_error, mark_user_blocked
from app.config import load_admin_ids, load_config
from app.db import SessionLocal, init_db
from app.duel_notify import (
    send_duel_accepted_push,
    send_duel_cancelled_push,
    send_duel_declined_push,
    send_duel_expired_pushes,
    send_duel_finished_pushes,
    send_new_duel_challenge_push,
)
from app.display import display_round_name, display_team_name
from app.duels import (
    GLOBAL_ELO_TOURNAMENT_CODE,
    cancel_duel,
    create_duel,
    ensure_duel_elo,
    expire_stale_duels,
    finalize_duels_for_match,
    get_duel_elo_rating_map,
    get_duel_hub,
    respond_duel,
)
from app.league_table import build_active_stage_league_table
from app.models import Duel, DuelElo, GoalAlertSubscription, HistoricalResult, League, LeagueParticipant, LongtermPrediction, Match, Point, Prediction, Setting, Stage, Tournament, User, UserTournament
from app.notify_prefs import get_user_notification_prefs, set_user_notification_pref, should_send_notification
from app.scoring import calculate_points, get_stage_points_multiplier

logger = logging.getLogger(__name__)
MSK_TZ = timezone(timedelta(hours=3))
DEFAULT_TOURNAMENT_CODE = "RPL"
WC_TOURNAMENT_CODE = "WC2026"

# Временно отключено (по просьбе пользователя, ачивки ещё не готовы для
# текущего сезона РПЛ, а сама механика была тургамент-агностичной и
# ошибочно отправляла пуши и по РПЛ). Ничего не удаляется — вся логика и
# данные остаются на месте, флаг просто гасит показ и рассылку. Чтобы
# вернуть ачивки обратно, достаточно поставить True.
ACHIEVEMENTS_ENABLED = False
TOURNAMENT_SELECTED_KEY_PREFIX = "TOURNAMENT_SELECTED_U"
LONGTERM_TYPES = ("winner", "scorer")
LONGTERM_ACTUAL_WINNER_KEY_PREFIX = "LONGTERM_ACTUAL_WINNER_T"
LONGTERM_ACTUAL_SCORER_KEY_PREFIX = "LONGTERM_ACTUAL_SCORER_T"
ADMIN_IDS = load_admin_ids()
_NOTIFY_BOT: Bot | None = None
MINIAPP_WEB_URL = os.getenv("MINIAPP_WEB_URL", "https://rpl-predictions-bot-mini-app.onrender.com").strip()
ACHIEVEMENT_PUSH_TEXTS = (
    "🏆 Новое достижение открыто!\nЗагляни в профиль и проверь, что именно ты получил.",
    "🎉 У тебя новая награда\nОткрой Mini App и посмотри в разделе Профиль.",
    "✅ Получено новое достижение\nПодробности уже ждут тебя в профиле.",
    "🔥 Есть обновление по наградам\nЗайди в профиль и открой новую ачивку.",
    "🏅 Твоя коллекция достижений обновилась\nПроверь профиль в Mini App.",
    "🚀 Новая ачивка уже у тебя\nУзнай подробности в профиле.",
    "📌 Появилась новая награда\nОткрой профиль в Mini App, чтобы посмотреть.",
)
WC_TOP_SCORER_OPTIONS = [
    "Килиан Мбаппе",
    "Эрлинг Холанд",
    "Харри Кейн",
    "Джуд Беллингем",
    "Лионель Месси",
    "Лаутаро Мартинес",
    "Винисиус Жуниор",
    "Родриго",
    "Рафинья",
    "Эндрик",
    "Ламин Ямаль",
    "Альваро Мората",
    "Оярсабаль",
    "Роберт Левандовски",
    "Криштиану Роналду",
    "Бруну Фернандеш",
    "Рафаэл Леау",
    "Виктор Дьёкереш",
    "Антуан Гризманн",
    "Килиан Тюрам",
    "Рандаль Коло Муани",
    "Коуди Гакпо",
    "Мемфис Депай",
    "Расмус Хёйлунн",
    "Александер Исак",
    "Джонатан Дэвид",
    "Сон Хын Мин",
    "Такефуса Кубо",
    "Джулиан Альварес",
    "Флориан Вирц",
]

# Плей-офф ЧМ 2026 (МСК), заранее известные слоты без пар.
WC2026_PLAYOFF_SLOTS: list[tuple[int, str]] = [
    (4, "28.06.2026 22:00"),
    (4, "29.06.2026 20:00"),
    (4, "29.06.2026 23:30"),
    (4, "30.06.2026 04:00"),
    (4, "30.06.2026 20:00"),
    (4, "01.07.2026 00:00"),
    (4, "01.07.2026 04:00"),
    (4, "01.07.2026 19:00"),
    (4, "01.07.2026 23:00"),
    (4, "02.07.2026 03:00"),
    (4, "02.07.2026 22:00"),
    (4, "03.07.2026 02:00"),
    (4, "03.07.2026 06:00"),
    (4, "03.07.2026 21:00"),
    (4, "04.07.2026 01:00"),
    (4, "04.07.2026 04:30"),
    (5, "04.07.2026 20:00"),
    (5, "05.07.2026 00:00"),
    (5, "05.07.2026 23:00"),
    (5, "06.07.2026 03:00"),
    (5, "06.07.2026 22:00"),
    (5, "07.07.2026 03:00"),
    (5, "07.07.2026 19:00"),
    (5, "07.07.2026 23:00"),
    (6, "09.07.2026 23:00"),
    (6, "10.07.2026 22:00"),
    (6, "12.07.2026 00:00"),
    (6, "12.07.2026 04:00"),
    (7, "14.07.2026 22:00"),
    (7, "15.07.2026 22:00"),
    (8, "19.07.2026 00:00"),
    (9, "19.07.2026 22:00"),
]

LEGACY_TROPHIES = [
    {
        "season": "2026",
        "title": "Турнир, посвященный годовщине переноса годовщины",
        "format": "РПЛ 2 часть · Высшая лига",
        "place": 1,
        "username": "nyaka19",
    },
    {
        "season": "2026",
        "title": "Турнир, посвященный годовщине переноса годовщины",
        "format": "РПЛ 2 часть · Низшая лига",
        "place": 1,
        "username": "marykozhanova",
    },
    {"season": "2026", "title": "Турнир без Пафоса", "format": "ЛЧ плей-офф", "place": 1, "username": "tsykun"},
    {"season": "2026", "title": "Турнир без Пафоса", "format": "ЛЧ плей-офф", "place": 2, "username": "kirya_32"},
    {"season": "2026", "title": "Турнир без Пафоса", "format": "ЛЧ плей-офф", "place": 3, "username": "SegaDm"},
    {"season": "2025/26", "title": "Лига Кайратовна", "format": "Группа ЛЧ", "place": 1, "username": "ImRus32"},
    {"season": "2025/26", "title": "Лига Кайратовна", "format": "Группа ЛЧ", "place": 2, "username": "kuznetsoff32"},
    {"season": "2025/26", "title": "Лига Кайратовна", "format": "Группа ЛЧ", "place": 3, "username": "artgorlin"},
    {"season": "2025", "title": "РПЛ - говно!", "format": "РПЛ (1-18 тур) · Высшая лига", "place": 1, "username": "ImRus32"},
    {"season": "2025", "title": "РПЛ - говно!", "format": "РПЛ (1-18 тур) · Низшая лига", "place": 1, "username": "kuznetsoff32"},
    {"season": "2025", "title": 'ТП "Ради денег"', "format": "Клубный ЧМ", "place": 1, "username": "kuznetsoff32"},
    {"season": "2025", "title": "Выносити Сити", "format": "ЛЧ плейофф", "place": 1, "username": "artgorlin"},
    {"season": "2025", "title": "Достоевский кап", "format": "РПЛ (19-30 тур) · Высшая лига", "place": 1, "username": "perepelkinSlava"},
    {"season": "2025", "title": "Достоевский кап", "format": "РПЛ (19-30 тур) · Низшая лига", "place": 1, "username": "ImRus32"},
    {"season": "2024", "title": "Под пивко", "format": "РПЛ (1-18 тур) · Высшая лига", "place": 1, "username": "perepelkinSlava"},
    {"season": "2024", "title": "Под пивко", "format": "РПЛ (1-18 тур) · Низшая лига", "place": 1, "username": "Efanchik"},
    {"season": "2024", "title": "Чемпионат Гейропы", "format": "ЧЕ 2022", "place": 1, "username": "nyaka19"},
    {"season": "2024", "title": "Последний турнир", "format": "РПЛ (19-30 тур)", "place": 1, "username": "ImRus32"},
    {"season": "2023/24", "title": "Лига Шампионьонов", "format": "ЛЧ", "place": 1, "username": "ImRus32"},
    {"season": "2023", "title": "Турнир имени Саши Доронина", "format": "РПЛ (19-30 тур)", "place": 1, "username": "THEALEX32"},
    {"season": "2023", "title": "Всё будет хорошо", "format": "РПЛ (1-18 тур)", "place": 1, "username": "marykozhanova"},
    {"season": "2022", "title": "КОТар прогноз", "format": "ЧМ 2022", "place": 1, "username": "THEALEX32"},
    {"season": "2022", "title": "eFan ID cup", "format": "РПЛ (18-30 тур)", "place": 1, "username": "THEALEX32"},
    {"season": "2022", "title": "Кожановый мяч", "format": "РПЛ (1-17 тур)", "place": 1, "username": "marykozhanova"},
    {"season": "2021", "title": "Чемпионат трёх матчей сборной России", "format": "ЧЕ 2021", "place": 1, "username": "THEALEX32"},
    {"season": "2021", "title": "Турнир Открытая Книга", "format": "РПЛ", "place": 1, "username": "artgorlin"},
    {"season": "2019", "title": "кубак памити арфаграфии Ивгения Реудского", "format": "РПЛ 1 часть", "place": 1, "username": "Efanchik"},
    {"season": "2018", "title": "No Criminality Cup", "format": "РПЛ 2 часть", "place": 1, "username": "perepelkinSlava"},
    {"season": "2017", "title": "Кубок Небесной Шлюхи", "format": "РПЛ 1 часть", "place": 1, "username": "THEALEX32"},
    {"season": "2017", "title": "Petooshock Trophy", "format": "РПЛ 2 часть", "place": 1, "username": "tsykun"},
    {"season": "2016", "title": "Усы Черчесова", "format": "РПЛ 1 часть", "place": 1, "username": "THEALEX32"},
    {"season": "2014", "title": "Ярошик Cup", "format": "РПЛ 2 часть", "place": 1, "username": "THEALEX32"},
    {"season": "2012", "title": "Чаша Бышовца", "format": "РПЛ 11-20 тур", "place": 1, "username": "Maks_032"},
    {"season": "2012", "title": "Кубок Бубнова", "format": "РПЛ 1-10 тур", "place": 1, "username": "Maks_032"},
]


def _parse_init_data(init_data: str) -> dict[str, Any]:
    """
    Lightweight parser for Telegram WebApp initData.
    NOTE: signature validation will be added in the next step.
    """
    if not init_data:
        return {}
    parsed = parse_qs(init_data, keep_blank_values=True)
    out: dict[str, Any] = {}
    for key, values in parsed.items():
        out[key] = values[-1] if values else ""
    if "user" in out and isinstance(out["user"], str):
        try:
            out["user"] = json.loads(out["user"])
        except Exception:
            pass
    return out


def _get_notify_bot() -> Bot:
    global _NOTIFY_BOT
    if _NOTIFY_BOT is None:
        _NOTIFY_BOT = Bot(token=load_config())
    return _NOTIFY_BOT


def _selected_tournament_key(tg_user_id: int) -> str:
    return f"{TOURNAMENT_SELECTED_KEY_PREFIX}{int(tg_user_id)}"


def _normalize_username(value: str | None) -> str:
    s = (value or "").strip().lower()
    while s.startswith("@"):
        s = s[1:]
    return s


def _normalize_pick_text(value: str | None) -> str:
    return " ".join((value or "").strip().casefold().split())


def _longterm_actual_winner_key(tournament_id: int) -> str:
    return f"{LONGTERM_ACTUAL_WINNER_KEY_PREFIX}{int(tournament_id)}"


def _longterm_actual_scorer_key(tournament_id: int) -> str:
    return f"{LONGTERM_ACTUAL_SCORER_KEY_PREFIX}{int(tournament_id)}"


def _parse_scorer_actual(raw: str | None) -> list[str]:
    """Фактический(е) бомбардир(ы) хранится в Settings как JSON-список строк —
    так можно засчитать сразу нескольких игроков, если по итогам турнира
    несколько человек забили поровну голов и формально разделили приз "Лучший
    бомбардир". До этой правки тут хранилась одна строка (одна фамилия) —
    поддерживаем и такой старый формат для обратной совместимости."""
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return [str(x).strip() for x in parsed if str(x).strip()]
    except (TypeError, ValueError):
        pass
    return [raw.strip()] if raw.strip() else []


def _legacy_trophies_for_username(username: str | None) -> list[dict[str, Any]]:
    uname = _normalize_username(username)
    if not uname:
        return []
    rows: list[dict[str, Any]] = []
    for item in LEGACY_TROPHIES:
        if _normalize_username(str(item.get("username") or "")) != uname:
            continue
        rows.append(
            {
                "season": str(item.get("season") or ""),
                "title": str(item.get("title") or ""),
                "format": str(item.get("format") or ""),
                "place": int(item.get("place") or 0),
            }
        )
    return rows


async def _get_setting(session, key: str) -> str | None:
    q = await session.execute(select(Setting).where(Setting.key == key))
    row = q.scalar_one_or_none()
    return row.value if row is not None else None


async def _set_setting(session, key: str, value: str) -> None:
    bind = session.get_bind()
    dialect_name = bind.dialect.name if bind is not None else ""

    if dialect_name == "postgresql":
        stmt = (
            pg_insert(Setting)
            .values(key=key, value=value)
            .on_conflict_do_update(
                index_elements=[Setting.key],
                set_={"value": value},
            )
        )
        await session.execute(stmt)
        return

    if dialect_name == "sqlite":
        stmt = (
            sqlite_insert(Setting)
            .values(key=key, value=value)
            .on_conflict_do_update(
                index_elements=[Setting.key],
                set_={"value": value},
            )
        )
        await session.execute(stmt)
        return

    # Fallback for other DBs.
    q = await session.execute(select(Setting).where(Setting.key == key))
    row = q.scalar_one_or_none()
    if row is None:
        session.add(Setting(key=key, value=value))
    else:
        row.value = value


async def _ensure_tournament(
    session,
    code: str,
    name: str,
    round_min: int,
    round_max: int,
    planned_matches_total: int = 0,
    *,
    sort_order: int = 100,
    status: str = "active",
    visible_in_miniapp: int = 1,
    join_open: int = 1,
    predict_open: int = 1,
) -> Tournament:
    q = await session.execute(select(Tournament).where(Tournament.code == code).limit(1))
    row = q.scalar_one_or_none()
    if row is None:
        row = Tournament(
            code=code,
            name=name,
            round_min=round_min,
            round_max=round_max,
            status=str(status or "active"),
            visible_in_miniapp=int(visible_in_miniapp),
            join_open=int(join_open),
            predict_open=int(predict_open),
            sort_order=int(sort_order),
            planned_matches_total=int(planned_matches_total or 0),
            is_active=1,
        )
        session.add(row)
        await session.flush()
    else:
        target_planned = int(planned_matches_total or 0)
        if int(row.planned_matches_total or 0) != target_planned:
            row.planned_matches_total = target_planned
    return row


async def _ensure_default_tournaments(session) -> None:
    await _ensure_tournament(
        session=session,
        code=DEFAULT_TOURNAMENT_CODE,
        name="РПЛ",
        round_min=1,
        round_max=30,
        planned_matches_total=0,
        sort_order=100,
        status="active",
        visible_in_miniapp=1,
        join_open=0,
        predict_open=0,
    )
    await _ensure_tournament(
        session=session,
        code=WC_TOURNAMENT_CODE,
        name="ЧМ 2026",
        round_min=1,
        round_max=64,
        planned_matches_total=104,
        sort_order=10,
        status="active",
        visible_in_miniapp=1,
        join_open=1,
        predict_open=1,
    )


def _is_tournament_visible_in_miniapp(tournament: Tournament) -> bool:
    status = str(getattr(tournament, "status", "active") or "active").strip().lower()
    return int(getattr(tournament, "visible_in_miniapp", 1) or 0) == 1 and status not in {"draft", "archived"}


def _is_tournament_join_open(tournament: Tournament) -> bool:
    status = str(getattr(tournament, "status", "active") or "active").strip().lower()
    if status not in {"announce", "active"}:
        return False
    return int(getattr(tournament, "join_open", 1) or 0) == 1


def _is_tournament_predict_open(tournament: Tournament) -> bool:
    status = str(getattr(tournament, "status", "active") or "active").strip().lower()
    if status != "active":
        return False
    return int(getattr(tournament, "predict_open", 1) or 0) == 1


async def _get_active_tournaments(session) -> list[Tournament]:
    await _ensure_default_tournaments(session)
    q = await session.execute(
        select(Tournament)
        .where(Tournament.is_active == 1)
        .order_by(
            case((Tournament.sort_order.is_(None), 1), else_=0),
            Tournament.sort_order.asc(),
            Tournament.code.asc(),
        )
    )
    return [t for t in q.scalars().all() if _is_tournament_visible_in_miniapp(t)]


async def _resolve_tournament(session, tg_user_id: int, requested_code: str | None = None) -> Tournament:
    tournaments = await _get_active_tournaments(session)
    by_code = {(t.code or "").strip().upper(): t for t in tournaments}

    req = (requested_code or "").strip().upper()
    if req and req in by_code:
        await _set_setting(session, _selected_tournament_key(tg_user_id), req)
        return by_code[req]

    selected = (await _get_setting(session, _selected_tournament_key(tg_user_id)) or "").strip().upper()
    if selected and selected in by_code:
        return by_code[selected]

    fallback = by_code.get(DEFAULT_TOURNAMENT_CODE) or (tournaments[0] if tournaments else None)
    if fallback is None:
        fallback = await _ensure_tournament(
            session=session,
            code=DEFAULT_TOURNAMENT_CODE,
            name="РПЛ",
            round_min=1,
            round_max=30,
            planned_matches_total=0,
        )
    await _set_setting(session, _selected_tournament_key(tg_user_id), fallback.code)
    return fallback


def _extract_init_data(request: web.Request) -> str:
    # 1) Custom header from frontend fetch
    h = request.headers.get("X-Telegram-Init-Data", "").strip()
    if h:
        return h
    # 2) Bearer-style header
    auth = request.headers.get("Authorization", "").strip()
    if auth.lower().startswith("tma "):
        return auth[4:].strip()
    # 3) Query param for manual testing
    q = request.query.get("init_data", "").strip()
    return q


def _achievement_push_setting_key(tournament_id: int, tg_user_id: int, achievement_key: str) -> str:
    return f"ACH_PUSH_SENT_T{int(tournament_id)}_U{int(tg_user_id)}_A{achievement_key}"


def _open_profile_keyboard(tournament_code: str | None = None) -> types.InlineKeyboardMarkup | None:
    if not MINIAPP_WEB_URL:
        return None
    url = MINIAPP_WEB_URL
    params = {"screen": "profile"}
    t_code = (tournament_code or "").strip().upper()
    if t_code:
        params["t"] = t_code
    sep = "&" if "?" in url else "?"
    url = f"{url}{sep}{urlencode(params)}"
    return types.InlineKeyboardMarkup(
        inline_keyboard=[[types.InlineKeyboardButton(text="Посмотреть награду", web_app=types.WebAppInfo(url=url))]]
    )


async def _safe_send_achievement_push(
    bot: Bot,
    session,
    *,
    chat_id: int,
    text: str,
    reply_markup: types.InlineKeyboardMarkup | None = None,
) -> bool:
    try:
        await bot.send_message(chat_id=int(chat_id), text=text, reply_markup=reply_markup)
        return True
    except Exception as exc:
        if is_blocked_send_error(exc):
            await mark_user_blocked(session, int(chat_id))
        else:
            logger.warning("achievement notify send failed for %s: %s", chat_id, exc)
        return False


def _verify_init_data_signature(init_data: str, bot_token: str) -> tuple[bool, str]:
    """
    Telegram Mini App signature check.
    Docs logic:
      secret = HMAC_SHA256(key="WebAppData", msg=bot_token)
      hash = HMAC_SHA256(key=secret, msg=data_check_string)
    """
    if not init_data:
        return False, "init_data is empty"
    if not bot_token:
        return False, "BOT_TOKEN is not configured"

    pairs = parse_qs(init_data, keep_blank_values=True)
    hash_values = pairs.get("hash", [])
    if not hash_values or not hash_values[-1]:
        return False, "hash is missing in init_data"
    received_hash = hash_values[-1]

    check_items: list[str] = []
    for key in sorted(pairs.keys()):
        if key == "hash":
            continue
        values = pairs.get(key, [])
        value = values[-1] if values else ""
        check_items.append(f"{key}={value}")
    data_check_string = "\n".join(check_items)

    secret_key = hmac.new(
        key=b"WebAppData",
        msg=bot_token.encode("utf-8"),
        digestmod=hashlib.sha256,
    ).digest()
    computed_hash = hmac.new(
        key=secret_key,
        msg=data_check_string.encode("utf-8"),
        digestmod=hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(computed_hash, received_hash):
        return False, "hash mismatch"
    return True, "ok"


def _json_unauthorized(reason: str) -> web.Response:
    return web.json_response(
        {
            "ok": False,
            "error": "unauthorized",
            "reason": reason,
            "signature_checked": True,
        },
        status=401,
    )


def _extract_verified_user(request: web.Request) -> tuple[dict[str, Any], dict[str, Any]] | tuple[None, web.Response]:
    init_data_raw = _extract_init_data(request)
    bot_token = os.getenv("BOT_TOKEN", "").strip()
    signature_ok, signature_reason = _verify_init_data_signature(init_data_raw, bot_token)
    if not signature_ok:
        return None, _json_unauthorized(signature_reason)

    payload = _parse_init_data(init_data_raw)
    user = payload.get("user") if isinstance(payload.get("user"), dict) else {}
    return payload, user if isinstance(user, dict) else {}


def _extract_verified_admin_user(request: web.Request) -> tuple[dict[str, Any], dict[str, Any]] | tuple[None, web.Response]:
    auth_result = _extract_verified_user(request)
    if auth_result[0] is None:
        return auth_result
    payload, user = auth_result
    tg_user_id = user.get("id") if isinstance(user, dict) else None
    if not tg_user_id or int(tg_user_id) not in ADMIN_IDS:
        return None, web.json_response(
            {
                "ok": False,
                "error": "forbidden",
                "reason": "admin_required",
                "signature_checked": True,
            },
            status=403,
        )
    return payload, user


async def _upsert_user_from_webapp(session, user: dict[str, Any]) -> User | None:
    tg_user_id = user.get("id") if isinstance(user, dict) else None
    if not tg_user_id:
        return None
    username = user.get("username") if isinstance(user, dict) else None
    first_name = user.get("first_name") if isinstance(user, dict) else None
    last_name = user.get("last_name") if isinstance(user, dict) else None
    photo_url = user.get("photo_url") if isinstance(user, dict) else None
    full_name = f"{first_name or ''} {last_name or ''}".strip() or None

    normalized_photo_url = (str(photo_url).strip() or None) if photo_url else None

    # Race-safe upsert: Mini App often sends parallel requests on load.
    if str(session.bind.url).startswith("postgresql"):
        stmt = pg_insert(User).values(
            tg_user_id=int(tg_user_id),
            username=username,
            full_name=full_name,
            photo_url=normalized_photo_url,
        )
        await session.execute(
            stmt.on_conflict_do_update(
                index_elements=[User.tg_user_id],
                set_={
                    "username": username,
                    "full_name": full_name,
                    "photo_url": normalized_photo_url,
                },
            )
        )
    elif str(session.bind.url).startswith("sqlite"):
        stmt = sqlite_insert(User).values(
            tg_user_id=int(tg_user_id),
            username=username,
            full_name=full_name,
            photo_url=normalized_photo_url,
        )
        await session.execute(
            stmt.on_conflict_do_update(
                index_elements=[User.tg_user_id],
                set_={
                    "username": username,
                    "full_name": full_name,
                    "photo_url": normalized_photo_url,
                },
            )
        )
    else:
        row = (await session.execute(select(User).where(User.tg_user_id == int(tg_user_id)))).scalar_one_or_none()
        if row is None:
            row = User(
                tg_user_id=int(tg_user_id),
                username=username,
                full_name=full_name,
                photo_url=normalized_photo_url,
            )
            session.add(row)
            await session.flush()
            return row
        row.username = username
        row.full_name = full_name
        row.photo_url = normalized_photo_url
        return row

    row = (await session.execute(select(User).where(User.tg_user_id == int(tg_user_id)))).scalar_one_or_none()
    return row


async def health(_request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "service": "miniapp-api"})


async def me(request: web.Request) -> web.Response:
    auth_result = _extract_verified_user(request)
    if auth_result[0] is None:
        return auth_result[1]
    payload, user = auth_result

    tg_user_id = user.get("id") if isinstance(user, dict) else None
    username = user.get("username") if isinstance(user, dict) else None
    first_name = user.get("first_name") if isinstance(user, dict) else None

    selected_tournament_code = None
    selected_tournament_name = None
    if tg_user_id:
        async with SessionLocal() as session:
            await _upsert_user_from_webapp(session, user if isinstance(user, dict) else {})
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()
            selected_tournament_code = tournament.code
            selected_tournament_name = tournament.name

    return web.json_response(
        {
            "ok": True,
            "in_telegram": bool(tg_user_id),
            "tg_user_id": tg_user_id,
            "username": username,
            "first_name": first_name,
            "auth_date": payload.get("auth_date"),
            "signature_checked": True,
            "trusted": True,
            "selected_tournament_code": selected_tournament_code,
            "selected_tournament_name": selected_tournament_name,
            "is_admin": bool(tg_user_id and int(tg_user_id) in ADMIN_IDS),
            "note": "Telegram initData signature is valid.",
        }
    )


def _parse_score_text(raw: str | None) -> tuple[int, int] | None:
    s = str(raw or "").strip().replace("-", ":")
    if ":" not in s:
        return None
    left, right = s.split(":", 1)
    if not left.isdigit() or not right.isdigit():
        return None
    return int(left), int(right)


def _parse_msk_datetime(raw: str) -> datetime:
    return datetime.strptime(raw, "%d.%m.%Y %H:%M")


def _is_blank_team_name(value: str | None) -> bool:
    s = (value or "").strip()
    return not s or s in {"—", "-", "TBD", "tbd", "?"}


async def _recalc_points_for_match_in_session(session, match_id: int) -> int:
    updates = 0
    match = (await session.execute(select(Match).where(Match.id == int(match_id)))).scalar_one_or_none()
    if match is None or match.home_score is None or match.away_score is None:
        return 0
    tournament = (
        await session.execute(select(Tournament).where(Tournament.id == int(match.tournament_id)))
    ).scalar_one_or_none()
    multiplier = get_stage_points_multiplier(
        tournament_code=(tournament.code if tournament else None),
        round_number=int(match.round_number or 0),
    )

    preds = (await session.execute(select(Prediction).where(Prediction.match_id == int(match_id)))).scalars().all()
    for p in preds:
        calc = calculate_points(
            pred_home=int(p.pred_home),
            pred_away=int(p.pred_away),
            real_home=int(match.home_score),
            real_away=int(match.away_score),
        )
        weighted_points = int(calc.points) * int(multiplier)
        point = (
            await session.execute(
                select(Point).where(
                    Point.match_id == int(match_id),
                    Point.tg_user_id == int(p.tg_user_id),
                )
            )
        ).scalar_one_or_none()
        if point is None:
            session.add(
                Point(
                    match_id=int(match_id),
                    tg_user_id=int(p.tg_user_id),
                    points=int(weighted_points),
                    category=str(calc.category),
                )
            )
            updates += 1
        elif int(point.points or 0) != int(weighted_points) or str(point.category or "") != str(calc.category):
            point.points = int(weighted_points)
            point.category = str(calc.category)
            updates += 1
    return updates


async def admin_rounds(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            rows = (
                await session.execute(
                    select(
                        Match.round_number,
                        func.count(Match.id).label("total_cnt"),
                        func.sum(case(((Match.home_score.is_(None)) | (Match.away_score.is_(None)), 1), else_=0)).label(
                            "without_result_cnt"
                        ),
                    )
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                    )
                    .group_by(Match.round_number)
                    .order_by(Match.round_number.asc())
                )
            ).all()
            await session.commit()

        rows_by_round = {
            int(r.round_number): {
                "total": int(r.total_cnt or 0),
                "without_result": int(r.without_result_cnt or 0),
            }
            for r in rows
        }

        rounds: list[dict[str, Any]] = []
        code_upper = (tournament.code or "").strip().upper()
        if code_upper == WC_TOURNAMENT_CODE:
            for rn in range(1, 10):
                stats = rows_by_round.get(int(rn), {"total": 0, "without_result": 0})
                rounds.append(
                    {
                        "round": int(rn),
                        "round_name": display_round_name(tournament.code, int(rn)),
                        "total": int(stats["total"]),
                        "without_result": int(stats["without_result"]),
                    }
                )
        else:
            for r in rows:
                rounds.append(
                    {
                        "round": int(r.round_number),
                        "round_name": display_round_name(tournament.code, int(r.round_number)),
                        "total": int(r.total_cnt or 0),
                        "without_result": int(r.without_result_cnt or 0),
                    }
                )

        current_round = int(tournament.round_min)
        rounds_with_matches = [r for r in rounds if int(r.get("total", 0)) > 0]
        rounds_open = [r for r in rounds_with_matches if int(r.get("without_result", 0)) > 0]
        if rounds_open:
            current_round = int(rounds_open[0]["round"])
        elif rounds_with_matches:
            current_round = int(rounds_with_matches[-1]["round"])
        elif rounds:
            current_round = int(rounds[0]["round"])

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "current_round": current_round,
                "rounds": rounds,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_rounds error")
        return web.json_response(
            {"ok": False, "error": "admin_rounds_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_results_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        requested_round_raw = (request.query.get("round") or "").strip()
        requested_round = int(requested_round_raw) if requested_round_raw.isdigit() else None
        mode = (request.query.get("mode") or "open").strip().lower()
        if mode not in ("open", "all"):
            mode = "open"

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))

            rounds_rows = (
                await session.execute(
                    select(
                        Match.round_number,
                        func.sum(case(((Match.home_score.is_(None)) | (Match.away_score.is_(None)), 1), else_=0)).label(
                            "without_result_cnt"
                        ),
                    )
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                    )
                    .group_by(Match.round_number)
                    .order_by(Match.round_number.asc())
                )
            ).all()

            include_placeholders = requested_round is None
            current_round = int(tournament.round_min)
            if rounds_rows:
                current_round = int(rounds_rows[-1].round_number)
                for r in rounds_rows:
                    if int(r.without_result_cnt or 0) > 0:
                        current_round = int(r.round_number)
                        break
            list_all_rounds = requested_round is None
            if requested_round is not None:
                current_round = int(requested_round)

            filters = [
                Match.tournament_id == int(tournament.id),
            ]
            if not include_placeholders:
                filters.append(Match.is_placeholder == 0)
            if not list_all_rounds:
                filters.append(Match.round_number == int(current_round))
            if mode == "open" and include_placeholders:
                filters.append(
                    or_(
                        Match.is_placeholder == 1,
                        (Match.home_score.is_(None)) | (Match.away_score.is_(None)),
                    )
                )
            elif mode == "open":
                filters.append((Match.home_score.is_(None)) | (Match.away_score.is_(None)))

            matches = (
                await session.execute(
                    select(Match)
                    .where(*filters)
                    .order_by(Match.round_number.asc(), Match.kickoff_time.asc(), Match.id.asc())
                )
            ).scalars().all()

            total_filters = [
                Match.tournament_id == int(tournament.id),
            ]
            if not include_placeholders:
                total_filters.append(Match.is_placeholder == 0)
            if not list_all_rounds:
                total_filters.append(Match.round_number == int(current_round))

            round_total_q = await session.execute(
                select(func.count(Match.id)).where(*total_filters)
            )
            round_total = int(round_total_q.scalar_one() or 0)
            without_result_q = await session.execute(
                select(func.count(Match.id)).where(
                    *total_filters,
                    ((Match.home_score.is_(None)) | (Match.away_score.is_(None))),
                )
            )
            without_result = int(without_result_q.scalar_one() or 0)

            items = []
            for m in matches:
                preds_cnt_q = await session.execute(select(func.count(Prediction.id)).where(Prediction.match_id == int(m.id)))
                preds_cnt = int(preds_cnt_q.scalar_one() or 0)
                has_result = m.home_score is not None and m.away_score is not None
                items.append(
                    {
                        "match_id": int(m.id),
                        "round_number": int(m.round_number or 0),
                        "round_name": display_round_name(tournament.code, int(m.round_number or 0)),
                        "home_team": display_team_name(m.home_team),
                        "away_team": display_team_name(m.away_team),
                        "group_label": m.group_label,
                        "kickoff": m.kickoff_time.strftime("%d.%m %H:%M"),
                        "is_placeholder": int(m.is_placeholder or 0) == 1,
                        "has_result": bool(has_result),
                        "result": f"{int(m.home_score)}:{int(m.away_score)}" if has_result else None,
                        "predictions_count": preds_cnt,
                    }
                )

            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "round_number": int(current_round),
                "round_name": "Все матчи" if list_all_rounds else display_round_name(tournament.code, int(current_round)),
                "scope": "all" if list_all_rounds else "round",
                "mode": mode,
                "round_total": round_total,
                "without_result": without_result,
                "items": items,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_results_current error")
        return web.json_response(
            {"ok": False, "error": "admin_results_current_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_result_set(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        body = await request.json()
        match_id = int(body.get("match_id") or 0)
        score = _parse_score_text(body.get("score"))
        if match_id <= 0 or score is None:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        home_score, away_score = score
        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            match = (
                await session.execute(
                    select(Match).where(
                        Match.id == int(match_id),
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                    )
                )
            ).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)

            match.home_score = int(home_score)
            match.away_score = int(away_score)
            updates = await _recalc_points_for_match_in_session(session, int(match.id))
            duel_events = await finalize_duels_for_match(session, int(match.id))
            if duel_events:
                try:
                    await send_duel_finished_pushes(_get_notify_bot(), session, events=duel_events)
                except Exception:
                    logger.exception("miniapp admin_result_set duel notify failed")
            try:
                await send_new_achievement_pushes(
                    _get_notify_bot(),
                    session,
                    tournament_id=int(tournament.id),
                )
            except Exception:
                logger.exception("miniapp admin_result_set achievement notify failed")
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "match_id": int(match_id),
                "result": f"{int(home_score)}:{int(away_score)}",
                "updated_points": int(updates),
                "updated_duels": int(len(duel_events)),
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_result_set error")
        return web.json_response(
            {"ok": False, "error": "admin_result_set_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_result_reset(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        body = await request.json()
        match_id = int(body.get("match_id") or 0)
        if match_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            match = (
                await session.execute(
                    select(Match).where(
                        Match.id == int(match_id),
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                    )
                )
            ).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)

            duel_finished_cnt = int(
                (
                    await session.execute(
                        select(func.count(Duel.id)).where(
                            Duel.match_id == int(match_id),
                            Duel.status == "finished",
                        )
                    )
                ).scalar_one()
                or 0
            )
            if duel_finished_cnt > 0:
                return web.json_response(
                    {
                        "ok": False,
                        "error": "duels_finished_present",
                        "reason": "По матчу есть завершённые дуэли 1x1. Сброс результата заблокирован для защиты Elo.",
                    },
                    status=400,
                )

            deleted_points = await session.execute(Point.__table__.delete().where(Point.match_id == int(match_id)))
            match.home_score = None
            match.away_score = None
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "match_id": int(match_id),
                "deleted_points": int(getattr(deleted_points, "rowcount", 0) or 0),
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_result_reset error")
        return web.json_response(
            {"ok": False, "error": "admin_result_reset_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_participants_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            rows = (
                await session.execute(
                    select(
                        UserTournament.tg_user_id,
                        UserTournament.display_name,
                        UserTournament.bonus_points,
                        UserTournament.created_at,
                    )
                    .where(UserTournament.tournament_id == int(tournament.id))
                    .order_by(UserTournament.created_at.asc(), UserTournament.id.asc())
                )
            ).all()
            await session.commit()

        items = [
            {
                "tg_user_id": int(uid),
                "display_name": str(name or f"ID {int(uid)}"),
                "bonus_points": int(bonus or 0),
                "joined_at": created_at.strftime("%d.%m %H:%M") if created_at is not None else "",
            }
            for uid, name, bonus, created_at in rows
        ]
        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "items": items,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_participants_current error")
        return web.json_response(
            {"ok": False, "error": "admin_participants_current_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_duels_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        admin_tg_user_id = int(user.get("id"))

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, admin_tg_user_id, requested_code=request.query.get("t"))
            rows = (
                await session.execute(
                    select(Duel, Match)
                    .join(Match, Match.id == Duel.match_id)
                    .where(
                        Duel.tournament_id == int(tournament.id),
                        Duel.status.in_(("accepted", "finished")),
                    )
                    .order_by(Match.kickoff_time.asc(), Duel.id.asc())
                )
            ).all()

            user_ids: set[int] = set()
            for duel, _match in rows:
                user_ids.add(int(duel.challenger_tg_user_id))
                user_ids.add(int(duel.opponent_tg_user_id))

            name_rows = []
            if user_ids:
                name_rows = (
                    await session.execute(
                        select(
                            UserTournament.tg_user_id,
                            UserTournament.display_name,
                            User.display_name,
                            User.username,
                            User.full_name,
                        )
                        .outerjoin(User, User.tg_user_id == UserTournament.tg_user_id)
                        .where(
                            UserTournament.tournament_id == int(tournament.id),
                            UserTournament.tg_user_id.in_(user_ids),
                        )
                    )
                ).all()
            name_map = {
                int(uid): str(tournament_name or user_name or full_name or (f"@{username}" if username else "") or f"ID {int(uid)}")
                for uid, tournament_name, user_name, username, full_name in name_rows
            }
            elo_map = await get_duel_elo_rating_map(session, list(user_ids))
            await session.commit()

        def duel_item(duel: Duel, match: Match) -> dict[str, Any]:
            is_finished = str(duel.status) == "finished"
            challenger_current_rating = int(elo_map.get(int(duel.challenger_tg_user_id), 1000))
            opponent_current_rating = int(elo_map.get(int(duel.opponent_tg_user_id), 1000))
            challenger_rating_after = (
                int(duel.challenger_elo_after)
                if is_finished and duel.challenger_elo_after is not None
                else challenger_current_rating
            )
            opponent_rating_after = (
                int(duel.opponent_elo_after)
                if is_finished and duel.opponent_elo_after is not None
                else opponent_current_rating
            )
            return {
                "duel_id": int(duel.id),
                "status": str(duel.status),
                "match_id": int(match.id),
                "home_team": display_team_name(match.home_team),
                "away_team": display_team_name(match.away_team),
                "group_label": match.group_label,
                "kickoff": match.kickoff_time.strftime("%d.%m %H:%M"),
                "result": (
                    f"{int(match.home_score)}:{int(match.away_score)}"
                    if match.home_score is not None and match.away_score is not None
                    else None
                ),
                "challenger_tg_user_id": int(duel.challenger_tg_user_id),
                "challenger_name": name_map.get(int(duel.challenger_tg_user_id), f"ID {int(duel.challenger_tg_user_id)}"),
                "challenger_pred": f"{int(duel.challenger_pred_home)}:{int(duel.challenger_pred_away)}",
                "opponent_tg_user_id": int(duel.opponent_tg_user_id),
                "opponent_name": name_map.get(int(duel.opponent_tg_user_id), f"ID {int(duel.opponent_tg_user_id)}"),
                "opponent_pred": (
                    f"{int(duel.opponent_pred_home)}:{int(duel.opponent_pred_away)}"
                    if duel.opponent_pred_home is not None and duel.opponent_pred_away is not None
                    else None
                ),
                "risk_multiplier_bp": int(duel.risk_multiplier_bp or 100),
                "outcome": duel.outcome,
                "winner_tg_user_id": int(duel.winner_tg_user_id) if duel.winner_tg_user_id is not None else None,
                "elo_delta_challenger": int(duel.elo_delta_challenger or 0),
                "elo_delta_opponent": int(duel.elo_delta_opponent or 0),
                "challenger_rating": challenger_rating_after,
                "opponent_rating": opponent_rating_after,
                "challenger_rating_before": (
                    int(duel.challenger_elo_before) if duel.challenger_elo_before is not None else None
                ),
                "opponent_rating_before": (
                    int(duel.opponent_elo_before) if duel.opponent_elo_before is not None else None
                ),
                "challenger_rating_after": challenger_rating_after,
                "opponent_rating_after": opponent_rating_after,
            }

        active = [duel_item(duel, match) for duel, match in rows if str(duel.status) == "accepted"]
        finished = [duel_item(duel, match) for duel, match in rows if str(duel.status) == "finished"]
        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "active": active,
                "finished": finished,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_duels_current error")
        return web.json_response(
            {"ok": False, "error": "admin_duels_current_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_duel_cancel(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        admin_tg_user_id = int(user.get("id"))

        body = await request.json()
        duel_id = int(body.get("duel_id") or 0)
        if duel_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, admin_tg_user_id, requested_code=request.query.get("t"))
            duel = (
                await session.execute(
                    select(Duel).where(
                        Duel.id == int(duel_id),
                        Duel.tournament_id == int(tournament.id),
                    )
                )
            ).scalar_one_or_none()
            if duel is None:
                return web.json_response({"ok": False, "error": "duel_not_found"}, status=404)
            if str(duel.status) != "accepted":
                return web.json_response(
                    {
                        "ok": False,
                        "error": "duel_not_active",
                        "reason": "Отменить можно только активную принятую дуэль.",
                    },
                    status=400,
                )

            duel.status = "declined"
            duel.resolved_at = datetime.utcnow()
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "duel_id": int(duel_id),
                "status": "declined",
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_duel_cancel error")
        return web.json_response(
            {"ok": False, "error": "admin_duel_cancel_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_participant_remove(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        admin_tg_user_id = int(user.get("id"))

        body = await request.json()
        target_tg_user_id = int(body.get("tg_user_id") or 0)
        if target_tg_user_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, admin_tg_user_id, requested_code=request.query.get("t"))

            ut = (
                await session.execute(
                    select(UserTournament).where(
                        UserTournament.tournament_id == int(tournament.id),
                        UserTournament.tg_user_id == int(target_tg_user_id),
                    )
                )
            ).scalar_one_or_none()
            if ut is None:
                return web.json_response({"ok": False, "error": "participant_not_found"}, status=404)

            tournament_match_ids_q = await session.execute(
                select(Match.id).where(Match.tournament_id == int(tournament.id))
            )
            tournament_match_ids = [int(r[0]) for r in tournament_match_ids_q.all()]

            deleted_points = 0
            deleted_predictions = 0
            deleted_longterm = 0
            deleted_duels = 0
            deleted_elo = 0
            if tournament_match_ids:
                del_pts = await session.execute(
                    Point.__table__.delete().where(
                        Point.tg_user_id == int(target_tg_user_id),
                        Point.match_id.in_(tournament_match_ids),
                    )
                )
                deleted_points = int(getattr(del_pts, "rowcount", 0) or 0)

                del_preds = await session.execute(
                    Prediction.__table__.delete().where(
                        Prediction.tg_user_id == int(target_tg_user_id),
                        Prediction.match_id.in_(tournament_match_ids),
                    )
                )
                deleted_predictions = int(getattr(del_preds, "rowcount", 0) or 0)

                del_duels = await session.execute(
                    Duel.__table__.delete().where(
                        Duel.tournament_id == int(tournament.id),
                        Duel.match_id.in_(tournament_match_ids),
                        ((Duel.challenger_tg_user_id == int(target_tg_user_id)) | (Duel.opponent_tg_user_id == int(target_tg_user_id))),
                    )
                )
                deleted_duels = int(getattr(del_duels, "rowcount", 0) or 0)

            del_longterm = await session.execute(
                LongtermPrediction.__table__.delete().where(
                    LongtermPrediction.tournament_id == int(tournament.id),
                    LongtermPrediction.tg_user_id == int(target_tg_user_id),
                )
            )
            deleted_longterm = int(getattr(del_longterm, "rowcount", 0) or 0)

            del_elo = await session.execute(
                DuelElo.__table__.delete().where(
                    DuelElo.tournament_id == int(tournament.id),
                    DuelElo.tg_user_id == int(target_tg_user_id),
                )
            )
            deleted_elo = int(getattr(del_elo, "rowcount", 0) or 0)

            await session.delete(ut)
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "removed_tg_user_id": int(target_tg_user_id),
                "deleted_points": deleted_points,
                "deleted_predictions": deleted_predictions,
                "deleted_longterm": deleted_longterm,
                "deleted_duels": deleted_duels,
                "deleted_elo": deleted_elo,
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_participant_remove error")
        return web.json_response(
            {"ok": False, "error": "admin_participant_remove_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_recalc_round(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        body = await request.json()
        round_number = int(body.get("round_number") or 0)
        if round_number <= 0:
            return web.json_response({"ok": False, "error": "round_required"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            matches = (
                await session.execute(
                    select(Match.id).where(
                        Match.tournament_id == int(tournament.id),
                        Match.round_number == int(round_number),
                        Match.is_placeholder == 0,
                        Match.home_score.is_not(None),
                        Match.away_score.is_not(None),
                    )
                )
            ).all()

            total_updates = 0
            for (mid,) in matches:
                total_updates += int(await _recalc_points_for_match_in_session(session, int(mid)))
            try:
                await send_new_achievement_pushes(
                    _get_notify_bot(),
                    session,
                    tournament_id=int(tournament.id),
                )
            except Exception:
                logger.exception("miniapp admin_recalc_round achievement notify failed")
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "round_number": int(round_number),
                "matches_recalced": int(len(matches)),
                "updated_points": int(total_updates),
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_recalc_round error")
        return web.json_response(
            {"ok": False, "error": "admin_recalc_round_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_playoff_slots_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "playoff_slots_only_for_wc2026"}, status=400)

            rows = (
                await session.execute(
                    select(Match)
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.round_number.in_([4, 5, 6, 7, 8, 9]),
                    )
                    .order_by(Match.round_number.asc(), Match.kickoff_time.asc(), Match.id.asc())
                )
            ).scalars().all()
            await session.commit()

        items: list[dict[str, Any]] = []
        for m in rows:
            items.append(
                {
                    "match_id": int(m.id),
                    "round_number": int(m.round_number or 0),
                    "round_name": display_round_name(tournament.code, int(m.round_number or 0)),
                    "kickoff": m.kickoff_time.strftime("%d.%m.%Y %H:%M"),
                    "home_team": display_team_name(str(m.home_team or "").strip()),
                    "away_team": display_team_name(str(m.away_team or "").strip()),
                    "is_placeholder": int(m.is_placeholder or 0) == 1,
                    "is_filled": not _is_blank_team_name(m.home_team) and not _is_blank_team_name(m.away_team),
                }
            )

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "items": items,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_playoff_slots_current error")
        return web.json_response(
            {"ok": False, "error": "admin_playoff_slots_current_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_playoff_slots_init(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        created = 0
        skipped = 0
        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "playoff_slots_only_for_wc2026"}, status=400)

            existing_rows = (
                await session.execute(
                    select(Match.round_number, Match.kickoff_time)
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.round_number.in_([4, 5, 6, 7, 8, 9]),
                    )
                )
            ).all()
            existing_keys = {(int(rn), kickoff) for rn, kickoff in existing_rows}

            for rn, kickoff_raw in WC2026_PLAYOFF_SLOTS:
                kickoff = _parse_msk_datetime(kickoff_raw)
                key = (int(rn), kickoff)
                if key in existing_keys:
                    skipped += 1
                    continue
                session.add(
                    Match(
                        tournament_id=int(tournament.id),
                        round_number=int(rn),
                        home_team="—",
                        away_team="—",
                        kickoff_time=kickoff,
                        source="manual",
                        is_placeholder=1,
                    )
                )
                created += 1
                existing_keys.add(key)

            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "created": int(created),
                "skipped": int(skipped),
                "total_template_slots": int(len(WC2026_PLAYOFF_SLOTS)),
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_playoff_slots_init error")
        return web.json_response(
            {"ok": False, "error": "admin_playoff_slots_init_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_playoff_slot_fill(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        body = await request.json()
        match_id = int(body.get("match_id") or 0)
        home_team = str(body.get("home_team") or "").strip()
        away_team = str(body.get("away_team") or "").strip()
        if match_id <= 0 or not home_team or not away_team:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "playoff_slots_only_for_wc2026"}, status=400)

            match = (
                await session.execute(
                    select(Match).where(
                        Match.id == int(match_id),
                        Match.tournament_id == int(tournament.id),
                        Match.round_number.in_([4, 5, 6, 7, 8, 9]),
                    )
                )
            ).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)

            match.home_team = home_team
            match.away_team = away_team
            # Когда пары заполнены — матч становится обычным для пользовательских экранов.
            match.is_placeholder = 0
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "match_id": int(match_id),
                "home_team": home_team,
                "away_team": away_team,
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_playoff_slot_fill error")
        return web.json_response(
            {"ok": False, "error": "admin_playoff_slot_fill_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_playoff_slot_clear(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        body = await request.json()
        match_id = int(body.get("match_id") or 0)
        if match_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "playoff_slots_only_for_wc2026"}, status=400)

            match = (
                await session.execute(
                    select(Match).where(
                        Match.id == int(match_id),
                        Match.tournament_id == int(tournament.id),
                        Match.round_number.in_([4, 5, 6, 7, 8, 9]),
                    )
                )
            ).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)

            await session.execute(Point.__table__.delete().where(Point.match_id == int(match_id)))
            await session.execute(Prediction.__table__.delete().where(Prediction.match_id == int(match_id)))
            await session.execute(Duel.__table__.delete().where(Duel.match_id == int(match_id)))

            match.home_team = "—"
            match.away_team = "—"
            match.home_score = None
            match.away_score = None
            match.is_placeholder = 1
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "match_id": int(match_id),
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_playoff_slot_clear error")
        return web.json_response(
            {"ok": False, "error": "admin_playoff_slot_clear_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_longterm_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "longterm_not_enabled_for_tournament"}, status=400)

            winner_options = await _wc_winner_options(session, int(tournament.id))
            winner_actual = await _get_setting(session, _longterm_actual_winner_key(int(tournament.id)))
            scorer_actual_raw = await _get_setting(session, _longterm_actual_scorer_key(int(tournament.id)))
            scorer_actual_list = _parse_scorer_actual(scorer_actual_raw)

            participants_q = await session.execute(
                select(func.count(UserTournament.id)).where(UserTournament.tournament_id == int(tournament.id))
            )
            participants = int(participants_q.scalar_one() or 0)
            winner_awarded_q = await session.execute(
                select(func.count(UserTournament.id)).where(
                    UserTournament.tournament_id == int(tournament.id),
                    UserTournament.bonus_winner > 0,
                )
            )
            winner_awarded = int(winner_awarded_q.scalar_one() or 0)
            scorer_awarded_q = await session.execute(
                select(func.count(UserTournament.id)).where(
                    UserTournament.tournament_id == int(tournament.id),
                    UserTournament.bonus_scorer > 0,
                )
            )
            scorer_awarded = int(scorer_awarded_q.scalar_one() or 0)

            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "winner_actual": winner_actual,
                "scorer_actual": scorer_actual_list,
                "participants": int(participants),
                "winner_awarded": int(winner_awarded),
                "scorer_awarded": int(scorer_awarded),
                "options": {
                    "winner": winner_options,
                    "scorer": WC_TOP_SCORER_OPTIONS,
                },
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_longterm_current error")
        return web.json_response(
            {"ok": False, "error": "admin_longterm_current_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_longterm_set(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        body = await request.json()
        winner_value = str(body.get("winner") or "").strip()

        # Бомбардир может быть не один — если по итогам турнира несколько игроков
        # забили поровну и формально разделили приз, засчитываем прогноз участника
        # верным, если он совпал с ЛЮБЫМ из них. Принимаем и список, и (для обратной
        # совместимости со старым фронтендом) одиночную строку.
        scorer_raw = body.get("scorer")
        if isinstance(scorer_raw, list):
            scorer_values = [str(x).strip() for x in scorer_raw if str(x).strip()]
        elif isinstance(scorer_raw, str) and scorer_raw.strip():
            scorer_values = [scorer_raw.strip()]
        else:
            scorer_values = []
        scorer_values = list(dict.fromkeys(scorer_values))[:5]  # без дублей, не больше 5

        if not winner_value or not scorer_values:
            return web.json_response({"ok": False, "error": "winner_and_scorer_required"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "longterm_not_enabled_for_tournament"}, status=400)

            winner_options = await _wc_winner_options(session, int(tournament.id))
            if winner_value not in winner_options:
                return web.json_response({"ok": False, "error": "invalid_winner_value"}, status=400)
            for sv in scorer_values:
                if sv not in WC_TOP_SCORER_OPTIONS:
                    return web.json_response({"ok": False, "error": "invalid_scorer_value"}, status=400)

            winner_norm = _normalize_pick_text(winner_value)
            scorer_norms = {_normalize_pick_text(sv) for sv in scorer_values}

            participants_rows = (
                await session.execute(
                    select(
                        UserTournament.tg_user_id,
                        UserTournament.bonus_winner,
                        UserTournament.bonus_scorer,
                        UserTournament.bonus_points,
                    )
                    .where(UserTournament.tournament_id == int(tournament.id))
                )
            ).all()

            picks_rows = (
                await session.execute(
                    select(
                        LongtermPrediction.tg_user_id,
                        LongtermPrediction.pick_type,
                        LongtermPrediction.pick_value,
                    ).where(LongtermPrediction.tournament_id == int(tournament.id))
                )
            ).all()

            picks_map: dict[int, dict[str, str]] = {}
            for uid, pick_type, pick_value in picks_rows:
                tgid = int(uid)
                if tgid not in picks_map:
                    picks_map[tgid] = {}
                picks_map[tgid][str(pick_type)] = str(pick_value or "")

            updated_count = 0
            changed_count = 0
            winner_awarded = 0
            scorer_awarded = 0

            for uid, old_w, old_s, old_total in participants_rows:
                tgid = int(uid)
                picks = picks_map.get(tgid, {})
                pick_winner = _normalize_pick_text(picks.get("winner"))
                pick_scorer = _normalize_pick_text(picks.get("scorer"))

                new_w = 5 if pick_winner and pick_winner == winner_norm else 0
                new_s = 5 if pick_scorer and pick_scorer in scorer_norms else 0
                new_total = new_w + new_s
                if new_w > 0:
                    winner_awarded += 1
                if new_s > 0:
                    scorer_awarded += 1

                ut = (
                    await session.execute(
                        select(UserTournament).where(
                            UserTournament.tg_user_id == tgid,
                            UserTournament.tournament_id == int(tournament.id),
                        )
                    )
                ).scalar_one_or_none()
                if ut is None:
                    continue

                if int(old_w or 0) != new_w or int(old_s or 0) != new_s or int(old_total or 0) != new_total:
                    changed_count += 1
                ut.bonus_winner = int(new_w)
                ut.bonus_scorer = int(new_s)
                ut.bonus_points = int(new_total)
                updated_count += 1

            await _set_setting(session, _longterm_actual_winner_key(int(tournament.id)), winner_value)
            await _set_setting(
                session,
                _longterm_actual_scorer_key(int(tournament.id)),
                json.dumps(scorer_values, ensure_ascii=False),
            )
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "winner": winner_value,
                "scorer": scorer_values,
                "updated_participants": int(updated_count),
                "changed_participants": int(changed_count),
                "winner_awarded": int(winner_awarded),
                "scorer_awarded": int(scorer_awarded),
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_longterm_set error")
        return web.json_response(
            {"ok": False, "error": "admin_longterm_set_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_longterm_reset(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = int(user.get("id"))

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, tg_user_id, requested_code=request.query.get("t"))
            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "longterm_not_enabled_for_tournament"}, status=400)

            await _set_setting(session, _longterm_actual_winner_key(int(tournament.id)), "")
            await _set_setting(session, _longterm_actual_scorer_key(int(tournament.id)), "")

            rows = (
                await session.execute(
                    select(UserTournament).where(UserTournament.tournament_id == int(tournament.id))
                )
            ).scalars().all()
            for row in rows:
                row.bonus_winner = 0
                row.bonus_scorer = 0
                row.bonus_points = 0

            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "reset_participants": int(len(rows)),
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_longterm_reset error")
        return web.json_response(
            {"ok": False, "error": "admin_longterm_reset_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def tournaments_list(request: web.Request) -> web.Response:
    auth_result = _extract_verified_user(request)
    if auth_result[0] is None:
        return auth_result[1]
    _payload, user = auth_result
    tg_user_id = user.get("id") if isinstance(user, dict) else None
    if not tg_user_id:
        return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

    async with SessionLocal() as session:
        tournaments = await _get_active_tournaments(session)
        selected = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
        await session.commit()
        selected_code = (selected.code or "").strip().upper()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "selected_tournament_code": selected.code,
                "items": [
                    {
                        "code": t.code,
                        "name": t.name,
                        "round_min": int(t.round_min),
                        "round_max": int(t.round_max),
                        "status": str(getattr(t, "status", "active") or "active"),
                        "visible_in_miniapp": int(getattr(t, "visible_in_miniapp", 1) or 0),
                        "join_open": int(getattr(t, "join_open", 1) or 0),
                        "predict_open": int(getattr(t, "predict_open", 1) or 0),
                        "sort_order": int(getattr(t, "sort_order", 100) or 100),
                        "selected": (t.code or "").strip().upper() == selected_code,
                    }
                    for t in tournaments
                ],
            }
        )


async def tournament_select(request: web.Request) -> web.Response:
    auth_result = _extract_verified_user(request)
    if auth_result[0] is None:
        return auth_result[1]
    _payload, user = auth_result
    tg_user_id = user.get("id") if isinstance(user, dict) else None
    if not tg_user_id:
        return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

    try:
        body = await request.json()
    except Exception:
        body = {}
    requested_code = str(body.get("tournament_code") or "").strip().upper()
    if not requested_code:
        return web.json_response({"ok": False, "error": "tournament_code_required"}, status=400)

    async with SessionLocal() as session:
        tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=requested_code)
        await session.commit()
        if (tournament.code or "").strip().upper() != requested_code:
            return web.json_response({"ok": False, "error": "tournament_not_available"}, status=404)
        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "selected_tournament_code": tournament.code,
                "selected_tournament_name": tournament.name,
            }
        )


async def admin_tournaments_current(request: web.Request) -> web.Response:
    """Список ВСЕХ турниров (в т.ч. уже скрытых из переключателя) — для админ-
    экрана управления видимостью. В отличие от tournaments_list (который берёт
    только активные и видимые турниры для самого переключателя), тут нужно
    видеть и то, что уже спрятано, чтобы можно было вернуть обратно."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]

        async with SessionLocal() as session:
            await _ensure_default_tournaments(session)
            rows = (
                await session.execute(
                    select(Tournament).order_by(
                        case((Tournament.sort_order.is_(None), 1), else_=0),
                        Tournament.sort_order.asc(),
                        Tournament.code.asc(),
                    )
                )
            ).scalars().all()
            await session.commit()

        # ELO_GLOBAL — служебная запись для рейтинга Битв 1x1, не реальный турнир,
        # не должна попадать в список для управления видимостью.
        rows = [t for t in rows if str(t.code) != GLOBAL_ELO_TOURNAMENT_CODE]

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "items": [
                    {
                        "code": t.code,
                        "name": t.name,
                        "status": str(getattr(t, "status", "active") or "active"),
                        "visible_in_miniapp": int(getattr(t, "visible_in_miniapp", 1) or 0),
                        "is_active": int(getattr(t, "is_active", 1) or 0),
                    }
                    for t in rows
                ],
            }
        )
    except Exception:
        logger.exception("miniapp admin_tournaments_current error")
        return web.json_response({"ok": False, "error": "admin_tournaments_current_failed"}, status=500)


async def admin_tournament_visibility_set(request: web.Request) -> web.Response:
    """Показать/скрыть турнир в переключателе наверху мини-аппа (поле
    Tournament.visible_in_miniapp). Ничего не удаляет и не архивирует —
    предсказания, очки, история турниров участников не затрагиваются, только
    видимость самого турнира в списке для выбора. Обратимо в любой момент."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]

        body = await request.json()
        code = str(body.get("code") or "").strip().upper()
        visible = bool(body.get("visible"))
        if not code:
            return web.json_response({"ok": False, "error": "code_required"}, status=400)

        async with SessionLocal() as session:
            tournament = (
                await session.execute(select(Tournament).where(Tournament.code == code))
            ).scalar_one_or_none()
            if tournament is None:
                return web.json_response({"ok": False, "error": "tournament_not_found"}, status=404)

            tournament.visible_in_miniapp = 1 if visible else 0
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "code": code,
                "visible_in_miniapp": 1 if visible else 0,
            }
        )
    except Exception:
        logger.exception("miniapp admin_tournament_visibility_set error")
        return web.json_response({"ok": False, "error": "admin_tournament_visibility_set_failed"}, status=500)


_TOURNAMENT_STATUS_CHOICES = {"active", "archived", "draft", "announce"}


async def admin_tournament_status_set(request: web.Request) -> web.Response:
    """Меняет Tournament.status (active/archived/draft/announce). Используется,
    например, чтобы пометить турнир как «Завершён» (status=archived), когда все
    матчи и доп.прогнозы уже отыграны. Архивный турнир автоматически скрывается
    из переключателя (см. _is_tournament_visible_in_miniapp), независимо от
    отдельного флага visible_in_miniapp. Прогнозы, очки и история участников не
    затрагиваются — обратимо в любой момент."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]

        body = await request.json()
        code = str(body.get("code") or "").strip().upper()
        status = str(body.get("status") or "").strip().lower()
        if not code:
            return web.json_response({"ok": False, "error": "code_required"}, status=400)
        if status not in _TOURNAMENT_STATUS_CHOICES:
            return web.json_response({"ok": False, "error": "invalid_status"}, status=400)

        async with SessionLocal() as session:
            tournament = (
                await session.execute(select(Tournament).where(Tournament.code == code))
            ).scalar_one_or_none()
            if tournament is None:
                return web.json_response({"ok": False, "error": "tournament_not_found"}, status=404)

            tournament.status = status
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "code": code,
                "status": status,
            }
        )
    except Exception:
        logger.exception("miniapp admin_tournament_status_set error")
        return web.json_response({"ok": False, "error": "admin_tournament_status_set_failed"}, status=500)


async def tournament_join(request: web.Request) -> web.Response:
    auth_result = _extract_verified_user(request)
    if auth_result[0] is None:
        return auth_result[1]
    _payload, user = auth_result
    tg_user_id = user.get("id") if isinstance(user, dict) else None
    if not tg_user_id:
        return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

    try:
        body = await request.json()
    except Exception:
        body = {}
    requested_code = str(body.get("tournament_code") or request.query.get("t") or "").strip().upper() or None

    first_name = str(user.get("first_name") or "").strip() if isinstance(user, dict) else ""
    last_name = str(user.get("last_name") or "").strip() if isinstance(user, dict) else ""
    username = str(user.get("username") or "").strip() if isinstance(user, dict) else ""
    display_name = " ".join(x for x in (first_name, last_name) if x).strip() or (f"@{username}" if username else None)

    # Имя для таблицы задаёт сам участник (2-24 символа) — как раньше было при вступлении через бота.
    requested_display_name_raw = str(body.get("display_name") or "")
    requested_display_name = " ".join(requested_display_name_raw.strip().split())
    if not (2 <= len(requested_display_name) <= 24):
        return web.json_response(
            {
                "ok": False,
                "error": "invalid_display_name",
                "reason": "Имя для таблицы должно быть длиной 2-24 символа.",
            },
            status=400,
        )
    display_name = requested_display_name

    async with SessionLocal() as session:
        await _upsert_user_from_webapp(session, user if isinstance(user, dict) else {})
        tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=requested_code)

        join_open = _is_tournament_join_open(tournament)
        if (tournament.code or "").strip().upper() == "RPL":
            # РПЛ управляется отдельным сезонным флагом набора (см. app/season_setup.py),
            # а не общим tournament.join_open — это гибкий переключатель "Открыть/закрыть набор".
            from app.season_setup import is_enrollment_open as _rpl_is_enrollment_open

            join_open = await _rpl_is_enrollment_open(session)

            # Самолечение: старая миграция когда-то форсированно держала эти флаги
            # выключенными — подчищаем на любом обращении к турниру RPL.
            if (
                int(getattr(tournament, "predict_open", 0) or 0) != 1
                or str(getattr(tournament, "status", "") or "").strip().lower() != "active"
            ):
                tournament.predict_open = 1
                tournament.status = "active"

        if not join_open:
            await session.commit()
            return web.json_response(
                {
                    "ok": False,
                    "error": "join_closed",
                    "reason": "Вступление в этот турнир сейчас закрыто.",
                    "tournament_code": tournament.code,
                    "tournament_name": tournament.name,
                },
                status=409,
            )
        created_new_join = False
        row = (
            await session.execute(
                select(UserTournament).where(
                    UserTournament.tournament_id == int(tournament.id),
                    UserTournament.tg_user_id == int(tg_user_id),
                )
            )
        ).scalar_one_or_none()
        if row is None:
            row = UserTournament(
                tournament_id=int(tournament.id),
                tg_user_id=int(tg_user_id),
                display_name=display_name,
            )
            session.add(row)
            created_new_join = True
        elif not (row.display_name or "").strip() and display_name:
            row.display_name = display_name
        await session.commit()
        if created_new_join and ADMIN_IDS:
            try:
                name = (
                    display_name
                    or (f"@{username}" if username else None)
                    or str(tg_user_id)
                )
                notify_text = (
                    "🆕 Новый участник вступил в турнир\n"
                    f"Турнир: {tournament.name} ({tournament.code})\n"
                    f"Участник: {name}\n"
                    f"ID: {int(tg_user_id)}"
                )
                bot = _get_notify_bot()
                for admin_id in ADMIN_IDS:
                    try:
                        await bot.send_message(chat_id=int(admin_id), text=notify_text)
                    except Exception:
                        logger.exception("tournament_join admin notify failed for admin_id=%s", admin_id)
            except Exception:
                logger.exception("tournament_join admin notify unexpected error")
    return web.json_response(
        {
            "ok": True,
            "trusted": True,
            "joined": True,
            "selected_tournament_code": tournament.code,
            "selected_tournament_name": tournament.name,
            "display_name": display_name,
        }
    )


async def _build_profile_achievements(
    session,
    tournament_id: int,
    tg_user_id: int,
    missed_matches: int,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    achievements: list[dict[str, Any]] = []
    tournament_code = (
        (
            await session.execute(
                select(Tournament.code).where(Tournament.id == int(tournament_id)).limit(1)
            )
        ).scalar_one_or_none()
        or ""
    )
    tournament_code = str(tournament_code).strip().upper()

    def _push(
        key: str,
        title: str,
        emoji: str,
        earned: bool,
        description: str,
        match_context: dict[str, Any] | None = None,
    ) -> None:
        achievements.append(
            {
                "key": key,
                "title": title,
                "emoji": emoji,
                "earned": bool(earned),
                "taken_by_other": False,
                "taken_by_name": None,
                "description": description,
                "match_context": match_context if earned else None,
            }
        )

    def _push_unique(
        key: str,
        title: str,
        emoji: str,
        holders: set[int],
        description: str,
        match_context_by_holder: dict[int, dict[str, Any]] | None = None,
    ) -> None:
        earned = int(tg_user_id) in holders
        _push(
            key=key,
            title=title,
            emoji=emoji,
            earned=earned,
            description=description,
            match_context=(match_context_by_holder or {}).get(int(tg_user_id)),
        )
        if holders and not earned:
            achievements[-1]["taken_by_other"] = True
            for holder_id in sorted(int(uid) for uid in holders):
                holder_name = participant_name_map.get(holder_id)
                if holder_name:
                    achievements[-1]["taken_by_name"] = holder_name
                    break

    participant_rows = (
        await session.execute(
            select(UserTournament.tg_user_id, UserTournament.display_name).where(
                UserTournament.tournament_id == int(tournament_id)
            )
        )
    ).all()
    participant_ids = [int(r[0]) for r in participant_rows if r[0] is not None]
    participant_name_map = {
        int(uid): str(display_name or f"ID {uid}").strip()
        for uid, display_name in participant_rows
        if uid is not None
    }

    closed_match_rows = (
        await session.execute(
            select(
                Match.id,
                Match.round_number,
                Match.home_team,
                Match.away_team,
                Match.home_score,
                Match.away_score,
                Match.kickoff_time,
            )
            .where(
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
                Match.home_score.is_not(None),
                Match.away_score.is_not(None),
            )
            .order_by(Match.kickoff_time.asc(), Match.id.asc())
        )
    ).all()
    closed_matches: list[dict[str, Any]] = [
        {
            "match_id": int(mid),
            "round_number": int(round_number or 0),
            "home_team": display_team_name(str(home_team or "")),
            "away_team": display_team_name(str(away_team or "")),
            "home_score": int(home_score or 0),
            "away_score": int(away_score or 0),
            "kickoff_time": kickoff_time,
        }
        for mid, round_number, home_team, away_team, home_score, away_score, kickoff_time in closed_match_rows
    ]
    closed_match_ids = [m["match_id"] for m in closed_matches]
    closed_match_map = {int(m["match_id"]): m for m in closed_matches}

    user_point_rows = (
        await session.execute(
            select(Point.match_id, Point.category, Point.points).where(
                Point.tg_user_id == int(tg_user_id),
                Point.match_id.in_(closed_match_ids) if closed_match_ids else false(),
            )
        )
    ).all()
    user_category_by_match = {int(mid): str(cat or "") for mid, cat, _pts in user_point_rows}
    user_points_by_match = {int(mid): int(pts or 0) for mid, _cat, pts in user_point_rows}

    prediction_context_rows = (
        await session.execute(
            select(
                Prediction.match_id,
                Prediction.tg_user_id,
                Prediction.pred_home,
                Prediction.pred_away,
            ).where(
                Prediction.match_id.in_(closed_match_ids) if closed_match_ids else false(),
            )
        )
    ).all()
    prediction_by_user_match: dict[tuple[int, int], tuple[int | None, int | None]] = {
        (int(mid), int(uid)): (
            int(pred_home) if pred_home is not None else None,
            int(pred_away) if pred_away is not None else None,
        )
        for mid, uid, pred_home, pred_away in prediction_context_rows
        if mid is not None and uid is not None
    }

    def _match_context_for(uid: int, match_id: int, points: int | None = None) -> dict[str, Any] | None:
        match = closed_match_map.get(int(match_id))
        if not match:
            return None
        pred_home, pred_away = prediction_by_user_match.get((int(match_id), int(uid)), (None, None))
        return {
            "match_id": int(match_id),
            "home_team": str(match.get("home_team") or ""),
            "away_team": str(match.get("away_team") or ""),
            "result": f"{int(match.get('home_score') or 0)}:{int(match.get('away_score') or 0)}",
            "prediction": f"{pred_home}:{pred_away}" if pred_home is not None and pred_away is not None else None,
            "points": int(points) if points is not None else int(user_points_by_match.get(int(match_id), 0)),
        }

    # no_miss_tour: количество туров без пропусков.
    round_totals_rows = (
        await session.execute(
            select(Match.round_number, func.count(Match.id))
            .where(
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
            )
            .group_by(Match.round_number)
        )
    ).all()
    user_round_pred_rows = (
        await session.execute(
            select(Match.round_number, func.count(Prediction.id))
            .select_from(Prediction)
            .join(Match, Match.id == Prediction.match_id)
            .where(
                Prediction.tg_user_id == int(tg_user_id),
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
            )
            .group_by(Match.round_number)
        )
    ).all()
    round_total_map = {int(r): int(c or 0) for r, c in round_totals_rows if r is not None}
    round_pred_map = {int(r): int(c or 0) for r, c in user_round_pred_rows if r is not None}
    round_closed_count_map: dict[int, int] = {}
    for m in closed_matches:
        rnd = int(m["round_number"] or 0)
        round_closed_count_map[rnd] = int(round_closed_count_map.get(rnd, 0)) + 1
    round_is_completed: dict[int, bool] = {
        int(rnd): int(total or 0) > 0 and int(round_closed_count_map.get(int(rnd), 0)) >= int(total or 0)
        for rnd, total in round_total_map.items()
    }
    sorted_rounds = sorted(round_total_map.keys())
    # Для ЧМ "Без пропусков" считаем только по групповому этапу (туры 1-3).
    if tournament_code == WC_TOURNAMENT_CODE:
        sorted_rounds = [rnd for rnd in sorted_rounds if int(rnd) in (1, 2, 3)]
    no_miss_round_count = 0
    for rnd in sorted_rounds:
        if not bool(round_is_completed.get(int(rnd), False)):
            continue
        total = int(round_total_map.get(rnd, 0))
        predicted = int(round_pred_map.get(rnd, 0))
        if total <= 0:
            continue
        if predicted >= total:
            no_miss_round_count += 1

    no_miss_specs = [
        (
            "no_miss_tour_streak_bronze",
            "Без пропусков",
            "🧱",
            bool(no_miss_round_count >= 1),
            "Проставил на все матчи в туре.",
        ),
        (
            "no_miss_tour_streak_silver",
            "Без пропусков",
            "🧱",
            bool(no_miss_round_count >= 2),
            "Проставил на все матчи в 2-х турах.",
        ),
        (
            "no_miss_tour_streak_gold",
            "Без пропусков",
            "🧱",
            bool(no_miss_round_count >= 3),
            "Проставил на все матчи в 3-х турах.",
        ),
    ]
    for key, title, emoji, earned, description in no_miss_specs:
        _push(
            key=key,
            title=title,
            emoji=emoji,
            earned=earned,
            description=description,
        )

    # scoring_match_streak: серия по хронологии kickoff.
    # Важно: считаем по полной сетке матчей турнира, а не только по рассчитанным.
    # Любой нерассчитанный или "нулевой" матч между двумя угаданными разрывает серию.
    all_match_rows = (
        await session.execute(
            select(Match.id, Match.kickoff_time)
            .where(
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
            )
            .order_by(Match.kickoff_time.asc(), Match.id.asc())
        )
    ).all()

    current_scoring_streak = 0
    max_scoring_match_streak = 0
    for mid_raw, _kickoff in all_match_rows:
        mid = int(mid_raw)
        # Матч без результата в points -> разрыв.
        if int(user_points_by_match.get(mid, 0)) > 0:
            current_scoring_streak += 1
            max_scoring_match_streak = max(max_scoring_match_streak, current_scoring_streak)
        else:
            current_scoring_streak = 0

    scoring_specs = [
        ("scoring_match_streak_bronze", "Серия с очками", "⚡", 3),
        ("scoring_match_streak_silver", "Серия с очками", "⚡", 5),
        ("scoring_match_streak_gold", "Серия с очками", "⚡", 10),
    ]
    for key, title, emoji, target in scoring_specs:
        _push(
            key=key,
            title=title,
            emoji=emoji,
            earned=int(max_scoring_match_streak) >= int(target),
            description=f"Набрать очки в {target} матчах подряд.",
        )

    # duel_wins_total: всего побед в завершённых дуэлях 1x1.
    duel_wins_total = int(
        (
            await session.execute(
                select(func.count(Duel.id))
                .where(
                    Duel.tournament_id == int(tournament_id),
                    Duel.status == "finished",
                    Duel.winner_tg_user_id == int(tg_user_id),
                )
            )
        ).scalar_one()
        or 0
    )
    duel_specs = [
        ("duel_wins_total_bronze", "Мастер дуэли", "⚔️", 5),
        ("duel_wins_total_silver", "Мастер дуэли", "⚔️", 10),
        ("duel_wins_total_gold", "Мастер дуэли", "⚔️", 20),
    ]
    for key, title, emoji, target in duel_specs:
        _push(
            key=key,
            title=title,
            emoji=emoji,
            earned=int(duel_wins_total) >= int(target),
            description=f"Выиграть {target} дуэлей 1х1.",
        )

    # first / last exact in tournament.
    first_exact_row = (
        await session.execute(
            select(Prediction.tg_user_id, Prediction.match_id, Point.points)
            .select_from(Prediction)
            .join(
                Point,
                (Point.match_id == Prediction.match_id) & (Point.tg_user_id == Prediction.tg_user_id),
            )
            .join(Match, Match.id == Prediction.match_id)
            .where(
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
                Point.category == "exact",
            )
            .order_by(
                Point.created_at.asc(),
                Match.kickoff_time.asc(),
                Prediction.created_at.asc(),
                Prediction.id.asc(),
            )
            .limit(1)
        )
    ).first()
    first_exact_holders = {int(first_exact_row[0])} if first_exact_row and first_exact_row[0] is not None else set()
    first_exact_context_by_holder: dict[int, dict[str, Any]] = {}
    if first_exact_row and first_exact_row[0] is not None and first_exact_row[1] is not None:
        ctx = _match_context_for(int(first_exact_row[0]), int(first_exact_row[1]), int(first_exact_row[2] or 0))
        if ctx:
            first_exact_context_by_holder[int(first_exact_row[0])] = ctx
    _push_unique(
        key="first_exact_tournament",
        title="Первый точный счёт в турнире",
        emoji="🎯",
        holders=first_exact_holders,
        description="Ты первый в турнире угадал точный счёт",
        match_context_by_holder=first_exact_context_by_holder,
    )

    last_exact_holders: set[int] = set()
    first_exact_by_user: dict[int, tuple[Any, Any, int, int, int]] = {}
    if participant_ids:
        exact_rows = (
            await session.execute(
                select(
                    Point.tg_user_id,
                    Point.match_id,
                    Point.points,
                    Point.created_at,
                    Prediction.created_at,
                    Prediction.id,
                )
                .select_from(Point)
                .join(
                    Prediction,
                    (Prediction.match_id == Point.match_id) & (Prediction.tg_user_id == Point.tg_user_id),
                )
                .join(Match, Match.id == Point.match_id)
                .where(
                    Match.tournament_id == int(tournament_id),
                    Match.is_placeholder == 0,
                    Point.category == "exact",
                    Point.tg_user_id.in_(participant_ids),
                )
                .order_by(
                    Point.tg_user_id.asc(),
                    Point.created_at.asc(),
                    Prediction.created_at.asc(),
                    Prediction.id.asc(),
                )
            )
        ).all()
        for uid, match_id, points, point_created_at, pred_created_at, pred_id in exact_rows:
            iuid = int(uid)
            if iuid not in first_exact_by_user:
                first_exact_by_user[iuid] = (
                    point_created_at,
                    pred_created_at,
                    int(pred_id or 0),
                    int(match_id or 0),
                    int(points or 0),
                )
        if all(int(uid) in first_exact_by_user for uid in participant_ids):
            latest_uid = max(
                participant_ids,
                key=lambda uid: (
                    first_exact_by_user[int(uid)][0],
                    first_exact_by_user[int(uid)][1],
                    first_exact_by_user[int(uid)][2],
                ),
            )
            last_exact_holders = {int(latest_uid)}
    last_exact_context_by_holder: dict[int, dict[str, Any]] = {}
    for holder_id in last_exact_holders:
        holder_info = first_exact_by_user.get(int(holder_id))
        if holder_info:
            ctx = _match_context_for(int(holder_id), int(holder_info[3]), int(holder_info[4]))
            if ctx:
                last_exact_context_by_holder[int(holder_id)] = ctx
    _push_unique(
        key="last_exact_tournament",
        title="Последний точный счёт в турнире",
        emoji="🕐",
        holders=last_exact_holders,
        description="Ты последним угадал точный счёт",
        match_context_by_holder=last_exact_context_by_holder,
    )

    # first_leader_after_round1: лидер(ы) таблицы после завершения 1-го тура.
    round1_is_completed = bool(round_is_completed.get(1, False))
    round1_match_ids = [int(m["match_id"]) for m in closed_matches if int(m["round_number"]) == 1]
    round1_leaders: set[int] = set()
    if participant_ids and round1_match_ids and round1_is_completed:
        round1_points_rows = (
            await session.execute(
                select(Point.tg_user_id, func.sum(Point.points))
                .where(Point.match_id.in_(round1_match_ids))
                .group_by(Point.tg_user_id)
            )
        ).all()
        round1_points_map = {int(uid): int(pts or 0) for uid, pts in round1_points_rows}
        values = [int(round1_points_map.get(int(uid), 0)) for uid in participant_ids]
        if values:
            max_points = max(values)
            round1_leaders = {int(uid) for uid in participant_ids if int(round1_points_map.get(int(uid), 0)) == int(max_points)}
    _push_unique(
        key="first_leader_after_round1",
        title="Лидер после 1 тура",
        emoji="👑",
        holders=round1_leaders,
        description="Борис Николаевич одобряет победу в первом туре. Наливай",
    )

    # first_101_points: первый(е), кто достиг 100+ очков за турнир.
    first_101_holders: set[int] = set()
    first_101_context_by_holder: dict[int, dict[str, Any]] = {}
    if participant_ids and closed_match_ids:
        all_points_rows = (
            await session.execute(
                select(Point.match_id, Point.tg_user_id, Point.points).where(Point.match_id.in_(closed_match_ids))
            )
        ).all()
        points_by_pair: dict[tuple[int, int], int] = {
            (int(mid), int(uid)): int(pts or 0) for mid, uid, pts in all_points_rows
        }
        pred_rows = (
            await session.execute(
                select(Prediction.match_id, Prediction.tg_user_id, Prediction.created_at, Prediction.id).where(
                    Prediction.match_id.in_(closed_match_ids),
                    Prediction.tg_user_id.in_(participant_ids),
                )
            )
        ).all()
        pred_order_map: dict[tuple[int, int], tuple[Any, int]] = {
            (int(mid), int(uid)): (created_at, int(pred_id or 0)) for mid, uid, created_at, pred_id in pred_rows
        }
        cumulative: dict[int, int] = {int(uid): 0 for uid in participant_ids}
        for mid in closed_match_ids:
            reached_now: list[int] = []
            for uid in participant_ids:
                prev = int(cumulative.get(int(uid), 0))
                cumulative[int(uid)] = int(cumulative.get(int(uid), 0)) + int(points_by_pair.get((int(mid), int(uid)), 0))
                now_val = int(cumulative.get(int(uid), 0))
                if prev < 100 <= now_val:
                    reached_now.append(int(uid))
            if reached_now:
                winner_uid = min(
                    reached_now,
                    key=lambda uid: (
                        pred_order_map.get((int(mid), int(uid)), (None, 10**18))[0] is None,
                        pred_order_map.get((int(mid), int(uid)), (None, 10**18))[0],
                        pred_order_map.get((int(mid), int(uid)), (None, 10**18))[1],
                    ),
                )
                first_101_holders = {int(winner_uid)}
                ctx = _match_context_for(
                    int(winner_uid),
                    int(mid),
                    int(points_by_pair.get((int(mid), int(winner_uid)), 0)),
                )
                if ctx:
                    ctx["total_after"] = int(cumulative.get(int(winner_uid), 0))
                    first_101_context_by_holder[int(winner_uid)] = ctx
                break
    _push_unique(
        key="first_101_points",
        title="Поздравляем с юбилеем!",
        emoji="💯",
        holders=first_101_holders,
        description="Ты первым набрал 100 очков. Или 101...",
        match_context_by_holder=first_101_context_by_holder,
    )

    # group_stage_winner_after_round3: лидер(ы) после завершения 3-го тура.
    round3_is_completed = bool(round_is_completed.get(3, False))
    round3_match_ids = [int(m["match_id"]) for m in closed_matches if int(m["round_number"]) <= 3]
    round3_leaders: set[int] = set()
    if participant_ids and round3_match_ids and round3_is_completed:
        round3_points_rows = (
            await session.execute(
                select(Point.tg_user_id, func.sum(Point.points))
                .where(Point.match_id.in_(round3_match_ids))
                .group_by(Point.tg_user_id)
            )
        ).all()
        round3_points_map = {int(uid): int(pts or 0) for uid, pts in round3_points_rows}
        values = [int(round3_points_map.get(int(uid), 0)) for uid in participant_ids]
        if values:
            max_points = max(values)
            round3_leaders = {int(uid) for uid in participant_ids if int(round3_points_map.get(int(uid), 0)) == int(max_points)}
    _push_unique(
        key="group_stage_winner_after_round3",
        title="Победитель группового этапа",
        emoji="🏆",
        holders=round3_leaders,
        description="Ты выиграл групповой этап. Тед Лассо гордится тобой",
    )

    # Секретные ачивки.
    high_scoring_exact_match_ids = [
        int(m["match_id"])
        for m in closed_matches
        if int(m["home_score"]) + int(m["away_score"]) >= 4
    ]
    high_scoring_exact_rows = (
        await session.execute(
            select(Point.tg_user_id, Point.match_id, Point.points)
            .where(
                Point.match_id.in_(high_scoring_exact_match_ids) if high_scoring_exact_match_ids else false(),
                Point.category == "exact",
            )
            .order_by(Point.created_at.asc(), Point.match_id.asc())
        )
    ).all()
    high_scoring_exact_holders: set[int] = set()
    high_scoring_exact_context_by_holder: dict[int, dict[str, Any]] = {}
    for uid, match_id, points in high_scoring_exact_rows:
        if uid is None or match_id is None:
            continue
        iuid = int(uid)
        high_scoring_exact_holders.add(iuid)
        if iuid not in high_scoring_exact_context_by_holder:
            ctx = _match_context_for(iuid, int(match_id), int(points or 0))
            if ctx:
                high_scoring_exact_context_by_holder[iuid] = ctx
    _push_unique(
        key="high_scoring_exact",
        title="Мастер многомяча",
        emoji="🔥",
        holders=high_scoring_exact_holders,
        description="Угадал точный счет в матче, где было забито 4+ гола",
        match_context_by_holder=high_scoring_exact_context_by_holder,
    )

    only_scorer_rows = (
        await session.execute(
            select(Point.match_id, Point.tg_user_id, Point.points).where(
                Point.match_id.in_(closed_match_ids) if closed_match_ids else false()
            )
        )
    ).all()
    only_scorer_by_match: dict[int, list[tuple[int, int]]] = {}
    for mid, uid, points in only_scorer_rows:
        if int(points or 0) <= 0:
            continue
        only_scorer_by_match.setdefault(int(mid), []).append((int(uid), int(points or 0)))
    only_scorer_holders = {
        int(entries[0][0])
        for entries in only_scorer_by_match.values()
        if len(entries) == 1
    }
    only_scorer_context_by_holder: dict[int, dict[str, Any]] = {}
    for match_id, entries in only_scorer_by_match.items():
        if len(entries) != 1:
            continue
        holder_id, holder_points = entries[0]
        if holder_id in only_scorer_context_by_holder:
            continue
        ctx = _match_context_for(holder_id, int(match_id), int(holder_points))
        if ctx:
            only_scorer_context_by_holder[holder_id] = ctx
    _push_unique(
        key="only_scorer_in_match",
        title="Единственный с очками",
        emoji="🧠",
        holders=only_scorer_holders,
        description="Ты набрал очки в матче, в котором остальные получили 0",
        match_context_by_holder=only_scorer_context_by_holder,
    )

    # Fergie-time hit: прогноз за 5 минут до старта, который принес очки.
    fergie_rows = (
        await session.execute(
            select(
                Prediction.tg_user_id,
                Prediction.match_id,
                Prediction.created_at,
                Prediction.updated_at,
                Match.kickoff_time,
                Point.points,
            )
            .select_from(Prediction)
            .join(
                Point,
                (Point.match_id == Prediction.match_id) & (Point.tg_user_id == Prediction.tg_user_id),
            )
            .join(Match, Match.id == Prediction.match_id)
            .where(
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
                Match.home_score.is_not(None),
                Match.away_score.is_not(None),
                Point.points > 0,
            )
            .order_by(Prediction.updated_at.desc(), Prediction.id.desc())
        )
    ).all()
    fergie_time_holders: set[int] = set()
    fergie_time_context_by_holder: dict[int, dict[str, Any]] = {}
    for uid, match_id, created_at, updated_at, kickoff_time, points in fergie_rows:
        if int(points or 0) <= 0:
            continue
        ref_time = updated_at or created_at
        if ref_time is None or kickoff_time is None:
            continue
        delta_sec = (kickoff_time - ref_time).total_seconds()
        if 0 <= delta_sec <= 5 * 60:
            holder_id = int(uid)
            fergie_time_holders.add(holder_id)
            if holder_id not in fergie_time_context_by_holder:
                ctx = _match_context_for(holder_id, int(match_id), int(points or 0))
                if ctx:
                    fergie_time_context_by_holder[holder_id] = ctx
    _push_unique(
        key="fergie_time_hit",
        title="Ферги тайм",
        emoji="⏱️",
        holders=fergie_time_holders,
        description="Ты сделал прогноз за 5 минут до начала матча и заработал очки",
        match_context_by_holder=fergie_time_context_by_holder,
    )

    progress_meta: dict[str, Any] = {
        "no_miss_tour_count": int(no_miss_round_count),
        "scoring_match_streak": int(max_scoring_match_streak),
        "duel_wins_total": int(duel_wins_total),
        "missed_matches": int(missed_matches),
    }
    return achievements, progress_meta


async def send_new_achievement_pushes(
    bot: Bot,
    session,
    *,
    tournament_id: int,
    tg_user_ids: list[int] | None = None,
) -> int:
    if not ACHIEVEMENTS_ENABLED:
        return 0
    if tournament_id <= 0:
        return 0

    tournament = (
        await session.execute(select(Tournament).where(Tournament.id == int(tournament_id)).limit(1))
    ).scalar_one_or_none()
    if tournament is None:
        return 0

    if tg_user_ids:
        target_user_ids = sorted({int(x) for x in tg_user_ids if int(x) > 0})
    else:
        participant_rows = (
            await session.execute(
                select(UserTournament.tg_user_id).where(UserTournament.tournament_id == int(tournament_id))
            )
        ).all()
        target_user_ids = sorted({int(r[0]) for r in participant_rows if r[0] is not None})

    if not target_user_ids:
        return 0

    now = _now_msk_naive()
    sent_total = 0
    for target_tg_user_id in target_user_ids:
        started_total_q = await session.execute(
            select(func.count(Match.id)).where(
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
                Match.kickoff_time <= now,
            )
        )
        started_total = int(started_total_q.scalar_one() or 0)

        pred_started_q = await session.execute(
            select(func.count(Prediction.id))
            .select_from(Prediction)
            .join(Match, Match.id == Prediction.match_id)
            .where(
                Prediction.tg_user_id == int(target_tg_user_id),
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
                Match.kickoff_time <= now,
            )
        )
        pred_started = int(pred_started_q.scalar_one() or 0)
        missed_matches = max(0, started_total - pred_started)

        achievements, _meta = await _build_profile_achievements(
            session=session,
            tournament_id=int(tournament_id),
            tg_user_id=int(target_tg_user_id),
            missed_matches=int(missed_matches),
        )
        earned_keys = [str(a.get("key") or "") for a in achievements if bool(a.get("earned")) and a.get("key")]
        if not earned_keys:
            continue

        for achievement_key in earned_keys:
            setting_key = _achievement_push_setting_key(int(tournament_id), int(target_tg_user_id), achievement_key)
            already_sent = (await _get_setting(session, setting_key) or "").strip() == "1"
            if already_sent:
                continue
            if not await should_send_notification(session, int(target_tg_user_id), "achievements"):
                continue

            sent = await _safe_send_achievement_push(
                bot,
                session,
                chat_id=int(target_tg_user_id),
                text=random.choice(ACHIEVEMENT_PUSH_TEXTS),
                reply_markup=_open_profile_keyboard((tournament.code or "").strip().upper()),
            )
            if sent:
                await _set_setting(session, setting_key, "1")
                sent_total += 1

    return sent_total


async def _build_profile_tournament_history(
    session,
    tg_user_id: int,
    current_tournament_id: int,
) -> list[dict[str, Any]]:
    history: list[dict[str, Any]] = []

    user_tournaments_rows = (
        await session.execute(
            select(UserTournament.tournament_id).where(UserTournament.tg_user_id == int(tg_user_id))
        )
    ).all()
    tournament_ids = [int(r[0]) for r in user_tournaments_rows if r[0] is not None]
    if not tournament_ids:
        return history

    for tid in tournament_ids:
        tournament = (
            await session.execute(select(Tournament).where(Tournament.id == int(tid)))
        ).scalar_one_or_none()
        if tournament is None:
            continue

        total_matches_q = await session.execute(
            select(func.count(Match.id)).where(
                Match.tournament_id == int(tid),
                Match.is_placeholder == 0,
            )
        )
        total_matches = int(total_matches_q.scalar_one() or 0)
        planned_total = int(getattr(tournament, "planned_matches_total", 0) or 0)
        if planned_total > 0:
            total_matches = planned_total
        if total_matches <= 0:
            continue

        played_matches_q = await session.execute(
            select(func.count(Match.id)).where(
                Match.tournament_id == int(tid),
                Match.is_placeholder == 0,
                Match.home_score.is_not(None),
                Match.away_score.is_not(None),
            )
        )
        played_matches = int(played_matches_q.scalar_one() or 0)

        # В историю попадают только полностью завершённые турниры. Раньше здесь
        # ещё безусловно пропускался турнир, если он совпадал с текущим выбранным
        # (current_tournament_id) — это было нужно, чтобы не показывать ещё идущий
        # турнир как "историю" самого себя. Но из-за этого полностью сыгранный ЧМ
        # навсегда прятался из истории у всех, кто просто не переключил вкладку
        # турнира на что-то другое после его окончания. Теперь единственное условие
        # показа — реальная завершённость (все матчи сыграны), а не то, что сейчас
        # выбрано в переключателе.
        if played_matches < total_matches:
            continue

        rows, participants = await _build_overall_table_rows(session, int(tid))
        my_row = next((r for r in rows if int(r.get("tg_user_id", 0)) == int(tg_user_id)), None)
        if my_row is None:
            continue

        history.append(
            {
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "place": int(my_row.get("place", 0)),
                "participants": int(participants or 0),
                "total_points": int(my_row.get("total", 0)),
                "exact": int(my_row.get("exact", 0)),
                "diff": int(my_row.get("diff", 0)),
                "outcome": int(my_row.get("outcome", 0)),
                "missed_matches": int(my_row.get("missed_matches", 0)),
                "hit_rate": float(my_row.get("hit_rate", 0.0)),
            }
        )

    history.sort(key=lambda x: str(x.get("tournament_name", "")), reverse=True)
    return history


async def profile(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None

        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()
            await _upsert_user_from_webapp(session, user if isinstance(user, dict) else {})
            await session.commit()

            target_user_raw = (request.query.get("target_user_id") or "").strip()
            target_tg_user_id = int(tg_user_id)
            if target_user_raw.isdigit():
                candidate = int(target_user_raw)
                if candidate > 0:
                    target_tg_user_id = candidate

            # Просмотр чужого профиля разрешаем только для участника выбранного турнира.
            if int(target_tg_user_id) != int(tg_user_id):
                target_participant = (
                    await session.execute(
                        select(UserTournament).where(
                            UserTournament.tg_user_id == int(target_tg_user_id),
                            UserTournament.tournament_id == int(tournament.id),
                        )
                    )
                ).scalar_one_or_none()
                if target_participant is None:
                    target_tg_user_id = int(tg_user_id)

            user_row = (
                await session.execute(
                    select(User).where(User.tg_user_id == int(target_tg_user_id))
                )
            ).scalar_one_or_none()

            if user_row is None:
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "joined": False,
                        "tournament_code": tournament.code,
                        "tournament_name": tournament.name,
                        "tg_user_id": int(target_tg_user_id),
                        "viewed_tg_user_id": int(target_tg_user_id),
                        "is_self_profile": int(target_tg_user_id) == int(tg_user_id),
                        "display_name": user.get("first_name") or user.get("username") or f"id:{target_tg_user_id}",
                        "photo_url": user.get("photo_url") if int(target_tg_user_id) == int(tg_user_id) else None,
                        "message": "Пользователь есть в Telegram, но ещё не вступил в турнир бота.",
                    }
                )

            user_tournament_row = (
                await session.execute(
                    select(UserTournament).where(
                        UserTournament.tg_user_id == int(target_tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).scalar_one_or_none()
            if user_tournament_row is None:
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "joined": False,
                        "tournament_code": tournament.code,
                        "tournament_name": tournament.name,
                        "tg_user_id": int(target_tg_user_id),
                        "viewed_tg_user_id": int(target_tg_user_id),
                        "is_self_profile": int(target_tg_user_id) == int(tg_user_id),
                        "display_name": user.get("first_name") or user.get("username") or f"id:{target_tg_user_id}",
                        "photo_url": user_row.custom_avatar_data
                        or user_row.photo_url
                        or (user.get("photo_url") if int(target_tg_user_id) == int(tg_user_id) else None),
                        "has_custom_avatar": bool(user_row.custom_avatar_data),
                        "message": f"Ты ещё не вступил в турнир «{tournament.name}».",
                    }
                )

            duel_elo_row = await ensure_duel_elo(session, int(tournament.id), int(target_tg_user_id))
            duel_rating = int(duel_elo_row.rating or 1000)

            stats_row = (
                await session.execute(
                    select(
                        func.count(Prediction.id).label("predictions_count"),
                        func.coalesce(
                            func.sum(
                                case(
                                    (
                                        (Match.home_score.is_not(None)) & (Match.away_score.is_not(None)),
                                        1,
                                    ),
                                    else_=0,
                                )
                            ),
                            0,
                        ).label("resolved_predictions_count"),
                        func.coalesce(func.sum(Point.points), 0).label("total_points"),
                        func.coalesce(func.sum(case((Point.category == "exact", 1), else_=0)), 0).label("exact_hits"),
                        func.coalesce(func.sum(case((Point.category == "diff", 1), else_=0)), 0).label("diff_hits"),
                        func.coalesce(func.sum(case((Point.category == "outcome", 1), else_=0)), 0).label("outcome_hits"),
                    )
                    .select_from(User)
                    .outerjoin(Prediction, Prediction.tg_user_id == User.tg_user_id)
                    .outerjoin(Match, Match.id == Prediction.match_id)
                    .outerjoin(
                        Point,
                        (Point.tg_user_id == User.tg_user_id) & (Point.match_id == Prediction.match_id),
                    )
                    .where(User.tg_user_id == int(target_tg_user_id))
                    .where(Match.tournament_id == int(tournament.id))
                )
            ).one()

            now = _now_msk_naive()
            started_total_q = await session.execute(
                select(func.count(Match.id)).where(
                    Match.tournament_id == int(tournament.id),
                    Match.is_placeholder == 0,
                    Match.kickoff_time <= now,
                )
            )
            started_total = int(started_total_q.scalar_one() or 0)

            pred_started_q = await session.execute(
                select(func.count(Prediction.id))
                .select_from(Prediction)
                .join(Match, Match.id == Prediction.match_id)
                .where(
                    Prediction.tg_user_id == int(target_tg_user_id),
                    Match.tournament_id == int(tournament.id),
                    Match.is_placeholder == 0,
                    Match.kickoff_time <= now,
                )
            )
            pred_started = int(pred_started_q.scalar_one() or 0)
            missed_matches = max(0, started_total - pred_started)

            total_matches_q = await session.execute(
                select(func.count(Match.id)).where(
                    Match.tournament_id == int(tournament.id),
                    Match.is_placeholder == 0,
                )
            )
            total_matches = int(total_matches_q.scalar_one() or 0)
            planned_total = int(getattr(tournament, "planned_matches_total", 0) or 0)
            if planned_total > 0:
                total_matches = planned_total

            played_matches_q = await session.execute(
                select(func.count(Match.id)).where(
                    Match.tournament_id == int(tournament.id),
                    Match.is_placeholder == 0,
                    Match.home_score.is_not(None),
                    Match.away_score.is_not(None),
                )
            )
            played_matches = int(played_matches_q.scalar_one() or 0)
            tournament_progress_pct = round((played_matches * 100.0 / total_matches), 1) if total_matches > 0 else 0.0

            league_row = (
                await session.execute(
                    select(
                        League.name.label("league_name"),
                        Stage.name.label("stage_name"),
                        Stage.round_min.label("round_min"),
                        Stage.round_max.label("round_max"),
                    )
                    .select_from(LeagueParticipant)
                    .join(League, League.id == LeagueParticipant.league_id)
                    .join(Stage, Stage.id == LeagueParticipant.stage_id)
                    .where(
                        LeagueParticipant.tg_user_id == int(target_tg_user_id),
                        LeagueParticipant.is_active == 1,
                        Stage.is_active == 1,
                    )
                    .order_by(LeagueParticipant.id.desc())
                    .limit(1)
                )
            ).one_or_none()

            # "Прогресс турнира" должен считаться по текущему этапу (осенний
            # 1-17 / весенний 18-30), а не по всему сезону разом — иначе после
            # старта весеннего этапа участник видел бы прогресс, "утяжелённый"
            # уже сыгранным осенним этапом. Если участник состоит в лиге с
            # активным этапом (round_min/round_max из Stage), пересчитываем
            # total/played/pct в границах этого этапа. Для ЧМ (нет League/Stage
            # членства) league_row всегда None — поведение не меняется.
            if league_row is not None and league_row.round_min is not None and league_row.round_max is not None:
                stage_round_min = int(league_row.round_min)
                stage_round_max = int(league_row.round_max)
                stage_total_matches_q = await session.execute(
                    select(func.count(Match.id)).where(
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                        Match.round_number >= stage_round_min,
                        Match.round_number <= stage_round_max,
                    )
                )
                stage_total_matches = int(stage_total_matches_q.scalar_one() or 0)
                if stage_total_matches > 0:
                    stage_played_matches_q = await session.execute(
                        select(func.count(Match.id)).where(
                            Match.tournament_id == int(tournament.id),
                            Match.is_placeholder == 0,
                            Match.round_number >= stage_round_min,
                            Match.round_number <= stage_round_max,
                            Match.home_score.is_not(None),
                            Match.away_score.is_not(None),
                        )
                    )
                    stage_played_matches = int(stage_played_matches_q.scalar_one() or 0)
                    total_matches = stage_total_matches
                    played_matches = stage_played_matches
                    tournament_progress_pct = round((played_matches * 100.0 / total_matches), 1)

            display_name = (
                user_tournament_row.display_name
                or user_row.display_name
                or user_row.full_name
                or (f"@{user_row.username}" if user_row.username else None)
                or f"id:{tg_user_id}"
            )

            predictions_count = int(stats_row.predictions_count or 0)
            resolved_predictions_count = int(stats_row.resolved_predictions_count or 0)
            exact_hits = int(stats_row.exact_hits or 0)
            diff_hits = int(stats_row.diff_hits or 0)
            outcome_hits = int(stats_row.outcome_hits or 0)
            hits_total = exact_hits + diff_hits + outcome_hits
            hit_rate = round((hits_total * 100.0 / resolved_predictions_count), 1) if resolved_predictions_count > 0 else 0.0
            tournament_code_upper = (tournament.code or "").strip().upper()
            achievements: list[dict[str, Any]] = []
            ach_meta: dict[str, Any] = {}
            achievements_earned = 0
            progress_candidates: list[dict[str, Any]] = []
            next_achievement = None

            if ACHIEVEMENTS_ENABLED and tournament_code_upper == WC_TOURNAMENT_CODE:
                achievements, ach_meta = await _build_profile_achievements(
                    session=session,
                    tournament_id=int(tournament.id),
                    tg_user_id=int(target_tg_user_id),
                    missed_matches=int(missed_matches),
                )
                achievements_earned = sum(1 for a in achievements if bool(a.get("earned")))

                def _add_progress_candidate(
                    *,
                    key: str,
                    title: str,
                    emoji: str,
                    current: int,
                    target: int,
                    positive_only: bool = True,
                ) -> None:
                    if current >= target:
                        return
                    if positive_only and current <= 0:
                        return
                    progress_candidates.append(
                        {
                            "key": key,
                            "title": title,
                            "emoji": emoji,
                            "current": int(current),
                            "target": int(target),
                            "left": int(target - current),
                        }
                    )

                _add_progress_candidate(
                    key="no_miss_tour_streak_bronze",
                    title="Без пропусков",
                    emoji="🧱",
                    current=int(ach_meta.get("no_miss_tour_count", 0)),
                    target=1,
                    positive_only=True,
                )
                _add_progress_candidate(
                    key="no_miss_tour_streak_silver",
                    title="Без пропусков",
                    emoji="🧱",
                    current=int(ach_meta.get("no_miss_tour_count", 0)),
                    target=2,
                    positive_only=True,
                )
                _add_progress_candidate(
                    key="no_miss_tour_streak_gold",
                    title="Без пропусков",
                    emoji="🧱",
                    current=int(ach_meta.get("no_miss_tour_count", 0)),
                    target=3,
                    positive_only=True,
                )
                _add_progress_candidate(
                    key="scoring_match_streak_bronze",
                    title="Серия с очками",
                    emoji="⚡",
                    current=int(ach_meta.get("scoring_match_streak", 0)),
                    target=3,
                    positive_only=True,
                )
                _add_progress_candidate(
                    key="scoring_match_streak_silver",
                    title="Серия с очками",
                    emoji="⚡",
                    current=int(ach_meta.get("scoring_match_streak", 0)),
                    target=5,
                    positive_only=True,
                )
                _add_progress_candidate(
                    key="scoring_match_streak_gold",
                    title="Серия с очками",
                    emoji="⚡",
                    current=int(ach_meta.get("scoring_match_streak", 0)),
                    target=10,
                    positive_only=True,
                )
                _add_progress_candidate(
                    key="duel_wins_total_bronze",
                    title="Мастер дуэли",
                    emoji="⚔️",
                    current=int(ach_meta.get("duel_wins_total", 0)),
                    target=5,
                    positive_only=False,
                )
                _add_progress_candidate(
                    key="duel_wins_total_silver",
                    title="Мастер дуэли",
                    emoji="⚔️",
                    current=int(ach_meta.get("duel_wins_total", 0)),
                    target=10,
                    positive_only=False,
                )
                _add_progress_candidate(
                    key="duel_wins_total_gold",
                    title="Мастер дуэли",
                    emoji="⚔️",
                    current=int(ach_meta.get("duel_wins_total", 0)),
                    target=20,
                    positive_only=False,
                )

                progress_candidates.sort(key=lambda x: (int(x["left"]), int(x["target"])))
                next_achievement = progress_candidates[0] if progress_candidates else None

            recent_form_rows = (
                await session.execute(
                    select(
                        Match.id,
                        Match.round_number,
                        Match.home_team,
                        Match.away_team,
                        Point.category,
                        Point.points,
                        Prediction.id.label("has_pred"),
                    )
                    .select_from(Match)
                    .outerjoin(
                        Prediction,
                        (Prediction.match_id == Match.id) & (Prediction.tg_user_id == int(target_tg_user_id)),
                    )
                    .outerjoin(
                        Point,
                        (Point.match_id == Match.id) & (Point.tg_user_id == int(target_tg_user_id)),
                    )
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                        Match.home_score.is_not(None),
                        Match.away_score.is_not(None),
                    )
                    .order_by(Match.kickoff_time.desc(), Match.id.desc())
                    .limit(5)
                )
            ).all()
            recent_form = []
            for _mid, round_number, home_team, away_team, category, pts, has_pred in recent_form_rows:
                if has_pred is None:
                    emoji = "⛔"
                    points_value = 0
                else:
                    emoji = _point_category_emoji(category, pts)
                    points_value = int(pts or 0)
                recent_form.append(
                    {
                        "round": int(round_number or 0),
                        "emoji": emoji,
                        "points": points_value,
                        "label": f"{display_team_name(home_team)} — {display_team_name(away_team)}",
                    }
                )

            # Статусы формы считаем по текущей "живой" серии от последнего завершённого матча.
            # Категории серии:
            # - fire: есть прогноз и очки > 0
            # - cold: есть прогноз, но очки == 0
            # - slow: прогноза нет
            form_streak_rows = (
                await session.execute(
                    select(
                        Match.id,
                        Point.points,
                        Prediction.id.label("has_pred"),
                    )
                    .select_from(Match)
                    .outerjoin(
                        Prediction,
                        (Prediction.match_id == Match.id) & (Prediction.tg_user_id == int(target_tg_user_id)),
                    )
                    .outerjoin(
                        Point,
                        (Point.match_id == Match.id) & (Point.tg_user_id == int(target_tg_user_id)),
                    )
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                        Match.home_score.is_not(None),
                        Match.away_score.is_not(None),
                    )
                    .order_by(Match.kickoff_time.desc(), Match.id.desc())
                )
            ).all()
            fire_streak = 0
            cold_streak = 0
            slow_streak = 0
            if form_streak_rows:
                first_has_pred = form_streak_rows[0].has_pred is not None
                first_points = int(form_streak_rows[0].points or 0) if first_has_pred else 0
                if not first_has_pred:
                    kind = "slow"
                elif first_points > 0:
                    kind = "fire"
                else:
                    kind = "cold"

                for _mid, pts, has_pred in form_streak_rows:
                    row_has_pred = has_pred is not None
                    row_points = int(pts or 0) if row_has_pred else 0
                    row_kind = "slow" if not row_has_pred else ("fire" if row_points > 0 else "cold")
                    if row_kind != kind:
                        break
                    if kind == "fire":
                        fire_streak += 1
                    elif kind == "cold":
                        cold_streak += 1
                    else:
                        slow_streak += 1

            form_statuses: list[str] = []
            if fire_streak >= 3:
                form_statuses.append("🔥 В огне")
            if cold_streak >= 3:
                form_statuses.append("❄️ Плохая форма")
            if slow_streak >= 3:
                form_statuses.append("⛔ Тормозишь")

            if (tournament.code or "").strip().upper() == DEFAULT_TOURNAMENT_CODE:
                table_rows, table_meta = await build_active_stage_league_table(int(target_tg_user_id))
                user_place = next(
                    (int(r.get("place", 0)) for r in table_rows if int(r.get("tg_user_id", 0)) == int(target_tg_user_id)),
                    None,
                ) if table_meta is not None else None
                participants = int(table_meta.participants) if table_meta is not None else 0
                rows_for_statuses = table_rows
            else:
                rows, participants = await _build_overall_table_rows(session, int(tournament.id))
                user_place = next((int(r["place"]) for r in rows if int(r["tg_user_id"]) == int(target_tg_user_id)), None)
                rows_for_statuses = rows

            table_has_results = played_matches > 0

            live_statuses: list[str] = []
            if table_has_results and user_place == 1:
                live_statuses.append("Лидер таблицы")

            def _best_status(field: str, label: str) -> None:
                if not rows_for_statuses:
                    return
                max_value = max(int(r.get(field, 0)) for r in rows_for_statuses)
                if max_value <= 0:
                    return
                my_row = next(
                    (r for r in rows_for_statuses if int(r.get("tg_user_id", 0)) == int(target_tg_user_id)),
                    None,
                )
                if my_row is None:
                    return
                if int(my_row.get(field, 0)) == int(max_value):
                    live_statuses.append(label)

            if table_has_results:
                _best_status("exact", "Лучший по 🎯 точным")
                _best_status("diff", "Лучший по 📏 разнице")
                _best_status("outcome", "Лучший по ✅ исходам")

            insights: list[str] = []

            def _add_insight(text: str) -> None:
                t = (text or "").strip()
                if not t:
                    return
                if t not in insights:
                    insights.append(t)

            if predictions_count == 0:
                _add_insight("Пока нет прогнозов. Поставь первый прогноз, чтобы запустить личную статистику.")
            elif resolved_predictions_count == 0:
                _add_insight("Прогнозы уже стоят. Ждём первые результаты матчей, чтобы посчитать форму и точность.")

            if resolved_predictions_count >= 4:
                if hit_rate >= 70.0:
                    _add_insight(f"Отличная точность: {hit_rate:.1f}%. Ты стабильно берёшь очки на дистанции.")
                elif hit_rate < 35.0:
                    _add_insight(f"Точность сейчас {hit_rate:.1f}%. Попробуй меньше рисковать с точным счётом.")

            if exact_hits >= 2:
                _add_insight(f"Точных счётов уже {exact_hits}. Это сильный буст по очкам в таблице.")
            if diff_hits >= 3:
                _add_insight(f"Угаданных разниц: {diff_hits}. Надёжная стратегия для стабильного набора.")
            if outcome_hits >= 3:
                _add_insight(f"Исходы заходят: {outcome_hits}. База работает, можно усиливать точными.")

            if started_total >= 3:
                if missed_matches == 0:
                    _add_insight("Пока без пропусков. Дисциплина даёт преимущество на длинной дистанции.")
                elif missed_matches >= 3:
                    _add_insight(f"Пропущено {missed_matches} матчей. Регулярные ставки могут быстро вернуть позиции.")
                else:
                    _add_insight(f"Есть пропуски ({missed_matches}). Закрывай туры полностью, чтобы не терять лёгкие очки.")

            if table_has_results and participants > 1 and user_place is not None:
                if user_place == 1:
                    _add_insight("Ты лидер таблицы. Удержать первое место обычно сложнее, чем взять его.")
                elif user_place <= 3:
                    _add_insight(f"Ты в топ-{user_place}. Один удачный тур может поднять на первое место.")
                else:
                    _add_insight(f"Текущее место: {user_place}/{participants}. Впереди ещё много очков в матче-апах.")

            if fire_streak >= 3:
                _add_insight(f"Серия с очками: {fire_streak}. Ты в хорошем темпе.")
            if cold_streak >= 3:
                _add_insight(f"Серия без очков: {cold_streak}. Можно выправить форму на следующем блоке матчей.")
            if slow_streak >= 3:
                _add_insight(f"Без прогнозов подряд: {slow_streak} матчей. Вернись в ритм, чтобы не выпадать из гонки.")

            if next_achievement is not None and int(next_achievement.get("left") or 0) <= 2:
                _add_insight(
                    f"До ачивки «{next_achievement.get('title', '')}» осталось {int(next_achievement.get('left') or 0)}."
                )

            if tournament_progress_pct <= 10.0 and predictions_count > 0:
                _add_insight("Турнир только начинается. Ранний отрыв легко создать за счёт дисциплины.")
            elif tournament_progress_pct >= 80.0:
                _add_insight("Финиш турнира близко. Сейчас особенно важен каждый матч.")

            if not insights:
                _add_insight("Поставь прогноз на ближайший матч — и здесь появятся персональные инсайты.")

            tournament_history = await _build_profile_tournament_history(
                session=session,
                tg_user_id=int(target_tg_user_id),
                current_tournament_id=int(tournament.id),
            )
            legacy_trophies = _legacy_trophies_for_username(user_row.username)

            return web.json_response(
                {
                    "ok": True,
                    "trusted": True,
                    "joined": True,
                    "tournament_code": tournament.code,
                    "tournament_name": tournament.name,
                    "tg_user_id": int(target_tg_user_id),
                    "viewed_tg_user_id": int(target_tg_user_id),
                    "is_self_profile": int(target_tg_user_id) == int(tg_user_id),
                    "display_name": display_name,
                    "username": user_row.username,
                    "photo_url": user_row.custom_avatar_data
                    or user_row.photo_url
                    or (user.get("photo_url") if int(target_tg_user_id) == int(tg_user_id) else None),
                    "has_custom_avatar": bool(user_row.custom_avatar_data),
                    "predictions_count": predictions_count,
                    "total_points": int(stats_row.total_points or 0) + int(user_tournament_row.bonus_points or 0),
                    "exact_hits": exact_hits,
                    "diff_hits": diff_hits,
                    "outcome_hits": outcome_hits,
                    "hit_rate": hit_rate,
                    "missed_matches": int(missed_matches),
                    "duel_rating": int(duel_rating),
                    "place": user_place,
                    "participants": int(participants),
                    "played_matches": played_matches,
                    "total_matches": total_matches,
                    "tournament_progress_pct": tournament_progress_pct,
                    "achievements": achievements,
                    "achievements_earned": int(achievements_earned),
                    "achievements_total": int(len(achievements)),
                    "achievement_progress": {
                        "no_miss_tour_streak": int(ach_meta.get("no_miss_tour_count", 0)),
                        "scoring_match_streak": int(ach_meta.get("scoring_match_streak", 0)),
                        "duel_wins_total": int(ach_meta.get("duel_wins_total", 0)),
                    },
                    "next_achievement": next_achievement,
                    "insights": insights,
                    "recent_form": recent_form,
                    "live_statuses": live_statuses,
                    "form_statuses": form_statuses,
                    "tournament_history": tournament_history,
                    "legacy_trophies": legacy_trophies,
                    "league_name": league_row.league_name if league_row else None,
                    "stage_name": league_row.stage_name if league_row else None,
                    "stage_round_min": int(league_row.round_min) if league_row and league_row.round_min is not None else None,
                    "stage_round_max": int(league_row.round_max) if league_row and league_row.round_max is not None else None,
                }
            )
    except Exception as e:
        logger.exception("miniapp profile error")
        return web.json_response(
            {
                "ok": False,
                "error": "profile_query_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


# Максимальный размер кастомной аватарки после декодирования base64 — держим
# небольшим, т.к. хранится прямо в БД (нет внешнего файлового хранилища).
# Фронтенд перед отправкой уменьшает фото через canvas, так что обычно это
# в разы меньше лимита; серверная проверка — просто защита от больших payload.
_AVATAR_MAX_DECODED_BYTES = 350 * 1024


async def avatar_image(request: web.Request) -> web.StreamResponse:
    """Отдаёт маленький аватар участника по tg_user_id — используется для
    круглых аватарок в таблице (не только в своём профиле). Без авторизации:
    фото профиля участника видно другим участникам того же турнира и так
    (имя, статистика), это не приватные данные.

    Приоритет: своя загруженная аватарка (custom_avatar_data, хранится в БД
    как data URL) -> фото из Telegram (photo_url, обычная ссылка на CDN,
    отдаём редиректом, не проксируем) -> 404, если ни того ни другого нет."""
    try:
        try:
            tg_user_id = int(request.match_info.get("tg_user_id", ""))
        except Exception:
            return web.Response(status=404)

        async with SessionLocal() as session:
            user_row = (
                await session.execute(select(User).where(User.tg_user_id == tg_user_id))
            ).scalar_one_or_none()
            if user_row is None:
                return web.Response(status=404)

            avatar_data = user_row.custom_avatar_data
            if avatar_data and avatar_data.startswith("data:image/") and ";base64," in avatar_data:
                header, b64_part = avatar_data.split(";base64,", 1)
                mime = header[len("data:"):] or "image/jpeg"
                try:
                    raw = base64.b64decode(b64_part, validate=True)
                except Exception:
                    raw = None
                if raw:
                    return web.Response(
                        body=raw,
                        content_type=mime,
                        headers={"Cache-Control": "public, max-age=300"},
                    )

            if user_row.photo_url:
                return web.HTTPFound(location=user_row.photo_url)

            return web.Response(status=404)
    except Exception:
        logger.exception("miniapp avatar_image error")
        return web.Response(status=500)


def _validate_display_name(raw: str) -> tuple[str | None, str | None]:
    """Общая валидация ника участника (та же логика, что и при вступлении
    в турнир): 2-24 символа после схлопывания лишних пробелов."""
    normalized = " ".join(str(raw or "").strip().split())
    if not (2 <= len(normalized) <= 24):
        return None, "Имя для таблицы должно быть длиной 2-24 символа."
    return normalized, None


async def profile_avatar_set(request: web.Request) -> web.Response:
    """Загрузка/удаление кастомной аватарки профиля (см. User.custom_avatar_data).
    Своя, а не из Telegram — хранится прямо в БД как data URL, без внешнего
    файлового хранилища (диск Render не персистентный между деплоями)."""
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        try:
            body = await request.json()
        except Exception:
            body = {}

        avatar_data_raw = body.get("avatar_data")

        async with SessionLocal() as session:
            await _upsert_user_from_webapp(session, user if isinstance(user, dict) else {})
            user_row = (
                await session.execute(select(User).where(User.tg_user_id == int(tg_user_id)))
            ).scalar_one_or_none()
            if user_row is None:
                return web.json_response({"ok": False, "error": "user_not_found"}, status=404)

            if avatar_data_raw is None or avatar_data_raw == "":
                # Сброс на фото из Telegram.
                user_row.custom_avatar_data = None
                await session.commit()
                return web.json_response(
                    {
                        "ok": True,
                        "photo_url": user_row.photo_url or user.get("photo_url"),
                        "has_custom_avatar": False,
                    }
                )

            avatar_data = str(avatar_data_raw)
            if not avatar_data.startswith("data:image/") or ";base64," not in avatar_data:
                return web.json_response(
                    {"ok": False, "error": "invalid_avatar_format", "reason": "Ожидается изображение (data URL)."},
                    status=400,
                )
            b64_part = avatar_data.split(";base64,", 1)[1]
            try:
                decoded = base64.b64decode(b64_part, validate=True)
            except Exception:
                return web.json_response(
                    {"ok": False, "error": "invalid_avatar_data", "reason": "Не удалось декодировать изображение."},
                    status=400,
                )
            if len(decoded) > _AVATAR_MAX_DECODED_BYTES:
                return web.json_response(
                    {
                        "ok": False,
                        "error": "avatar_too_large",
                        "reason": f"Изображение слишком большое (максимум {_AVATAR_MAX_DECODED_BYTES // 1024} КБ).",
                    },
                    status=400,
                )

            user_row.custom_avatar_data = avatar_data
            await session.commit()
            return web.json_response({"ok": True, "photo_url": avatar_data, "has_custom_avatar": True})
    except Exception as e:
        logger.exception("miniapp profile_avatar_set error")
        return web.json_response({"ok": False, "error": "avatar_set_failed", "reason": str(e)}, status=500)


async def profile_display_name_set(request: web.Request) -> web.Response:
    """Смена ника из Профиля — обновляет и общий User.display_name, и ник во
    всех уже присоединённых турнирах (UserTournament.display_name), чтобы имя
    сразу поменялось везде (таблица, дуэли и т.д.), а не только для новых."""
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        try:
            body = await request.json()
        except Exception:
            body = {}

        normalized_name, error_reason = _validate_display_name(body.get("display_name"))
        if normalized_name is None:
            return web.json_response(
                {"ok": False, "error": "invalid_display_name", "reason": error_reason}, status=400
            )

        async with SessionLocal() as session:
            await _upsert_user_from_webapp(session, user if isinstance(user, dict) else {})
            user_row = (
                await session.execute(select(User).where(User.tg_user_id == int(tg_user_id)))
            ).scalar_one_or_none()
            if user_row is None:
                return web.json_response({"ok": False, "error": "user_not_found"}, status=404)

            user_row.display_name = normalized_name

            user_tournament_rows = (
                await session.execute(
                    select(UserTournament).where(UserTournament.tg_user_id == int(tg_user_id))
                )
            ).scalars().all()
            for row in user_tournament_rows:
                row.display_name = normalized_name

            await session.commit()
            return web.json_response({"ok": True, "display_name": normalized_name})
    except Exception as e:
        logger.exception("miniapp profile_display_name_set error")
        return web.json_response({"ok": False, "error": "display_name_set_failed", "reason": str(e)}, status=500)


def _point_category_emoji(category: str | None, points: int | None) -> str:
    cat = (category or "").strip().lower()
    if cat == "exact":
        return "🎯"
    if cat == "diff":
        return "📏"
    if cat == "outcome":
        return "✅"
    if int(points or 0) <= 0:
        return "❌"
    return "❌"


# --- "Прогноз от ИИ": счёт на основе букмекерских коэффициентов -------------
# Никакой LLM тут нет и не нужна — коэффициенты 1X2 переводятся в вероятности
# исхода, под них подбирается независимая пуассоновская модель (λ_home, λ_away),
# и берётся самый вероятный счёт по этой модели. Чистая статистика.

_POISSON_LAMBDA_GRID = [round(0.2 + 0.1 * i, 2) for i in range(35)]  # 0.2 .. 3.6
_POISSON_MAX_GOALS_FIT = 8
_POISSON_MAX_GOALS_SCORE = 6


def _poisson_pmf(k: int, lam: float) -> float:
    if lam <= 0:
        return 1.0 if k == 0 else 0.0
    return math.exp(-lam) * (lam ** k) / math.factorial(k)


def _outcome_probs_from_lambdas(pmf_home: list[float], pmf_away: list[float]) -> tuple[float, float, float]:
    p_home = p_draw = p_away = 0.0
    for i, pi in enumerate(pmf_home):
        if pi < 1e-9:
            continue
        for j, pj in enumerate(pmf_away):
            p = pi * pj
            if i > j:
                p_home += p
            elif i == j:
                p_draw += p
            else:
                p_away += p
    return p_home, p_draw, p_away


def _fit_lambdas_to_odds(target_home: float, target_draw: float, target_away: float) -> tuple[float, float]:
    """Подбирает (λ_home, λ_away) независимой пуассоновской модели так, чтобы
    получившиеся из неё вероятности П1/Х/П2 были максимально близки к тем,
    что подразумевают букмекерские коэффициенты (после снятия маржи)."""
    pmf_cache = {
        lam: [_poisson_pmf(k, lam) for k in range(_POISSON_MAX_GOALS_FIT + 1)] for lam in _POISSON_LAMBDA_GRID
    }
    best = (1.3, 1.1)
    best_err = float("inf")
    for lam_home in _POISSON_LAMBDA_GRID:
        pmf_home = pmf_cache[lam_home]
        for lam_away in _POISSON_LAMBDA_GRID:
            pmf_away = pmf_cache[lam_away]
            p_home, p_draw, p_away = _outcome_probs_from_lambdas(pmf_home, pmf_away)
            err = (p_home - target_home) ** 2 + (p_draw - target_draw) ** 2 + (p_away - target_away) ** 2
            if err < best_err:
                best_err = err
                best = (lam_home, lam_away)
    return best


def _most_likely_score(lam_home: float, lam_away: float) -> tuple[int, int]:
    best_score = (0, 0)
    best_p = -1.0
    for i in range(_POISSON_MAX_GOALS_SCORE + 1):
        pi = _poisson_pmf(i, lam_home)
        for j in range(_POISSON_MAX_GOALS_SCORE + 1):
            p = pi * _poisson_pmf(j, lam_away)
            if p > best_p:
                best_p = p
                best_score = (i, j)
    return best_score


def _score_from_odds(home_odd: Any, draw_odd: Any, away_odd: Any) -> tuple[int, int] | None:
    """Из строковых коэффициентов 1X2 в наиболее вероятный счёт по Пуассону.
    Возвращает None, если каких-то коэффициентов не хватает или они некорректны."""
    try:
        h = float(home_odd)
        d = float(draw_odd)
        a = float(away_odd)
    except (TypeError, ValueError):
        return None
    if h <= 1.0 or d <= 1.0 or a <= 1.0:
        return None
    inv_h, inv_d, inv_a = 1.0 / h, 1.0 / d, 1.0 / a
    overround = inv_h + inv_d + inv_a
    if overround <= 0:
        return None
    p_home, p_draw, p_away = inv_h / overround, inv_d / overround, inv_a / overround
    lam_home, lam_away = _fit_lambdas_to_odds(p_home, p_draw, p_away)
    return _most_likely_score(lam_home, lam_away)


def _score_from_percent(home_pct: Any, draw_pct: Any, away_pct: Any) -> tuple[int, int] | None:
    """То же самое, но источник вероятностей — не букмекерские коэффициенты
    (для РПЛ они у API-Football не покрыты ни в одном сезоне, проверено через
    /leagues coverage), а собственный алгоритмический прогноз поставщика данных
    (fetch_predictions, эндпоинт /predictions) — там coverage для РПЛ есть даже
    в текущем сезоне. Проценты уже сами по себе вероятности, снимать маржу
    букмекера не нужно — только нормализовать, если сумма не ровно 100."""
    try:
        h = float(home_pct)
        d = float(draw_pct)
        a = float(away_pct)
    except (TypeError, ValueError):
        return None
    total = h + d + a
    if total <= 0:
        return None
    p_home, p_draw, p_away = h / total, d / total, a / total
    lam_home, lam_away = _fit_lambdas_to_odds(p_home, p_draw, p_away)
    return _most_likely_score(lam_home, lam_away)


_STRENGTH_HIST_WEIGHT = 1.0
_STRENGTH_CURRENT_WEIGHT = 2.5
_STRENGTH_SHRINK_MATCHES = 8.0


async def _compute_team_strengths(
    session,
) -> tuple[dict[str, dict[str, float]], float, float] | None:
    """Считает силу атаки/обороны команд РПЛ по накопленным результатам —
    прошлые сезоны (HistoricalResult, разовый бэкфилл из API-Football) + текущий
    сезон (Match, из нашей же синхронизации), с более высоким весом за текущий
    сезон (свежая форма важнее старой). Это упрощённая классическая Пуассон-модель
    (attack/defense — отношение среднего числа голов команды к среднему по лиге)
    с "усадкой" (shrinkage) к 1.0 для команд с малой историей — новички лиги не
    получают шальные оценки на 1-2 матчах. Возвращает (strengths, avg_home_goals,
    avg_away_goals) или None, если данных вообще нет (бэкфилл ещё не запускали
    и текущий сезон пуст)."""
    rows: list[tuple[str, str, int, int, float]] = []

    hist_q = await session.execute(
        select(
            HistoricalResult.home_team,
            HistoricalResult.away_team,
            HistoricalResult.home_score,
            HistoricalResult.away_score,
        ).where(HistoricalResult.tournament_code == "RPL")
    )
    for home_team, away_team, home_score, away_score in hist_q.all():
        rows.append((str(home_team), str(away_team), int(home_score), int(away_score), _STRENGTH_HIST_WEIGHT))

    rpl_q = await session.execute(select(Tournament).where(Tournament.code == "RPL"))
    rpl = rpl_q.scalar_one_or_none()
    if rpl is not None:
        from app.season_setup import get_active_season

        season = await get_active_season(session)
        season_filter = [Match.season_id == int(season.id)] if season is not None else []
        current_q = await session.execute(
            select(Match.home_team, Match.away_team, Match.home_score, Match.away_score).where(
                Match.tournament_id == int(rpl.id),
                Match.is_placeholder == 0,
                Match.home_score.is_not(None),
                Match.away_score.is_not(None),
                *season_filter,
            )
        )
        for home_team, away_team, home_score, away_score in current_q.all():
            rows.append((str(home_team), str(away_team), int(home_score), int(away_score), _STRENGTH_CURRENT_WEIGHT))

    if not rows:
        return None

    total_home_goals_w = 0.0
    total_away_goals_w = 0.0
    total_w = 0.0
    scored_w: dict[str, float] = {}
    conceded_w: dict[str, float] = {}
    played_w: dict[str, float] = {}

    for home_team, away_team, home_score, away_score, w in rows:
        total_home_goals_w += home_score * w
        total_away_goals_w += away_score * w
        total_w += w
        scored_w[home_team] = scored_w.get(home_team, 0.0) + home_score * w
        scored_w[away_team] = scored_w.get(away_team, 0.0) + away_score * w
        conceded_w[home_team] = conceded_w.get(home_team, 0.0) + away_score * w
        conceded_w[away_team] = conceded_w.get(away_team, 0.0) + home_score * w
        played_w[home_team] = played_w.get(home_team, 0.0) + w
        played_w[away_team] = played_w.get(away_team, 0.0) + w

    if total_w <= 0:
        return None

    avg_home_goals = total_home_goals_w / total_w
    avg_away_goals = total_away_goals_w / total_w
    league_avg_goals = (avg_home_goals + avg_away_goals) / 2.0
    if league_avg_goals <= 0:
        return None

    strengths: dict[str, dict[str, float]] = {}
    for team, pw in played_w.items():
        raw_attack = (scored_w.get(team, 0.0) / pw) / league_avg_goals if pw > 0 else 1.0
        raw_defense = (conceded_w.get(team, 0.0) / pw) / league_avg_goals if pw > 0 else 1.0
        k = _STRENGTH_SHRINK_MATCHES
        attack = (raw_attack * pw + 1.0 * k) / (pw + k)
        defense = (raw_defense * pw + 1.0 * k) / (pw + k)
        strengths[team] = {"attack": attack, "defense": defense, "played_w": pw}

    return strengths, avg_home_goals, avg_away_goals


def _lambda_for_fixture(
    home_team: str,
    away_team: str,
    strengths: dict[str, dict[str, float]],
    avg_home_goals: float,
    avg_away_goals: float,
) -> tuple[float, float]:
    """Ожидаемые голы (λ) хозяев/гостей для конкретной пары команд. Команды,
    которых вообще нет в наших данных (совсем новые/без истории), получают
    среднюю по лиге силу (attack=defense=1.0) — нейтральная оценка."""
    home = strengths.get(home_team) or {"attack": 1.0, "defense": 1.0}
    away = strengths.get(away_team) or {"attack": 1.0, "defense": 1.0}
    lam_home = avg_home_goals * home["attack"] * away["defense"]
    lam_away = avg_away_goals * away["attack"] * home["defense"]
    return max(lam_home, 0.05), max(lam_away, 0.05)


def _score_and_probs_from_lambdas(
    lam_home: float, lam_away: float
) -> tuple[tuple[int, int], tuple[float, float, float]]:
    pmf_home = [_poisson_pmf(k, lam_home) for k in range(_POISSON_MAX_GOALS_FIT + 1)]
    pmf_away = [_poisson_pmf(k, lam_away) for k in range(_POISSON_MAX_GOALS_FIT + 1)]
    probs = _outcome_probs_from_lambdas(pmf_home, pmf_away)
    score = _most_likely_score(lam_home, lam_away)
    return score, probs


async def _crowd_stats_for_matches(session, tournament_id: int, match_ids: list[int]) -> dict[int, dict[str, int]]:
    """
    Возвращает агрегированную статистику по прогнозам комьюнити:
    total/home/draw/away в процентах (0-100) + total count.
    Учитываем только активных участников выбранного турнира.
    """
    if not match_ids:
        return {}

    rows = (
        await session.execute(
            select(
                Prediction.match_id.label("match_id"),
                func.count(Prediction.id).label("total_cnt"),
                func.sum(case((Prediction.pred_home > Prediction.pred_away, 1), else_=0)).label("home_cnt"),
                func.sum(case((Prediction.pred_home == Prediction.pred_away, 1), else_=0)).label("draw_cnt"),
                func.sum(case((Prediction.pred_home < Prediction.pred_away, 1), else_=0)).label("away_cnt"),
            )
            .select_from(Prediction)
            .join(
                UserTournament,
                (UserTournament.tg_user_id == Prediction.tg_user_id)
                & (UserTournament.tournament_id == int(tournament_id)),
            )
            .where(Prediction.match_id.in_(match_ids))
            .group_by(Prediction.match_id)
        )
    ).all()

    out: dict[int, dict[str, int]] = {}
    for r in rows:
        total = int(r.total_cnt or 0)
        if total <= 0:
            continue
        home = int(r.home_cnt or 0)
        draw = int(r.draw_cnt or 0)
        away = int(r.away_cnt or 0)
        out[int(r.match_id)] = {
            "crowd_count": total,
            "crowd_home_pct": int(round((home * 100.0) / total)),
            "crowd_draw_pct": int(round((draw * 100.0) / total)),
            "crowd_away_pct": int(round((away * 100.0) / total)),
        }
    return out
    return "✅"


async def _build_overall_table_rows(
    session,
    tournament_id: int,
    round_number: int | None = None,
) -> tuple[list[dict[str, Any]], int]:
    participants_q = await session.execute(
        select(func.count(func.distinct(UserTournament.tg_user_id)))
        .select_from(UserTournament)
        .where(UserTournament.tournament_id == int(tournament_id))
    )
    participants = int(participants_q.scalar_one() or 0)

    round_filter = [Match.tournament_id == int(tournament_id)]
    if round_number is not None:
        round_filter.append(Match.round_number == int(round_number))

    points_subq = (
        select(
            Point.tg_user_id.label("tg_user_id"),
            Point.points.label("points"),
            Point.category.label("category"),
        )
        .join(Match, Match.id == Point.match_id)
        .where(*round_filter)
        .subquery()
    )
    pred_total_subq = (
        select(
            Prediction.tg_user_id.label("tg_user_id"),
            func.count(Prediction.id).label("pred_total"),
        )
        .select_from(Prediction)
        .join(Match, Match.id == Prediction.match_id)
        .where(*round_filter)
        .group_by(Prediction.tg_user_id)
        .subquery()
    )
    now = datetime.utcnow()
    started_total_q = await session.execute(
        select(func.count(Match.id)).where(
            *round_filter,
            Match.kickoff_time <= now,
        )
    )
    started_total = int(started_total_q.scalar_one() or 0)
    pred_started_subq = (
        select(
            Prediction.tg_user_id.label("tg_user_id"),
            func.count(Prediction.id).label("pred_started"),
        )
        .select_from(Prediction)
        .join(Match, Match.id == Prediction.match_id)
        .where(
            *round_filter,
            Match.kickoff_time <= now,
        )
        .group_by(Prediction.tg_user_id)
        .subquery()
    )

    q = await session.execute(
        select(
            User.tg_user_id,
            UserTournament.display_name,
            User.display_name,
            User.username,
            User.full_name,
            UserTournament.bonus_points,
            func.coalesce(func.sum(points_subq.c.points), 0).label("total"),
            func.coalesce(func.sum(case((points_subq.c.category == "exact", 1), else_=0)), 0).label("exact"),
            func.coalesce(func.sum(case((points_subq.c.category == "diff", 1), else_=0)), 0).label("diff"),
            func.coalesce(func.sum(case((points_subq.c.category == "outcome", 1), else_=0)), 0).label("outcome"),
            func.coalesce(pred_total_subq.c.pred_total, 0).label("pred_total"),
            func.coalesce(pred_started_subq.c.pred_started, 0).label("pred_started"),
        )
        .select_from(UserTournament)
        .join(User, User.tg_user_id == UserTournament.tg_user_id)
        .outerjoin(points_subq, points_subq.c.tg_user_id == User.tg_user_id)
        .outerjoin(pred_total_subq, pred_total_subq.c.tg_user_id == User.tg_user_id)
        .outerjoin(pred_started_subq, pred_started_subq.c.tg_user_id == User.tg_user_id)
        .where(UserTournament.tournament_id == int(tournament_id))
        .group_by(
            User.tg_user_id,
            UserTournament.display_name,
            User.display_name,
            User.username,
            User.full_name,
            UserTournament.bonus_points,
            pred_total_subq.c.pred_total,
            pred_started_subq.c.pred_started,
        )
        .order_by(
            (func.coalesce(func.sum(points_subq.c.points), 0) + func.coalesce(UserTournament.bonus_points, 0)).desc(),
            func.coalesce(func.sum(case((points_subq.c.category == "exact", 1), else_=0)), 0).desc(),
            func.coalesce(func.sum(case((points_subq.c.category == "diff", 1), else_=0)), 0).desc(),
            func.coalesce(func.sum(case((points_subq.c.category == "outcome", 1), else_=0)), 0).desc(),
            User.tg_user_id.asc(),
        )
    )

    rows: list[dict[str, Any]] = []
    place = 1
    for (
        tg_user_id,
        tournament_display_name,
        user_display_name,
        username,
        full_name,
        bonus_points,
        total,
        exact,
        diff,
        outcome,
        pred_total,
        pred_started,
    ) in q.all():
        name = (
            tournament_display_name
            or user_display_name
            or (f"@{username}" if username else None)
            or full_name
            or str(tg_user_id)
        )
        rows.append(
            {
                "place": int(place),
                "tg_user_id": int(tg_user_id),
                "name": str(name),
                "total": int(total or 0) + int(bonus_points or 0),
                "bonus_points": int(bonus_points or 0),
                "exact": int(exact or 0),
                "diff": int(diff or 0),
                "outcome": int(outcome or 0),
                "pred_total": int(pred_total or 0),
                "hits": int(exact or 0) + int(diff or 0) + int(outcome or 0),
                "hit_rate": round(
                    ((int(exact or 0) + int(diff or 0) + int(outcome or 0)) * 100.0 / int(pred_total or 0)),
                    2,
                )
                if int(pred_total or 0) > 0
                else 0.0,
                "missed_matches": max(0, int(started_total) - int(pred_started or 0)),
            }
        )
        place += 1
    return rows, participants


async def _build_longterm_table_rows(
    session,
    tournament_id: int,
) -> tuple[list[dict[str, Any]], int]:
    winner_subq = (
        select(
            LongtermPrediction.tg_user_id.label("tg_user_id"),
            func.max(LongtermPrediction.pick_value).label("winner_pick"),
        )
        .where(
            LongtermPrediction.tournament_id == int(tournament_id),
            LongtermPrediction.pick_type == "winner",
        )
        .group_by(LongtermPrediction.tg_user_id)
        .subquery()
    )
    scorer_subq = (
        select(
            LongtermPrediction.tg_user_id.label("tg_user_id"),
            func.max(LongtermPrediction.pick_value).label("scorer_pick"),
        )
        .where(
            LongtermPrediction.tournament_id == int(tournament_id),
            LongtermPrediction.pick_type == "scorer",
        )
        .group_by(LongtermPrediction.tg_user_id)
        .subquery()
    )

    q = await session.execute(
        select(
            User.tg_user_id,
            UserTournament.display_name,
            User.display_name,
            User.username,
            User.full_name,
            UserTournament.bonus_winner,
            UserTournament.bonus_scorer,
            winner_subq.c.winner_pick,
            scorer_subq.c.scorer_pick,
        )
        .select_from(UserTournament)
        .join(User, User.tg_user_id == UserTournament.tg_user_id)
        .outerjoin(winner_subq, winner_subq.c.tg_user_id == User.tg_user_id)
        .outerjoin(scorer_subq, scorer_subq.c.tg_user_id == User.tg_user_id)
        .where(UserTournament.tournament_id == int(tournament_id))
        .order_by(
            (func.coalesce(UserTournament.bonus_winner, 0) + func.coalesce(UserTournament.bonus_scorer, 0)).desc(),
            User.tg_user_id.asc(),
        )
    )

    rows: list[dict[str, Any]] = []
    place = 1
    for (
        tg_user_id,
        tournament_display_name,
        user_display_name,
        username,
        full_name,
        bonus_winner,
        bonus_scorer,
        winner_pick,
        scorer_pick,
    ) in q.all():
        name = (
            tournament_display_name
            or user_display_name
            or (f"@{username}" if username else None)
            or full_name
            or str(tg_user_id)
        )
        longterm_points = int(bonus_winner or 0) + int(bonus_scorer or 0)
        rows.append(
            {
                "place": int(place),
                "tg_user_id": int(tg_user_id),
                "name": str(name),
                "winner_pick": str(winner_pick).strip() if winner_pick else None,
                "scorer_pick": str(scorer_pick).strip() if scorer_pick else None,
                "longterm_points": int(longterm_points),
            }
        )
        place += 1
    return rows, len(rows)


async def _build_match_position_changes(
    session,
    tournament_id: int,
    match: Match,
) -> dict[int, dict[str, int | None]]:
    def _scope_before(target: Match):
        return or_(
            Match.kickoff_time < target.kickoff_time,
            (Match.kickoff_time == target.kickoff_time) & (Match.id < int(target.id)),
        )

    def _scope_after(target: Match):
        return or_(
            Match.kickoff_time < target.kickoff_time,
            (Match.kickoff_time == target.kickoff_time) & (Match.id <= int(target.id)),
        )

    async def _places_for_scope(scope_filter) -> dict[int, int]:
        """Место каждого участника — отдельно внутри своей лиги (Высшая/
        Низшая), а не общим списком по всему турниру. Для турниров без
        разбивки на лиги (например ЧМ-2026) league_code у всех будет пустым —
        тогда все попадают в одну общую группу и ранжируются как раньше,
        сквозным списком."""
        points_subq = (
            select(
                Point.tg_user_id.label("tg_user_id"),
                func.coalesce(func.sum(Point.points), 0).label("total"),
                func.coalesce(func.sum(case((Point.category == "exact", 1), else_=0)), 0).label("exact"),
                func.coalesce(func.sum(case((Point.category == "diff", 1), else_=0)), 0).label("diff"),
                func.coalesce(func.sum(case((Point.category == "outcome", 1), else_=0)), 0).label("outcome"),
            )
            .select_from(Point)
            .join(Match, Match.id == Point.match_id)
            .where(
                Match.tournament_id == int(tournament_id),
                Match.is_placeholder == 0,
                scope_filter,
            )
            .group_by(Point.tg_user_id)
            .subquery()
        )

        rows_q = await session.execute(
            select(
                UserTournament.tg_user_id,
                UserTournament.bonus_points,
                League.code.label("league_code"),
                func.coalesce(points_subq.c.total, 0).label("total"),
                func.coalesce(points_subq.c.exact, 0).label("exact"),
                func.coalesce(points_subq.c.diff, 0).label("diff"),
                func.coalesce(points_subq.c.outcome, 0).label("outcome"),
            )
            .select_from(UserTournament)
            .outerjoin(points_subq, points_subq.c.tg_user_id == UserTournament.tg_user_id)
            .outerjoin(
                LeagueParticipant,
                (LeagueParticipant.tg_user_id == UserTournament.tg_user_id) & (LeagueParticipant.is_active == 1),
            )
            .outerjoin(Stage, (Stage.id == LeagueParticipant.stage_id) & (Stage.is_active == 1))
            .outerjoin(League, League.id == LeagueParticipant.league_id)
            .where(UserTournament.tournament_id == int(tournament_id))
        )

        by_group: dict[str, list[tuple[int, int, int, int, int]]] = {}
        for uid, bonus_points, league_code, total, exact, diff, outcome in rows_q.all():
            group_key = str(league_code) if league_code else "_NONE_"
            by_group.setdefault(group_key, []).append(
                (
                    int(uid),
                    int(total or 0) + int(bonus_points or 0),
                    int(exact or 0),
                    int(diff or 0),
                    int(outcome or 0),
                )
            )

        places: dict[int, int] = {}
        for group_rows in by_group.values():
            group_rows.sort(key=lambda item: (-item[1], -item[2], -item[3], -item[4], item[0]))
            for place, (uid, *_rest) in enumerate(group_rows, start=1):
                places[uid] = place
        return places

    before_places = await _places_for_scope(_scope_before(match))
    after_places = await _places_for_scope(_scope_after(match))

    out: dict[int, dict[str, int | None]] = {}
    user_ids = set(before_places.keys()) | set(after_places.keys())
    for uid in user_ids:
        before_place = before_places.get(uid)
        after_place = after_places.get(uid)
        delta = None
        if before_place is not None and after_place is not None:
            delta = int(before_place) - int(after_place)
        out[int(uid)] = {
            "place_before": before_place,
            "place_after": after_place,
            "place_delta": delta,
        }
    return out


async def predictions_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()

            round_min = int(tournament.round_min)
            round_max = int(tournament.round_max)
            requested_round_raw = (request.query.get("round") or "").strip()
            requested_round = int(requested_round_raw) if requested_round_raw.isdigit() else None

            stage_row = (
                await session.execute(
                    select(
                        Stage.round_min.label("round_min"),
                        Stage.round_max.label("round_max"),
                        Stage.name.label("stage_name"),
                    )
                    .select_from(LeagueParticipant)
                    .join(Stage, Stage.id == LeagueParticipant.stage_id)
                    .where(
                        LeagueParticipant.tg_user_id == int(tg_user_id),
                        LeagueParticipant.is_active == 1,
                        Stage.is_active == 1,
                    )
                    .order_by(LeagueParticipant.id.desc())
                    .limit(1)
                )
            ).one_or_none()
            if stage_row is not None:
                round_min = int(stage_row.round_min)
                round_max = int(stage_row.round_max)

            rounds_rows = (
                await session.execute(
                    select(
                        Match.round_number.label("round_number"),
                        func.sum(case((Match.home_score.is_(None), 1), else_=0)).label("open_cnt"),
                    )
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.round_number >= int(round_min),
                        Match.round_number <= int(round_max),
                    )
                    .group_by(Match.round_number)
                    .order_by(Match.round_number.asc())
                )
            ).all()

            if not rounds_rows:
                current_round = int(round_min)
            else:
                current_round = int(rounds_rows[-1].round_number)
                for r in rounds_rows:
                    if int(r.open_cnt or 0) > 0:
                        current_round = int(r.round_number)
                        break

            if requested_round is not None and int(round_min) <= int(requested_round) <= int(round_max):
                current_round = int(requested_round)

            matches = (
                await session.execute(
                    select(Match)
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.round_number == int(current_round),
                        Match.is_placeholder == 0,
                    )
                    .order_by(Match.kickoff_time.asc(), Match.id.asc())
                )
            ).scalars().all()

            match_ids = [int(m.id) for m in matches]
            preds_map: dict[int, Prediction] = {}
            points_map: dict[int, Point] = {}
            crowd_map: dict[int, dict[str, int]] = {}

            if match_ids:
                preds = (
                    await session.execute(
                        select(Prediction).where(
                            Prediction.tg_user_id == int(tg_user_id),
                            Prediction.match_id.in_(match_ids),
                        )
                    )
                ).scalars().all()
                preds_map = {int(p.match_id): p for p in preds}

                points = (
                    await session.execute(
                        select(Point).where(
                            Point.tg_user_id == int(tg_user_id),
                            Point.match_id.in_(match_ids),
                        )
                    )
                ).scalars().all()
                points_map = {int(p.match_id): p for p in points}
                crowd_map = await _crowd_stats_for_matches(session, int(tournament.id), match_ids)

            items: list[dict[str, Any]] = []
            total_points = 0
            for m in matches:
                pred = preds_map.get(int(m.id))
                pt = points_map.get(int(m.id))
                points_val = int(pt.points or 0) if pt is not None else None
                if points_val is not None:
                    total_points += points_val

                is_closed = m.home_score is not None and m.away_score is not None
                crowd = crowd_map.get(int(m.id), {})
                items.append(
                    {
                        "match_id": int(m.id),
                        "home_team": display_team_name(m.home_team),
                        "away_team": display_team_name(m.away_team),
                        "group_label": m.group_label,
                        "kickoff": m.kickoff_time.strftime("%d.%m %H:%M"),
                        "status": "closed" if is_closed else "open",
                        "result": f"{m.home_score}:{m.away_score}" if is_closed else None,
                        "prediction": f"{pred.pred_home}:{pred.pred_away}" if pred is not None else None,
                        "points": points_val,
                        "category": pt.category if pt is not None else None,
                        "emoji": _point_category_emoji(pt.category if pt is not None else None, points_val),
                        "crowd_count": int(crowd.get("crowd_count", 0)),
                        "crowd_home_pct": int(crowd.get("crowd_home_pct", 0)),
                        "crowd_draw_pct": int(crowd.get("crowd_draw_pct", 0)),
                        "crowd_away_pct": int(crowd.get("crowd_away_pct", 0)),
                    }
                )

            return web.json_response(
                {
                    "ok": True,
                    "trusted": True,
                    "tournament_code": tournament.code,
                    "tournament": tournament.name,
                    "round_name": display_round_name(tournament.code, current_round),
                    "round_number": int(current_round),
                    "round_min": int(round_min),
                    "round_max": int(round_max),
                    "total_points_closed": int(total_points),
                    "items": items,
                }
            )
    except Exception as e:
        logger.exception("miniapp predictions_current error")
        return web.json_response(
            {
                "ok": False,
                "error": "predictions_query_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def match_stages_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))

            rows = (
                await session.execute(
                    select(
                        Match.round_number.label("round_number"),
                        func.count(Match.id).label("total_cnt"),
                        func.sum(case((Match.is_placeholder == 1, 1), else_=0)).label("placeholder_cnt"),
                        func.sum(
                            case(
                                (
                                    (Match.is_placeholder == 0)
                                    & (Match.home_score.is_not(None))
                                    & (Match.away_score.is_not(None)),
                                    1,
                                ),
                                else_=0,
                            )
                        ).label("closed_cnt"),
                        func.sum(
                            case(
                                (
                                    (Match.is_placeholder == 0)
                                    & ((Match.home_score.is_(None)) | (Match.away_score.is_(None))),
                                    1,
                                ),
                                else_=0,
                            )
                        ).label("open_cnt"),
                        func.max(
                            case(
                                (
                                    (Match.is_placeholder == 0)
                                    & (Match.home_score.is_not(None))
                                    & (Match.away_score.is_not(None)),
                                    Match.kickoff_time,
                                ),
                                else_=None,
                            )
                        ).label("latest_closed_kickoff"),
                    )
                    .where(Match.tournament_id == int(tournament.id))
                    .group_by(Match.round_number)
                    .order_by(Match.round_number.asc())
                )
            ).all()

        rows_by_round = {}
        for row in rows:
            round_number = int(row.round_number)
            total = int(row.total_cnt or 0)
            placeholders = int(row.placeholder_cnt or 0)
            closed = int(row.closed_cnt or 0)
            open_cnt = int(row.open_cnt or 0)
            real_total = max(0, total - placeholders)
            latest_closed = row.latest_closed_kickoff
            rows_by_round[round_number] = {
                "round": round_number,
                "round_name": display_round_name(tournament.code, round_number),
                "total": total,
                "real_total": real_total,
                "placeholders": placeholders,
                "open": open_cnt,
                "closed": closed,
                "completed": bool(real_total > 0 and open_cnt == 0),
                "latest_closed_kickoff": latest_closed.strftime("%Y-%m-%d %H:%M:%S") if latest_closed is not None else "",
            }

        code_upper = (tournament.code or "").strip().upper()
        round_numbers = range(1, 10) if code_upper == WC_TOURNAMENT_CODE else sorted(rows_by_round.keys())
        stages = []
        for round_number in round_numbers:
            stages.append(
                rows_by_round.get(
                    int(round_number),
                    {
                        "round": int(round_number),
                        "round_name": display_round_name(tournament.code, int(round_number)),
                        "total": 0,
                        "real_total": 0,
                        "placeholders": 0,
                        "open": 0,
                        "closed": 0,
                        "completed": False,
                        "latest_closed_kickoff": "",
                    },
                )
            )

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "tournament_code": tournament.code,
                "tournament": tournament.name,
                "stages": stages,
            }
        )
    except Exception as e:
        logger.exception("miniapp match_stages_current error")
        return web.json_response(
            {
                "ok": False,
                "error": "match_stages_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


def _now_msk_naive() -> datetime:
    return datetime.now(MSK_TZ).replace(tzinfo=None)


async def _wc_first_kickoff(session, tournament_id: int) -> datetime | None:
    q = await session.execute(
        select(func.min(Match.kickoff_time)).where(
            Match.tournament_id == int(tournament_id),
            Match.is_placeholder == 0,
        )
    )
    return q.scalar_one_or_none()


def _normalize_winner_option_name(name: str) -> str:
    return (
        (name or "")
        .strip()
        .replace("’", "'")
        .replace("`", "'")
        .replace("‐", "-")
        .replace("‑", "-")
        .replace("–", "-")
        .replace("—", "-")
    )


async def _wc_winner_options(session, tournament_id: int) -> list[str]:
    homes = await session.execute(
        select(Match.home_team)
        .where(
            Match.tournament_id == int(tournament_id),
            Match.is_placeholder == 0,
            Match.home_team.is_not(None),
        )
        .distinct()
    )
    aways = await session.execute(
        select(Match.away_team)
        .where(
            Match.tournament_id == int(tournament_id),
            Match.is_placeholder == 0,
            Match.away_team.is_not(None),
        )
        .distinct()
    )
    raw_names = [str(x[0]).strip() for x in homes.all() if x and x[0]]
    raw_names.extend([str(x[0]).strip() for x in aways.all() if x and x[0]])

    deduped: dict[str, str] = {}
    for raw in raw_names:
        normalized = _normalize_winner_option_name(raw)
        if not normalized:
            continue
        # Используем нормализованную форму как единую "каноническую",
        # чтобы не показывать дубли вида "Кот-д'Ивуар" / "Кот-д’Ивуар".
        deduped[normalized.lower()] = normalized

    return sorted(deduped.values(), key=lambda s: s.lower())


async def _get_longterm_picks(session, tournament_id: int, tg_user_id: int) -> dict[str, str]:
    rows = (
        await session.execute(
            select(LongtermPrediction.pick_type, LongtermPrediction.pick_value).where(
                LongtermPrediction.tournament_id == int(tournament_id),
                LongtermPrediction.tg_user_id == int(tg_user_id),
                LongtermPrediction.pick_type.in_(LONGTERM_TYPES),
            )
        )
    ).all()
    out: dict[str, str] = {}
    for pick_type, pick_value in rows:
        out[str(pick_type)] = str(pick_value)
    return out


async def predict_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        now = _now_msk_naive()

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()
            requested_round_raw = (request.query.get("round") or "").strip()
            requested_round = int(requested_round_raw) if requested_round_raw.isdigit() else None

            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None
            if not in_tournament:
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "joined": False,
                        "message": "Сначала вступи в турнир в боте, и затем ставь прогнозы в Mini App.",
                    }
                )

            if not _is_tournament_predict_open(tournament):
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "joined": True,
                        "predict_open": False,
                        "message": "Приём прогнозов в этом турнире сейчас закрыт.",
                        "tournament_code": tournament.code,
                        "tournament": tournament.name,
                        "round_name": display_round_name(tournament.code, int(tournament.round_min)),
                        "round_number": int(tournament.round_min),
                        "round_min": int(tournament.round_min),
                        "round_max": int(tournament.round_max),
                        "items": [],
                    }
                )

            round_min = int(tournament.round_min)
            round_max = int(tournament.round_max)
            stage_row = (
                await session.execute(
                    select(
                        Stage.round_min.label("round_min"),
                        Stage.round_max.label("round_max"),
                    )
                    .select_from(LeagueParticipant)
                    .join(Stage, Stage.id == LeagueParticipant.stage_id)
                    .where(
                        LeagueParticipant.tg_user_id == int(tg_user_id),
                        LeagueParticipant.is_active == 1,
                        Stage.is_active == 1,
                    )
                    .order_by(LeagueParticipant.id.desc())
                    .limit(1)
                )
            ).one_or_none()
            if stage_row is not None:
                round_min = int(stage_row.round_min)
                round_max = int(stage_row.round_max)

            rounds_rows = (
                await session.execute(
                    select(
                        Match.round_number.label("round_number"),
                        func.sum(case((Match.home_score.is_(None), 1), else_=0)).label("open_cnt"),
                    )
                    .where(
                        Match.tournament_id == int(tournament.id),
                        Match.round_number >= int(round_min),
                        Match.round_number <= int(round_max),
                        Match.is_placeholder == 0,
                    )
                    .group_by(Match.round_number)
                    .order_by(Match.round_number.asc())
                )
            ).all()

            current_round = int(round_min)
            for r in rounds_rows:
                if int(r.open_cnt or 0) > 0:
                    current_round = int(r.round_number)
                    break
            if rounds_rows and all(int(r.open_cnt or 0) <= 0 for r in rounds_rows):
                current_round = int(rounds_rows[-1].round_number)

            if requested_round is not None and int(round_min) <= int(requested_round) <= int(round_max):
                current_round = int(requested_round)

            is_wc_playoff_round = (
                (tournament.code or "").strip().upper() == WC_TOURNAMENT_CODE
                and int(current_round) in (4, 5, 6, 7, 8, 9)
            )

            if is_wc_playoff_round:
                matches = (
                    await session.execute(
                        select(Match)
                        .where(
                            Match.tournament_id == int(tournament.id),
                            Match.round_number == int(current_round),
                            Match.home_score.is_(None),
                        )
                        .order_by(Match.kickoff_time.asc(), Match.id.asc())
                    )
                ).scalars().all()
            else:
                matches = (
                    await session.execute(
                        select(Match)
                        .where(
                            Match.tournament_id == int(tournament.id),
                            Match.round_number == int(current_round),
                            Match.home_score.is_(None),
                            Match.is_placeholder == 0,
                        )
                        .order_by(Match.kickoff_time.asc(), Match.id.asc())
                    )
                ).scalars().all()

            match_ids = [int(m.id) for m in matches]
            preds_map: dict[int, Prediction] = {}
            crowd_map: dict[int, dict[str, int]] = {}
            if match_ids:
                preds = (
                    await session.execute(
                        select(Prediction).where(
                            Prediction.tg_user_id == int(tg_user_id),
                            Prediction.match_id.in_(match_ids),
                        )
                    )
                ).scalars().all()
                preds_map = {int(p.match_id): p for p in preds}
                crowd_map = await _crowd_stats_for_matches(session, int(tournament.id), match_ids)

            items: list[dict[str, Any]] = []
            for m in matches:
                pred = preds_map.get(int(m.id))
                crowd = crowd_map.get(int(m.id), {})
                is_placeholder = int(m.is_placeholder or 0) == 1
                is_locked = bool(not is_placeholder and m.kickoff_time <= now)
                items.append(
                    {
                        "match_id": int(m.id),
                        "home_team": display_team_name(m.home_team),
                        "away_team": display_team_name(m.away_team),
                        "is_placeholder": is_placeholder,
                        "locked": is_locked,
                        "group_label": m.group_label,
                        "kickoff": m.kickoff_time.strftime("%d.%m %H:%M"),
                        "prediction": f"{pred.pred_home}:{pred.pred_away}" if pred is not None else None,
                        "crowd_count": int(crowd.get("crowd_count", 0)),
                        "crowd_home_pct": int(crowd.get("crowd_home_pct", 0)),
                        "crowd_draw_pct": int(crowd.get("crowd_draw_pct", 0)),
                        "crowd_away_pct": int(crowd.get("crowd_away_pct", 0)),
                    }
                )

            return web.json_response(
                {
                    "ok": True,
                    "trusted": True,
                    "joined": True,
                    "tournament_code": tournament.code,
                    "tournament": tournament.name,
                    "round_name": display_round_name(tournament.code, current_round),
                    "round_number": int(current_round),
                    "round_min": int(round_min),
                    "round_max": int(round_max),
                    "items": items,
                }
            )
    except Exception as e:
        logger.exception("miniapp predict_current error")
        return web.json_response(
            {
                "ok": False,
                "error": "predict_current_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def match_predictions_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        match_id_raw = (request.query.get("match_id") or "").strip()
        match_id = int(match_id_raw) if match_id_raw.isdigit() else 0
        if match_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_match_id"}, status=400)

        now = _now_msk_naive()

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None
            if not in_tournament:
                return web.json_response({"ok": False, "error": "user_not_joined_tournament"}, status=403)

            match = (
                await session.execute(
                    select(Match).where(
                        Match.id == int(match_id),
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                    )
                )
            ).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)
            if match.kickoff_time > now:
                return web.json_response({"ok": False, "error": "match_not_started"}, status=403)

            rows = (
                await session.execute(
                    select(
                        UserTournament.tg_user_id,
                        UserTournament.display_name,
                        User.display_name.label("user_display_name"),
                        User.username,
                        User.full_name,
                        Prediction.pred_home,
                        Prediction.pred_away,
                        Point.points,
                        Point.category,
                        League.code.label("league_code"),
                    )
                    .select_from(UserTournament)
                    .outerjoin(User, User.tg_user_id == UserTournament.tg_user_id)
                    .outerjoin(
                        Prediction,
                        (Prediction.tg_user_id == UserTournament.tg_user_id)
                        & (Prediction.match_id == int(match.id)),
                    )
                    .outerjoin(
                        Point,
                        (Point.tg_user_id == UserTournament.tg_user_id)
                        & (Point.match_id == int(match.id)),
                    )
                    .outerjoin(
                        LeagueParticipant,
                        (LeagueParticipant.tg_user_id == UserTournament.tg_user_id)
                        & (LeagueParticipant.is_active == 1),
                    )
                    .outerjoin(
                        Stage,
                        (Stage.id == LeagueParticipant.stage_id) & (Stage.is_active == 1),
                    )
                    .outerjoin(League, League.id == LeagueParticipant.league_id)
                    .where(UserTournament.tournament_id == int(tournament.id))
                    .order_by(UserTournament.created_at.asc(), UserTournament.id.asc())
                )
            ).all()

            items: list[dict[str, Any]] = []
            match_closed = match.home_score is not None and match.away_score is not None
            position_changes = (
                await _build_match_position_changes(session, int(tournament.id), match)
                if match_closed
                else {}
            )
            for (
                uid,
                tournament_display_name,
                user_display_name,
                username,
                full_name,
                pred_home,
                pred_away,
                points,
                category,
                league_code,
            ) in rows:
                position_change = position_changes.get(int(uid), {})
                name = (
                    tournament_display_name
                    or user_display_name
                    or (f"@{username}" if username else None)
                    or full_name
                    or f"ID {int(uid)}"
                )
                prediction = f"{int(pred_home)}:{int(pred_away)}" if pred_home is not None and pred_away is not None else None
                points_val = int(points or 0) if match_closed and prediction is not None else None
                category_val = str(category) if match_closed and category is not None and prediction is not None else None
                items.append(
                    {
                        "tg_user_id": int(uid),
                        "name": str(name),
                        "prediction": prediction,
                        "points": points_val,
                        "category": category_val,
                        "emoji": _point_category_emoji(category_val, points_val) if match_closed and prediction is not None else None,
                        "is_me": int(uid) == int(tg_user_id),
                        "league_code": str(league_code) if league_code else None,
                        "place_before": position_change.get("place_before") if match_closed else None,
                        "place_after": position_change.get("place_after") if match_closed else None,
                        "place_delta": position_change.get("place_delta") if match_closed else None,
                    }
                )
            if match_closed:
                items.sort(key=lambda item: (int(item.get("place_after") or 999999), str(item.get("name") or "")))

            return web.json_response(
                {
                    "ok": True,
                    "trusted": True,
                    "tournament_code": tournament.code,
                    "tournament": tournament.name,
                    "match_id": int(match.id),
                    "home_team": display_team_name(match.home_team),
                    "away_team": display_team_name(match.away_team),
                    "group_label": match.group_label,
                    "kickoff": match.kickoff_time.strftime("%d.%m %H:%M"),
                    "status": "closed" if match_closed else "live",
                    "result": (
                        f"{int(match.home_score)}:{int(match.away_score)}"
                        if match.home_score is not None and match.away_score is not None
                        else None
                    ),
                    "items": items,
                }
            )
    except Exception as e:
        logger.exception("miniapp match_predictions_current error")
        return web.json_response(
            {
                "ok": False,
                "error": "match_predictions_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def match_center_current(request: web.Request) -> web.Response:
    """Агрегированные данные "матч-центра" одного матча: позиции команд в официальной
    таблице РПЛ, последние личные встречи, стартовые составы (если уже опубликованы).

    Все внешние запросы к API-Football идут по требованию (только когда участник
    открыл конкретный матч) и кэшируются внутри app/match_center.py — в фоне ничего
    дополнительно не тянется, отдельная синхронизация rpl_sync.py не затрагивается.
    """
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        match_id_raw = (request.query.get("match_id") or "").strip()
        match_id = int(match_id_raw) if match_id_raw.isdigit() else 0
        if match_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_match_id"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None
            if not in_tournament:
                return web.json_response({"ok": False, "error": "user_not_joined_tournament"}, status=403)

            match = (
                await session.execute(
                    select(Match).where(
                        Match.id == int(match_id),
                        Match.tournament_id == int(tournament.id),
                    )
                )
            ).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)

            home_raw = str(match.home_team or "")
            away_raw = str(match.away_team or "")
            kickoff_dt = match.kickoff_time
            kickoff_str = match.kickoff_time.strftime("%d.%m %H:%M")
            home_score = match.home_score
            away_score = match.away_score
            api_fixture_id = match.api_fixture_id

        # Матч считаем "живым" по времени кикоффа (МСК, naive — так же хранится kickoff_time):
        # уже начался, но ещё не вышел за разумное окно длительности матча, и финальный счёт
        # ещё не проставлен нашей синхронизацией. Для таких матчей события/статистика
        # обновляются намного чаще, чтобы человек видел актуальную картину по ходу игры.
        LIVE_WINDOW_MINUTES = 130
        LIVE_TTL_SECONDS = int(os.getenv("FOOTBALL_LIVE_TTL_SEC", "90"))
        now_msk_naive = datetime.utcnow() + timedelta(hours=3)
        is_live_match = (
            (home_score is None or away_score is None)
            and kickoff_dt <= now_msk_naive <= kickoff_dt + timedelta(minutes=LIVE_WINDOW_MINUTES)
        )
        live_ttl = LIVE_TTL_SECONDS if is_live_match else 10 * 60

        from app.match_center import (
            fetch_fixture_events,
            fetch_fixture_live,
            fetch_fixture_statistics,
            fetch_h2h,
            fetch_injuries,
            fetch_lineups,
            fetch_odds,
            fetch_standings,
            fetch_team_form,
            fetch_team_id_map,
            fetch_team_player_stats,
        )

        league_id = int(os.getenv("FOOTBALL_RPL_LEAGUE_ID", "235"))
        season = int(os.getenv("FOOTBALL_RPL_SEASON", "2026"))

        standings, team_ids = await asyncio.gather(
            fetch_standings(league_id, season),
            fetch_team_id_map(league_id, season),
        )

        def _find_standing(name: str) -> dict[str, Any] | None:
            for row in standings:
                if row.get("team_name") == name:
                    return {"rank": row.get("rank"), "points": row.get("points"), "played": row.get("played")}
            return None

        async def _team_accuracy(team_raw: str) -> dict[str, Any] | None:
            """Личный % угадывания участника по конкретной команде РПЛ: доля матчей
            этой команды (уже рассчитанных, на которые участник ставил прогноз), где
            он получил очки за исход (category != "none" в таблице points)."""
            async with SessionLocal() as acc_session:
                rows = (
                    await acc_session.execute(
                        select(Point.category).join(Match, Match.id == Point.match_id).where(
                            Point.tg_user_id == int(tg_user_id),
                            Match.tournament_id == int(tournament.id),
                            or_(Match.home_team == team_raw, Match.away_team == team_raw),
                        )
                    )
                ).scalars().all()
            total = len(rows)
            if total == 0:
                return None
            correct = sum(1 for cat in rows if cat != "none")
            return {
                "percent": round(correct / total * 100),
                "correct": correct,
                "total": total,
            }

        accuracy_home, accuracy_away = await asyncio.gather(
            _team_accuracy(home_raw),
            _team_accuracy(away_raw),
        )

        h2h: list[dict[str, Any]] = []
        home_team_id = team_ids.get(home_raw)
        away_team_id = team_ids.get(away_raw)
        if home_team_id and away_team_id:
            raw_h2h = await fetch_h2h(int(home_team_id), int(away_team_id), last=5)
            h2h = [
                {
                    "date": item.get("date"),
                    "home_team": display_team_name(str(item.get("home_team") or "")),
                    "away_team": display_team_name(str(item.get("away_team") or "")),
                    "home_score": item.get("home_score"),
                    "away_score": item.get("away_score"),
                }
                for item in raw_h2h
            ]

        # Форма команды (последние 5 матчей, любые турниры) — кружки под гербами
        # в шапке матч-центра, самый свежий результат крайний правый.
        async def _team_form(team_id_val: int | None) -> list[dict[str, Any]]:
            if not team_id_val:
                return []
            return [{"result": item.get("result")} for item in await fetch_team_form(int(team_id_val), last=5)]

        home_form, away_form = await asyncio.gather(
            _team_form(home_team_id),
            _team_form(away_team_id),
        )
        form_out = {"home": home_form, "away": away_form}

        lineups_out: dict[str, Any] | None = None
        raw_injuries: list[dict[str, Any]] = []
        raw_events: list[dict[str, Any]] = []
        raw_stats: dict[str, dict[str, Any]] | None = None
        raw_live: dict[str, Any] | None = None
        raw_odds: dict[str, Any] | None = None
        if api_fixture_id:
            raw_lineups, raw_injuries, raw_events, raw_stats = await asyncio.gather(
                fetch_lineups(int(api_fixture_id)),
                fetch_injuries(int(api_fixture_id)),
                fetch_fixture_events(int(api_fixture_id), ttl_seconds=live_ttl),
                fetch_fixture_statistics(int(api_fixture_id), ttl_seconds=live_ttl),
            )
            # Живой счёт/минута дёргаются отдельным лёгким запросом только пока
            # матч реально идёт (см. is_live_match выше) — не тратим лимит на
            # матчи, которые ещё не начались или уже завершены (там счёт/дата
            # берутся из своей БД без обращения к API).
            if is_live_match:
                raw_live = await fetch_fixture_live(int(api_fixture_id), ttl_seconds=live_ttl)
            # Коэффициенты — только пока у матча ещё нет своего финального счёта
            # в нашей БД (до/во время игры): для уже сыгранных матчей из истории
            # смысла тянуть их каждый раз нет, а кэш всё равно 1 час.
            if home_score is None and away_score is None:
                raw_odds = await fetch_odds(int(api_fixture_id))
            if raw_lineups:
                # Сезонная статистика игроков (голы/передачи/рейтинг) подтягивается
                # разом на весь состав (см. fetch_team_player_stats), а не по
                # игроку — не более 2 доп. запросов на показ матч-центра, и те
                # почти всегда берутся из 12-часового кэша.
                async def _enrich_lineup(name: str, info: dict[str, Any]) -> tuple[str, dict[str, Any]]:
                    team_id_val = team_ids.get(name)
                    player_stats = (
                        await fetch_team_player_stats(int(team_id_val), league_id, season) if team_id_val else {}
                    )

                    def _enrich_player(p: dict[str, Any]) -> dict[str, Any]:
                        pid = p.get("id")
                        stat = player_stats.get(int(pid)) if pid else None
                        return {
                            "name": p.get("name"),
                            "number": p.get("number"),
                            "pos": p.get("pos"),
                            "goals": (stat or {}).get("goals"),
                            "assists": (stat or {}).get("assists"),
                            "rating": (stat or {}).get("rating"),
                        }

                    starters_out = []
                    for p in info.get("starters") or []:
                        enriched_player = _enrich_player(p)
                        # grid ("линия:позиция", см. fetch_lineups) — для расстановки
                        # игрока на поле по схеме, а не просто списком.
                        enriched_player["grid"] = p.get("grid")
                        starters_out.append(enriched_player)
                    substitutes_out = [_enrich_player(p) for p in info.get("substitutes") or []]
                    return display_team_name(name), {
                        "formation": info.get("formation"),
                        "starters": starters_out,
                        "substitutes": substitutes_out,
                    }

                enriched = await asyncio.gather(
                    *(_enrich_lineup(name, info) for name, info in raw_lineups.items())
                )
                lineups_out = dict(enriched)

        # "Оценка ИИ" во вкладке матч-центра — собственная Пуассон-модель силы
        # атаки/обороны команд (см. _compute_team_strengths), а не чужой
        # /predictions: для РПЛ он оказался ненадёжным (мало данных, крайние
        # значения) и не покрывает матчи без api_fixture_id, а своя модель не
        # требует внешнего запроса вовсе и доступна для любого матча РПЛ.
        ai_estimate_out: dict[str, Any] | None = None
        async with SessionLocal() as strength_session:
            strengths_data = await _compute_team_strengths(strength_session)
        if strengths_data is not None:
            strengths, avg_home_goals, avg_away_goals = strengths_data
            lam_home, lam_away = _lambda_for_fixture(home_raw, away_raw, strengths, avg_home_goals, avg_away_goals)
            _score, (p_home, p_draw, p_away) = _score_and_probs_from_lambdas(lam_home, lam_away)
            ai_estimate_out = {
                "home_pct": round(p_home * 100),
                "draw_pct": round(p_draw * 100),
                "away_pct": round(p_away * 100),
            }

        injuries_out = [
            {
                "player_name": item.get("player_name"),
                "team_name": display_team_name(str(item.get("team_name") or "")),
                "type": item.get("type"),
                "reason": item.get("reason"),
            }
            for item in raw_injuries
        ]

        events_out = [
            {
                "minute": item.get("minute"),
                "extra": item.get("extra"),
                "team_name": display_team_name(str(item.get("team_name") or "")),
                "player_name": item.get("player_name"),
                "assist_name": item.get("assist_name"),
                "type": item.get("type"),
                "detail": item.get("detail"),
            }
            for item in raw_events
        ]

        def _curate_stats(stats_map: dict[str, Any] | None) -> dict[str, Any] | None:
            if not stats_map:
                return None
            return {
                "possession": stats_map.get("Ball Possession"),
                "shots_total": stats_map.get("Total Shots"),
                "shots_on_target": stats_map.get("Shots on Goal"),
                "corners": stats_map.get("Corner Kicks"),
                "fouls": stats_map.get("Fouls"),
                "yellow_cards": stats_map.get("Yellow Cards"),
                "red_cards": stats_map.get("Red Cards"),
            }

        statistics_out = None
        if raw_stats:
            home_stats = _curate_stats(raw_stats.get(home_raw))
            away_stats = _curate_stats(raw_stats.get(away_raw))
            if home_stats or away_stats:
                statistics_out = {"home": home_stats, "away": away_stats}

        odds_out = None
        if raw_odds:
            odds_out = {
                "home_odd": raw_odds.get("home_odd"),
                "draw_odd": raw_odds.get("draw_odd"),
                "away_odd": raw_odds.get("away_odd"),
            }

        # Полная официальная таблица РПЛ (все 16 команд) для вкладки "Таблица"
        # в Матч-центре — те же данные, что уже пришли из fetch_standings выше
        # для _find_standing, просто без отбрасывания остальных строк.
        standings_table = sorted(
            (
                {
                    "team_name": display_team_name(str(row.get("team_name") or "")),
                    "rank": row.get("rank"),
                    "points": row.get("points"),
                    "played": row.get("played"),
                }
                for row in standings
            ),
            key=lambda r: (r.get("rank") if r.get("rank") is not None else 999),
        )

        live_out: dict[str, Any] | None = None
        if raw_live and raw_live.get("status_short") in ("1H", "2H", "HT", "ET", "BT", "P", "SUSP", "INT"):
            live_out = {
                "status_short": raw_live.get("status_short"),
                "elapsed": raw_live.get("elapsed"),
                "home_score": raw_live.get("home_score") if raw_live.get("home_score") is not None else home_score,
                "away_score": raw_live.get("away_score") if raw_live.get("away_score") is not None else away_score,
            }

        async with SessionLocal() as goal_alert_session:
            goal_alert_subscribed = (
                await goal_alert_session.execute(
                    select(GoalAlertSubscription.id).where(
                        GoalAlertSubscription.tg_user_id == int(tg_user_id),
                        GoalAlertSubscription.match_id == int(match_id),
                    )
                )
            ).first() is not None

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "tournament_code": tournament.code,
                "match_id": int(match_id),
                "home_team": display_team_name(home_raw),
                "away_team": display_team_name(away_raw),
                "kickoff": kickoff_str,
                "home_score": home_score,
                "away_score": away_score,
                "live": live_out,
                "odds": odds_out,
                "standings": {
                    "home": _find_standing(home_raw),
                    "away": _find_standing(away_raw),
                },
                "standings_table": standings_table,
                "h2h": h2h,
                "form": form_out,
                "lineups": lineups_out,
                "ai_estimate": ai_estimate_out,
                "accuracy": {
                    "home": accuracy_home,
                    "away": accuracy_away,
                },
                "injuries": injuries_out,
                "events": events_out,
                "statistics": statistics_out,
                "goal_alert_subscribed": goal_alert_subscribed,
            }
        )
    except Exception as e:
        logger.exception("miniapp match_center_current error")
        return web.json_response(
            {"ok": False, "error": "match_center_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def goal_alert_set(request: web.Request) -> web.Response:
    """Тумблер "Уведомлять о голах" во вкладке "Детали" матч-центра.

    При включении фиксируем baseline_goal_count — сколько голов уже забито
    в матче на этот момент (через тот же fetch_fixture_events/кэш, что и сам
    матч-центр) — фоновый цикл (app/goal_alerts.py) присылает пуш только по
    голам с номером больше этого значения, поэтому уже забитые голы задним
    числом не шлются. При выключении подписка просто удаляется."""
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        match_id_raw = body.get("match_id")
        try:
            match_id = int(match_id_raw)
        except Exception:
            match_id = 0
        if match_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_match_id"}, status=400)
        enabled = bool(body.get("enabled"))

        async with SessionLocal() as session:
            match = (await session.execute(select(Match).where(Match.id == int(match_id)))).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)

            existing = (
                await session.execute(
                    select(GoalAlertSubscription).where(
                        GoalAlertSubscription.tg_user_id == int(tg_user_id),
                        GoalAlertSubscription.match_id == int(match_id),
                    )
                )
            ).scalar_one_or_none()

            if not enabled:
                if existing is not None:
                    await session.delete(existing)
                    await session.commit()
                return web.json_response({"ok": True, "goal_alert_subscribed": False})

            if existing is not None:
                # Уже подписан — идемпотентно, ничего не меняем (baseline остаётся прежним).
                return web.json_response({"ok": True, "goal_alert_subscribed": True})

            baseline_goal_count = 0
            if match.api_fixture_id:
                from app.goal_alerts import LIVE_TTL_SECONDS, confirmed_goal_events
                from app.match_center import fetch_fixture_events

                events = await fetch_fixture_events(int(match.api_fixture_id), ttl_seconds=LIVE_TTL_SECONDS)
                # confirmed_goal_events (не sorted_goal_events) — чтобы гол,
                # уже отменённый ВАРом на момент подписки, не завышал baseline.
                baseline_goal_count = len(confirmed_goal_events(events))

            session.add(
                GoalAlertSubscription(
                    tg_user_id=int(tg_user_id),
                    match_id=int(match_id),
                    baseline_goal_count=int(baseline_goal_count),
                )
            )
            await session.commit()
            return web.json_response({"ok": True, "goal_alert_subscribed": True})
    except Exception as e:
        logger.exception("miniapp goal_alert_set error")
        return web.json_response(
            {"ok": False, "error": "goal_alert_set_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def predict_set(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        match_id = int(body.get("match_id"))
        pred_home = int(body.get("pred_home"))
        pred_away = int(body.get("pred_away"))
        if pred_home < 0 or pred_away < 0:
            return web.json_response({"ok": False, "error": "invalid_score"}, status=400)

        now = _now_msk_naive()
        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()
            if not _is_tournament_predict_open(tournament):
                return web.json_response({"ok": False, "error": "predict_closed"}, status=409)

            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None
            if not in_tournament:
                return web.json_response({"ok": False, "error": "user_not_joined_tournament"}, status=403)

            match = (
                await session.execute(
                    select(Match).where(
                        Match.id == int(match_id),
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                    )
                )
            ).scalar_one_or_none()
            if match is None:
                return web.json_response({"ok": False, "error": "match_not_found"}, status=404)
            if match.kickoff_time <= now:
                return web.json_response({"ok": False, "error": "match_locked"}, status=409)

            pred = (
                await session.execute(
                    select(Prediction).where(
                        Prediction.tg_user_id == int(tg_user_id),
                        Prediction.match_id == int(match.id),
                    )
                )
            ).scalar_one_or_none()
            if pred is None:
                pred = Prediction(
                    tg_user_id=int(tg_user_id),
                    match_id=int(match.id),
                    pred_home=int(pred_home),
                    pred_away=int(pred_away),
                )
                session.add(pred)
                action = "created"
            else:
                pred.pred_home = int(pred_home)
                pred.pred_away = int(pred_away)
                pred.updated_at = datetime.utcnow()
                action = "updated"

            await session.commit()

            return web.json_response(
                {
                    "ok": True,
                    "action": action,
                    "match_id": int(match.id),
                    "prediction": f"{int(pred_home)}:{int(pred_away)}",
                }
            )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp predict_set error")
        return web.json_response(
            {
                "ok": False,
                "error": "predict_set_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def predict_auto_odds(request: web.Request) -> web.Response:
    """"Прогноз от ИИ": считает счёт по собственной Пуассон-модели силы атаки/
    обороны команд (см. _compute_team_strengths) — букмекерские кэфы для РПЛ
    у поставщика данных не покрыты ни в одном сезоне, а их собственный
    алгоритмический /predictions оказался ненадёжным для РПЛ (мало откалиброван
    под лигу, давал странные крайние значения). Своя модель строится на истории
    голов (прошлые сезоны + текущий) и не требует внешних запросов на каждый
    матч. Ничего не сохраняет — фронтенд подставляет счета в поля и сохраняет их
    через обычный /predict/set, как при ручном вводе. Название эндпоинта
    (auto_odds) осталось историческим, чтобы не трогать фронтенд без необходимости."""
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        raw_ids = body.get("match_ids") or []
        try:
            match_ids = sorted({int(x) for x in raw_ids if int(x) > 0})
        except (TypeError, ValueError):
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
        if not match_ids:
            return web.json_response({"ok": False, "error": "empty_match_ids"}, status=400)
        match_ids = match_ids[:40]

        now = _now_msk_naive()
        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()
            if not _is_tournament_predict_open(tournament):
                return web.json_response({"ok": False, "error": "predict_closed"}, status=409)

            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None
            if not in_tournament:
                return web.json_response({"ok": False, "error": "user_not_joined_tournament"}, status=403)

            matches = (
                await session.execute(
                    select(Match).where(
                        Match.id.in_(match_ids),
                        Match.tournament_id == int(tournament.id),
                        Match.is_placeholder == 0,
                    )
                )
            ).scalars().all()

            skipped_match_ids: list[int] = sorted(set(match_ids) - {int(m.id) for m in matches})

            # Своя модель не завязана на внешний api_fixture_id — ей достаточно
            # названий команд, поэтому годится любой ещё не начавшийся матч РПЛ,
            # даже добавленный вручную (а не только синхронизированный из API).
            usable = [m for m in matches if m.kickoff_time > now]
            skipped_match_ids.extend(int(m.id) for m in matches if m not in usable)

            strengths_data = await _compute_team_strengths(session)

            items: list[dict[str, Any]] = []
            if strengths_data is not None:
                strengths, avg_home_goals, avg_away_goals = strengths_data
                for m in usable:
                    lam_home, lam_away = _lambda_for_fixture(
                        str(m.home_team), str(m.away_team), strengths, avg_home_goals, avg_away_goals
                    )
                    score, _probs = _score_and_probs_from_lambdas(lam_home, lam_away)
                    items.append({"match_id": int(m.id), "pred_home": score[0], "pred_away": score[1]})
            else:
                skipped_match_ids.extend(int(m.id) for m in usable)

            return web.json_response(
                {
                    "ok": True,
                    "items": items,
                    "skipped_match_ids": sorted(set(skipped_match_ids)),
                }
            )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp predict_auto_odds error")
        return web.json_response(
            {
                "ok": False,
                "error": "predict_auto_odds_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def longterm_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()

            enabled = (tournament.code or "").strip().upper() == WC_TOURNAMENT_CODE
            if not enabled:
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "enabled": False,
                        "tournament_code": tournament.code,
                    }
                )

            deadline = await _wc_first_kickoff(session, int(tournament.id))
            now = _now_msk_naive()
            locked = bool(deadline is not None and now >= deadline)

            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None

            picks = await _get_longterm_picks(session, int(tournament.id), int(tg_user_id))
            winner_options = await _wc_winner_options(session, int(tournament.id))

            return web.json_response(
                {
                    "ok": True,
                    "trusted": True,
                    "enabled": True,
                    "joined": in_tournament,
                    "locked": locked,
                    "tournament_code": tournament.code,
                    "tournament_name": tournament.name,
                    "deadline_msk": deadline.strftime("%d.%m %H:%M") if deadline is not None else None,
                    "picks": {
                        "winner": picks.get("winner"),
                        "scorer": picks.get("scorer"),
                    },
                    "options": {
                        "winner": winner_options,
                        "scorer": WC_TOP_SCORER_OPTIONS,
                    },
                }
            )
    except Exception as e:
        logger.exception("miniapp longterm_current error")
        return web.json_response(
            {
                "ok": False,
                "error": "longterm_current_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def longterm_set(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        pick_type = str(body.get("pick_type") or "").strip().lower()
        pick_value = str(body.get("pick_value") or "").strip()
        if pick_type not in LONGTERM_TYPES:
            return web.json_response({"ok": False, "error": "invalid_pick_type"}, status=400)
        if not pick_value:
            return web.json_response({"ok": False, "error": "pick_value_required"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()

            if (tournament.code or "").strip().upper() != WC_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "longterm_not_enabled_for_tournament"}, status=400)

            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None
            if not in_tournament:
                return web.json_response({"ok": False, "error": "user_not_joined_tournament"}, status=403)

            deadline = await _wc_first_kickoff(session, int(tournament.id))
            now = _now_msk_naive()
            if deadline is not None and now >= deadline:
                return web.json_response({"ok": False, "error": "longterm_locked"}, status=409)

            if pick_type == "winner":
                allowed = await _wc_winner_options(session, int(tournament.id))
                if pick_value not in allowed:
                    return web.json_response({"ok": False, "error": "invalid_winner_value"}, status=400)
            else:
                if pick_value not in WC_TOP_SCORER_OPTIONS:
                    return web.json_response({"ok": False, "error": "invalid_scorer_value"}, status=400)

            row = (
                await session.execute(
                    select(LongtermPrediction).where(
                        LongtermPrediction.tournament_id == int(tournament.id),
                        LongtermPrediction.tg_user_id == int(tg_user_id),
                        LongtermPrediction.pick_type == pick_type,
                    )
                )
            ).scalar_one_or_none()
            if row is None:
                row = LongtermPrediction(
                    tournament_id=int(tournament.id),
                    tg_user_id=int(tg_user_id),
                    pick_type=pick_type,
                    pick_value=pick_value,
                )
                session.add(row)
                action = "created"
            else:
                row.pick_value = pick_value
                row.updated_at = datetime.utcnow()
                action = "updated"

            await session.commit()
            return web.json_response(
                {
                    "ok": True,
                    "action": action,
                    "pick_type": pick_type,
                    "pick_value": pick_value,
                }
            )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp longterm_set error")
        return web.json_response(
            {
                "ok": False,
                "error": "longterm_set_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def duels_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            in_tournament = (
                await session.execute(
                    select(UserTournament.id).where(
                        UserTournament.tg_user_id == int(tg_user_id),
                        UserTournament.tournament_id == int(tournament.id),
                    )
                )
            ).first() is not None
            if not in_tournament:
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "joined": False,
                        "message": "Сначала вступи в турнир, чтобы открыть блок 1x1.",
                    }
                )

            expired_events = await expire_stale_duels(session, int(tournament.id))
            if expired_events:
                await session.commit()
                try:
                    await send_duel_expired_pushes(_get_notify_bot(), session, events=expired_events)
                except Exception:
                    logger.exception("miniapp duels_current expired notify failed")

            hub = await get_duel_hub(session, tournament_id=int(tournament.id), tg_user_id=int(tg_user_id))
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "joined": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                **hub,
            }
        )
    except Exception as e:
        logger.exception("miniapp duels_current error")
        return web.json_response(
            {"ok": False, "error": "duels_current_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def duels_challenge(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        match_id = int(body.get("match_id") or 0)
        opponent_tg_user_id = int(body.get("opponent_tg_user_id") or 0)
        pred_home = int(body.get("pred_home") or 0)
        pred_away = int(body.get("pred_away") or 0)
        if match_id <= 0 or opponent_tg_user_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            duel = await create_duel(
                session,
                tournament_id=int(tournament.id),
                challenger_tg_user_id=int(tg_user_id),
                opponent_tg_user_id=int(opponent_tg_user_id),
                match_id=int(match_id),
                challenger_pred_home=int(pred_home),
                challenger_pred_away=int(pred_away),
            )
            try:
                await send_new_duel_challenge_push(_get_notify_bot(), session, duel_id=int(duel.id))
            except Exception:
                logger.exception("miniapp duels_challenge notify failed")
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "duel_id": int(duel.id),
                "status": str(duel.status),
            }
        )
    except ValueError as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)
    except Exception as e:
        logger.exception("miniapp duels_challenge error")
        return web.json_response(
            {"ok": False, "error": "duels_challenge_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def duels_respond(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        duel_id = int(body.get("duel_id") or 0)
        action = str(body.get("action") or "").strip().lower()
        if duel_id <= 0 or action not in ("accept", "decline"):
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
        pred_home = body.get("pred_home")
        pred_away = body.get("pred_away")

        async with SessionLocal() as session:
            duel = await respond_duel(
                session,
                duel_id=int(duel_id),
                responder_tg_user_id=int(tg_user_id),
                accept=action == "accept",
                pred_home=int(pred_home) if pred_home is not None else None,
                pred_away=int(pred_away) if pred_away is not None else None,
            )
            if action == "accept" and str(duel.status) == "accepted":
                try:
                    await send_duel_accepted_push(_get_notify_bot(), session, duel_id=int(duel.id))
                except Exception:
                    logger.exception("miniapp duels_respond notify failed")
            if action == "decline" and str(duel.status) == "declined":
                try:
                    await send_duel_declined_push(_get_notify_bot(), session, duel_id=int(duel.id))
                except Exception:
                    logger.exception("miniapp duels_respond decline notify failed")
            await session.commit()
        return web.json_response(
            {
                "ok": True,
                "duel_id": int(duel.id),
                "status": str(duel.status),
            }
        )
    except ValueError as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)
    except Exception as e:
        logger.exception("miniapp duels_respond error")
        return web.json_response(
            {"ok": False, "error": "duels_respond_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def duels_cancel(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        duel_id = int(body.get("duel_id") or 0)
        if duel_id <= 0:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            duel = await cancel_duel(
                session,
                tournament_id=int(tournament.id),
                duel_id=int(duel_id),
                challenger_tg_user_id=int(tg_user_id),
            )
            try:
                await send_duel_cancelled_push(_get_notify_bot(), session, duel_id=int(duel.id))
            except Exception:
                logger.exception("miniapp duels_cancel notify failed")
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "duel_id": int(duel.id),
                "status": str(duel.status),
            }
        )
    except ValueError as e:
        return web.json_response({"ok": False, "error": str(e)}, status=400)
    except Exception as e:
        logger.exception("miniapp duels_cancel error")
        return web.json_response(
            {"ok": False, "error": "duels_cancel_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def digest_round(request: web.Request) -> web.Response:
    """Текстовый дайджест одного тура РПЛ (таблица тура с изменением мест,
    точные прогнозы, лучший результат, рекорды/антирекорды, инсайты) —
    генерируется по запросу из Mini App, чтобы пользователь мог скопировать
    готовый текст и опубликовать его сам в любом чате."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        round_raw = (request.query.get("round") or "").strip()
        if not round_raw.isdigit():
            return web.json_response({"ok": False, "error": "invalid_round"}, status=400)
        round_number = int(round_raw)

        from app.digest import build_round_digest_text

        text = await build_round_digest_text(round_number)
        if text is None:
            return web.json_response({"ok": False, "error": "digest_not_available"}, status=404)

        return web.json_response({"ok": True, "trusted": True, "text": text})
    except Exception as e:
        logger.exception("miniapp digest_round error")
        return web.json_response(
            {"ok": False, "error": "digest_round_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def digest_tournament(request: web.Request) -> web.Response:
    """Текстовый дайджест по турниру РПЛ в целом на текущий момент (не
    обязательно конец сезона) — таблицы обеих лиг, сравнение лиг, точность
    прогнозов, рекорды сезона, инсайты."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        from app.digest import build_tournament_digest_text

        text = await build_tournament_digest_text()
        if text is None:
            return web.json_response({"ok": False, "error": "digest_not_available"}, status=404)

        return web.json_response({"ok": True, "trusted": True, "text": text})
    except Exception as e:
        logger.exception("miniapp digest_tournament error")
        return web.json_response(
            {"ok": False, "error": "digest_tournament_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def notifications_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        async with SessionLocal() as session:
            prefs = await get_user_notification_prefs(session, int(tg_user_id))

        return web.json_response(
            {
                "ok": True,
                "all": bool(prefs.get("all", True)),
                "reminders": bool(prefs.get("reminders", True)),
                "duels": bool(prefs.get("duels", True)),
                "achievements": bool(prefs.get("achievements", True)),
            }
        )
    except Exception as e:
        logger.exception("miniapp notifications_current error")
        return web.json_response(
            {"ok": False, "error": "notifications_current_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def notifications_set(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        pref = str(body.get("type") or "").strip().lower()
        enabled = bool(body.get("enabled"))

        async with SessionLocal() as session:
            ok = await set_user_notification_pref(session, int(tg_user_id), pref, bool(enabled))
            if not ok:
                return web.json_response({"ok": False, "error": "invalid_notification_type"}, status=400)
            await session.commit()
            prefs = await get_user_notification_prefs(session, int(tg_user_id))

        return web.json_response(
            {
                "ok": True,
                "all": bool(prefs.get("all", True)),
                "reminders": bool(prefs.get("reminders", True)),
                "duels": bool(prefs.get("duels", True)),
                "achievements": bool(prefs.get("achievements", True)),
            }
        )
    except Exception as e:
        logger.exception("miniapp notifications_set error")
        return web.json_response(
            {"ok": False, "error": "notifications_set_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def table_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        requested_round_raw = (request.query.get("round") or "").strip()
        requested_round_upper = requested_round_raw.upper()
        is_longterm_round = requested_round_upper == "LT"
        requested_round = int(requested_round_raw) if requested_round_raw.isdigit() else None

        async with SessionLocal() as session:
            tournament = await _resolve_tournament(session, int(tg_user_id), requested_code=request.query.get("t"))
            await session.commit()

        if (tournament.code or "").strip().upper() == DEFAULT_TOURNAMENT_CODE:
            def _serialize_table_rows(rows: list[dict]) -> list[dict[str, Any]]:
                return [
                    {
                        "tg_user_id": int(r.get("tg_user_id", 0)),
                        "place": int(r.get("place", 0)),
                        "name": str(r.get("name", "")),
                        "total": int(r.get("total", 0)),
                        "exact": int(r.get("exact", 0)),
                        "diff": int(r.get("diff", 0)),
                        "outcome": int(r.get("outcome", 0)),
                        "pred_total": int(r.get("pred_total", 0)),
                        "hits": int(r.get("hits", 0)),
                        "hit_rate": float(r.get("hit_rate", 0.0)),
                        "missed_matches": int(r.get("missed_matches", 0)),
                    }
                    for r in rows
                ]

            def _find_user_place(rows: list[dict]) -> int | None:
                for r in rows:
                    if int(r.get("tg_user_id", 0)) == int(tg_user_id):
                        return int(r.get("place", 0))
                return None

            high_rows, high_meta = await build_active_stage_league_table(
                int(tg_user_id), requested_league_code="HIGH", round_number=requested_round
            )
            low_rows, low_meta = await build_active_stage_league_table(
                int(tg_user_id), requested_league_code="LOW", round_number=requested_round
            )
            meta = high_meta or low_meta
            if meta is None:
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "tournament_code": tournament.code,
                        "tournament_name": tournament.name,
                        "has_table": False,
                        "message": "Активная таблица пока не сформирована.",
                    }
                )

            high_user_place = _find_user_place(high_rows)
            low_user_place = _find_user_place(low_rows)
            my_league_code = "HIGH" if high_user_place is not None else ("LOW" if low_user_place is not None else None)

            leagues_payload: list[dict[str, Any]] = []
            if high_meta is not None:
                leagues_payload.append(
                    {
                        "league_code": "HIGH",
                        "league_name": high_meta.league_name,
                        "participants": int(high_meta.participants),
                        "user_place": high_user_place,
                        "rows": _serialize_table_rows(high_rows),
                    }
                )
            if low_meta is not None:
                leagues_payload.append(
                    {
                        "league_code": "LOW",
                        "league_name": low_meta.league_name,
                        "participants": int(low_meta.participants),
                        "user_place": low_user_place,
                        "rows": _serialize_table_rows(low_rows),
                    }
                )

            return web.json_response(
                {
                    "ok": True,
                    "trusted": True,
                    "tournament_code": tournament.code,
                    "tournament_name": tournament.name,
                    "has_table": True,
                    "season_name": meta.season_name,
                    "stage_name": (
                        display_round_name(tournament.code, int(requested_round))
                        if requested_round is not None
                        else meta.stage_name
                    ),
                    "selected_round": int(requested_round) if requested_round is not None else None,
                    "stage_round_min": int(meta.stage_round_min),
                    "stage_round_max": int(meta.stage_round_max),
                    "promote_count": int(meta.promote_count),
                    "relegate_count": int(meta.relegate_count),
                    "my_league_code": my_league_code,
                    "leagues": leagues_payload,
                    # Ниже — поля для обратной совместимости со старым (одна таблица) форматом.
                    "league_name": meta.league_name,
                    "participants": int(meta.participants),
                    "user_place": high_user_place if my_league_code == "HIGH" else low_user_place,
                    "rows": [],
                }
            )

        if requested_round is not None and (
            int(requested_round) < int(tournament.round_min) or int(requested_round) > int(tournament.round_max)
        ):
            requested_round = None

        async with SessionLocal() as session:
            if is_longterm_round and (tournament.code or "").strip().upper() == WC_TOURNAMENT_CODE:
                rows_longterm, participants = await _build_longterm_table_rows(session, int(tournament.id))
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "tournament_code": tournament.code,
                        "tournament_name": tournament.name,
                        "table_mode": "longterm",
                        "has_table": True,
                        "season_name": tournament.name,
                        "stage_name": "Доп. прогнозы",
                        "stage_round_min": int(tournament.round_min),
                        "stage_round_max": int(tournament.round_max),
                        "league_name": "Доп. прогнозы",
                        "participants": int(participants),
                        "user_place": next((int(r["place"]) for r in rows_longterm if int(r["tg_user_id"]) == int(tg_user_id)), None),
                        "rows_longterm": rows_longterm,
                        "rows": [],
                    }
                )
            rows, participants = await _build_overall_table_rows(
                session,
                int(tournament.id),
                round_number=requested_round,
            )

        if requested_round is not None:
            stage_name = display_round_name(tournament.code, int(requested_round))
        else:
            stage_name = "Общая таблица"

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "tournament_code": tournament.code,
                "tournament_name": tournament.name,
                "table_mode": "regular",
                "has_table": True,
                "season_name": tournament.name,
                "stage_name": stage_name,
                "stage_round_min": int(tournament.round_min),
                "stage_round_max": int(tournament.round_max),
                "league_name": "Общий зачёт",
                "participants": int(participants),
                "user_place": next((int(r["place"]) for r in rows if int(r["tg_user_id"]) == int(tg_user_id)), None),
                "rows": rows,
            }
        )
    except Exception as e:
        logger.exception("miniapp table_current error")
        return web.json_response(
            {
                "ok": False,
                "error": "table_query_failed",
                "reason": str(e),
                "signature_checked": True,
            },
            status=500,
        )


async def admin_archive_list(request: web.Request) -> web.Response:
    """Архив итогов этапов РПЛ и разовых турниров (ЧМ) — только для админа."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]

        from app.archive import list_archives

        data = await list_archives()
        return web.json_response({"ok": True, "trusted": True, "is_admin": True, **data})
    except Exception as e:
        logger.exception("miniapp admin_archive_list error")
        return web.json_response(
            {"ok": False, "error": "admin_archive_list_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_archive_save_tournament(request: web.Request) -> web.Response:
    """Сохраняет итоги разового турнира целиком (ЧМ-2026) в архив — таблица и
    доп. прогнозы на момент нажатия. Повторное нажатие обновляет снимок."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]

        body = await request.json()
        if not bool(body.get("confirm")):
            return web.json_response(
                {"ok": False, "error": "confirmation_required", "reason": "Нужно подтверждение (confirm=true)."},
                status=400,
            )
        code = str(body.get("tournament_code") or WC_TOURNAMENT_CODE).strip().upper()

        from app.archive import save_tournament_archive

        async with SessionLocal() as session:
            tournament = (
                await session.execute(select(Tournament).where(Tournament.code == code))
            ).scalar_one_or_none()
            if tournament is None or code == DEFAULT_TOURNAMENT_CODE:
                return web.json_response({"ok": False, "error": "tournament_not_found"}, status=404)
            rows, participants = await _build_overall_table_rows(session, int(tournament.id))
            longterm_rows: list[dict[str, Any]] = []
            if code == WC_TOURNAMENT_CODE:
                longterm_rows, _n = await _build_longterm_table_rows(session, int(tournament.id))
            t_name = str(tournament.name)

        payload = {
            "participants": int(participants),
            "saved_at": datetime.utcnow().isoformat(),
            "rows": [
                {
                    "place": int(r["place"]),
                    "tg_user_id": int(r["tg_user_id"]),
                    "name": str(r["name"]),
                    "total": int(r["total"]),
                    "exact": int(r["exact"]),
                    "diff": int(r["diff"]),
                    "outcome": int(r["outcome"]),
                    "missed": int(r.get("missed_matches", 0)),
                }
                for r in rows
            ],
            "longterm": [
                {
                    "place": int(r["place"]),
                    "name": str(r["name"]),
                    "winner_pick": r.get("winner_pick"),
                    "scorer_pick": r.get("scorer_pick"),
                    "points": int(r.get("longterm_points", 0)),
                }
                for r in longterm_rows
            ],
        }
        await save_tournament_archive(code=code, name=t_name, payload=payload)
        return web.json_response({"ok": True, "trusted": True, "is_admin": True, "tournament_code": code})
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_archive_save_tournament error")
        return web.json_response(
            {"ok": False, "error": "admin_archive_save_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_season_status(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, _user = auth_result
        admin_tg_user_id = _user.get("id") if isinstance(_user, dict) else None

        from app.season_setup import get_active_season, get_active_stage, is_enrollment_open

        async with SessionLocal() as session:
            season = await get_active_season(session)
            if season is None:
                return web.json_response(
                    {
                        "ok": True,
                        "trusted": True,
                        "is_admin": True,
                        "season": None,
                        "stages": [],
                        "leagues": [],
                        "enrollment_open": False,
                        "counts": {"total_members": 0, "unassigned": 0, "HIGH": 0, "LOW": 0},
                    }
                )

            stages_q = await session.execute(
                select(Stage).where(Stage.season_id == season.id).order_by(Stage.stage_order.asc())
            )
            stages = stages_q.scalars().all()

            leagues_q = await session.execute(
                select(League).where(League.season_id == season.id, League.is_active == 1).order_by(League.code.asc())
            )
            leagues = leagues_q.scalars().all()

            # Самолечение: если сезон уже существует, турнир RPL должен быть полностью
            # "включён" (раньше эти флаги форсированно сбрасывались миграцией в app/db.py).
            rpl_fix_q = await session.execute(select(Tournament).where(Tournament.code == "RPL"))
            rpl_fix = rpl_fix_q.scalar_one_or_none()
            if rpl_fix is not None and (
                int(getattr(rpl_fix, "predict_open", 0) or 0) != 1
                or str(getattr(rpl_fix, "status", "") or "").strip().lower() != "active"
                or int(getattr(rpl_fix, "visible_in_miniapp", 0) or 0) != 1
            ):
                rpl_fix.predict_open = 1
                rpl_fix.status = "active"
                rpl_fix.visible_in_miniapp = 1
                await session.commit()

            enrollment_open = await is_enrollment_open(session)
            active_stage = await get_active_stage(session, season.id)

            counts = {"total_members": 0, "unassigned": 0, "HIGH": 0, "LOW": 0}
            rpl_q = await session.execute(select(Tournament).where(Tournament.code == "RPL"))
            rpl = rpl_q.scalar_one_or_none()
            if rpl is not None:
                total_q = await session.execute(
                    select(func.count(UserTournament.id)).where(UserTournament.tournament_id == rpl.id)
                )
                counts["total_members"] = int(total_q.scalar_one() or 0)

                if active_stage is not None:
                    by_league_q = await session.execute(
                        select(League.code, func.count(LeagueParticipant.id))
                        .select_from(LeagueParticipant)
                        .join(League, League.id == LeagueParticipant.league_id)
                        .where(LeagueParticipant.stage_id == active_stage.id, LeagueParticipant.is_active == 1)
                        .group_by(League.code)
                    )
                    assigned_total = 0
                    for code, cnt in by_league_q.all():
                        c = int(cnt or 0)
                        counts[str(code).upper()] = c
                        assigned_total += c
                    counts["unassigned"] = max(0, counts["total_members"] - assigned_total)

            # Превью для кнопки "Завершить этап" в мини-аппе: сколько матчей ещё без
            # результата (пока > 0 — завершить нельзя) и кто сейчас на грани перехода,
            # чтобы админ видел последствия ДО нажатия, а не после.
            stage_finish_preview = None
            if active_stage is not None and rpl is not None and not bool(int(active_stage.is_completed or 0)):
                pending_q = await session.execute(
                    select(func.count(Match.id)).where(
                        Match.tournament_id == rpl.id,
                        Match.season_id == season.id,
                        Match.round_number >= int(active_stage.round_min),
                        Match.round_number <= int(active_stage.round_max),
                        (Match.home_score.is_(None) | Match.away_score.is_(None)),
                    )
                )
                pending_matches = int(pending_q.scalar_one() or 0)
                promote_count = int(getattr(active_stage, "promote_count", 2) or 2)
                relegate_count = int(getattr(active_stage, "relegate_count", 2) or 2)

                candidates_up: list[str] = []
                candidates_down: list[str] = []
                if pending_matches == 0 and admin_tg_user_id:
                    high_rows, _high_meta = await build_active_stage_league_table(
                        int(admin_tg_user_id), requested_league_code="HIGH"
                    )
                    low_rows, _low_meta = await build_active_stage_league_table(
                        int(admin_tg_user_id), requested_league_code="LOW"
                    )
                    candidates_up = [str(r.get("name") or r.get("tg_user_id")) for r in low_rows[:promote_count]]
                    move_down_n = min(relegate_count, len(high_rows))
                    candidates_down = (
                        [str(r.get("name") or r.get("tg_user_id")) for r in high_rows[-move_down_n:]]
                        if move_down_n > 0
                        else []
                    )

                next_stage_q = await session.execute(
                    select(Stage.name).where(
                        Stage.season_id == season.id, Stage.stage_order == int(active_stage.stage_order) + 1
                    )
                )
                next_stage_row = next_stage_q.first()
                will_start_new_season = next_stage_row is None

                stage_finish_preview = {
                    "stage_id": int(active_stage.id),
                    "stage_name": str(active_stage.name),
                    "pending_matches": pending_matches,
                    "promote_count": promote_count,
                    "relegate_count": relegate_count,
                    "candidates_up": candidates_up,
                    "candidates_down": candidates_down,
                    "next_stage_name": str(next_stage_row[0]) if next_stage_row else None,
                    "will_start_new_season": will_start_new_season,
                }

            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "season": {"id": int(season.id), "name": str(season.name)},
                "stages": [
                    {
                        "id": int(s.id),
                        "name": str(s.name),
                        "round_min": int(s.round_min),
                        "round_max": int(s.round_max),
                        "is_active": bool(int(s.is_active or 0)),
                        "is_completed": bool(int(s.is_completed or 0)),
                    }
                    for s in stages
                ],
                "leagues": [{"id": int(l.id), "code": str(l.code), "name": str(l.name)} for l in leagues],
                "enrollment_open": bool(enrollment_open),
                "counts": counts,
                "stage_finish_preview": stage_finish_preview,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_rpl_season_status error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_season_status_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_stage_finish(request: web.Request) -> web.Response:
    """Завершить активный этап РПЛ из мини-аппа — то же самое, что бот-команда
    /admin_stage_finish, но с JSON-ответом вместо текстового сообщения в Telegram.
    Требует явного подтверждения (confirm=true), так как действие необратимо."""
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, user = auth_result
        admin_tg_user_id = user.get("id") if isinstance(user, dict) else None
        if not admin_tg_user_id:
            return web.json_response({"ok": False, "error": "user_not_found_in_init_data"}, status=400)

        body = await request.json()
        if not bool(body.get("confirm")):
            return web.json_response(
                {"ok": False, "error": "confirmation_required", "reason": "Нужно подтверждение (confirm=true)."},
                status=400,
            )

        from app.handlers_admin import finish_active_stage

        result = await finish_active_stage(int(admin_tg_user_id))
        if not result.ok:
            return web.json_response(
                {
                    "ok": False,
                    "error": result.error,
                    "reason": result.reason,
                    "pending_matches": result.pending_matches,
                },
                status=400,
            )

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "moved_up": result.moved_up,
                "moved_down": result.moved_down,
                "closed_stage_name": result.closed_stage_name,
                "next_stage_name": result.next_stage_name,
                "new_season": result.new_season,
                "new_season_name": result.new_season_name,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_rpl_stage_finish error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_stage_finish_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_season_init(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, _user = auth_result

        body = await request.json()
        if not bool(body.get("confirm")):
            return web.json_response(
                {"ok": False, "error": "confirmation_required", "reason": "Нужно подтверждение (confirm=true)."},
                status=400,
            )

        season_name = str(body.get("season_name") or "").strip()
        stage1_min = int(body.get("stage1_min") or 1)
        stage1_max = int(body.get("stage1_max") or 17)
        stage2_min = int(body.get("stage2_min") or 18)
        stage2_max = int(body.get("stage2_max") or 30)

        from app.season_setup import DEFAULT_SEASON_NAME, setup_new_season_foundation

        async with SessionLocal() as session:
            summary = await setup_new_season_foundation(
                session=session,
                season_name=season_name or DEFAULT_SEASON_NAME,
                stage_1_round_min=stage1_min,
                stage_1_round_max=stage1_max,
                stage_2_round_min=stage2_min,
                stage_2_round_max=stage2_max,
            )

            # Разрешаем прогнозы и джойн на уровне самого турнира РПЛ — тонкая настройка
            # "открыт ли сейчас набор" живёт отдельно в Setting (see admin_rpl_enroll_set).
            rpl_q = await session.execute(select(Tournament).where(Tournament.code == "RPL"))
            rpl = rpl_q.scalar_one_or_none()
            if rpl is not None:
                rpl.status = "active"
                rpl.predict_open = 1
                rpl.visible_in_miniapp = 1

            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "season_id": summary.season_id,
                "season_name": summary.season_name,
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_rpl_season_init error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_season_init_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_season_name(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, _user = auth_result

        body = await request.json()
        season_name = str(body.get("season_name") or "").strip()
        if not season_name:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        from app.season_setup import set_active_season_name

        async with SessionLocal() as session:
            season = await set_active_season_name(session, season_name)
            await session.commit()
            if season is None:
                return web.json_response({"ok": False, "error": "no_active_season"}, status=404)

        return web.json_response({"ok": True, "trusted": True, "is_admin": True, "season_name": season_name})
    except Exception as e:
        logger.exception("miniapp admin_rpl_season_name error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_season_name_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_enroll_set(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, _user = auth_result

        body = await request.json()
        is_open = bool(body.get("open"))

        from app.season_setup import set_enrollment_open

        async with SessionLocal() as session:
            await set_enrollment_open(session, is_open)
            await session.commit()

        return web.json_response({"ok": True, "trusted": True, "is_admin": True, "enrollment_open": is_open})
    except Exception as e:
        logger.exception("miniapp admin_rpl_enroll_set error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_enroll_set_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_api_coverage(request: web.Request) -> web.Response:
    """Технический дебаг-эндпоинт (только для админа): что реально отдаёт
    API-Football по лиге — по каждому сезону отдельно (coverage может
    отличаться год от года), плюс статус нашей подписки (тариф, дневной лимит,
    сколько запросов уже потрачено сегодня). Не используется ни на одном
    боевом экране, нужен только чтобы разово всё проверить из админки.

    По умолчанию проверяет РПЛ (как раньше). Чтобы проверить любую другую
    лигу — передать в query string ?league_id=39 (если id уже известен) или
    ?country=Scotland&name=Premiership (поиск по названию/стране, если id
    не известен). Можно найти несколько лиг сразу, если название неточное —
    тогда в ответе будет несколько элементов в leagues[].
    """
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]

        from app.match_center import fetch_api_status, fetch_league_coverage, fetch_league_coverage_search

        query_league_id_raw = (request.query.get("league_id") or "").strip()
        query_country = (request.query.get("country") or "").strip()
        query_name = (request.query.get("name") or "").strip()

        if query_league_id_raw or query_country or query_name:
            query_league_id = int(query_league_id_raw) if query_league_id_raw.isdigit() else None
            status, leagues = await asyncio.gather(
                fetch_api_status(),
                fetch_league_coverage_search(
                    league_id=query_league_id, country=query_country or None, name=query_name or None
                ),
            )
            return web.json_response(
                {
                    "ok": True,
                    "trusted": True,
                    "is_admin": True,
                    "query": {"league_id": query_league_id, "country": query_country, "name": query_name},
                    "status": status,
                    "leagues": leagues,
                }
            )

        league_id = int(os.getenv("FOOTBALL_RPL_LEAGUE_ID", "235"))
        status, seasons = await asyncio.gather(
            fetch_api_status(),
            fetch_league_coverage(league_id),
        )

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "league_id": league_id,
                "status": status,
                "seasons": seasons,
            }
        )
    except Exception:
        logger.exception("miniapp admin_rpl_api_coverage error")
        return web.json_response({"ok": False, "error": "admin_rpl_api_coverage_failed"}, status=500)


async def admin_rpl_history_backfill(request: web.Request) -> web.Response:
    """Разовая загрузка результатов прошлых сезонов РПЛ из API-Football
    (эндпоинт /fixtures, открыт всегда, без ограничений покрытия) — исходные
    данные для собственной Пуассон-модели "Прогноз от ИИ"/"Оценка ИИ"
    (см. _compute_team_strengths). Идемпотентно: можно вызывать повторно,
    дубли не создаются (upsert по api_fixture_id). Результаты сохраняются
    в historical_results навсегда, повторно эти сезоны из API дёргать не нужно.
    """
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]

        try:
            body = await request.json()
        except Exception:
            body = {}
        seasons_raw = body.get("seasons") or [2022, 2023, 2024, 2025]
        seasons = sorted({int(s) for s in seasons_raw})

        from app.football_api import fetch_league_fixtures

        league_id = int(os.getenv("FOOTBALL_RPL_LEAGUE_ID", "235"))

        total_fetched = 0
        total_saved = 0
        per_season: dict[str, int] = {}
        async with SessionLocal() as session:
            for season_year in seasons:
                fixtures = await fetch_league_fixtures(league_id, season_year)
                finished = [
                    fx for fx in fixtures if fx.is_finished and fx.home_score is not None and fx.away_score is not None
                ]
                total_fetched += len(finished)
                saved_count = 0
                for fx in finished:
                    existing = (
                        await session.execute(
                            select(HistoricalResult.id).where(HistoricalResult.api_fixture_id == int(fx.fixture_id))
                        )
                    ).first()
                    if existing:
                        continue
                    session.add(
                        HistoricalResult(
                            tournament_code="RPL",
                            season_year=int(season_year),
                            api_fixture_id=int(fx.fixture_id),
                            home_team=fx.home_team,
                            away_team=fx.away_team,
                            home_score=int(fx.home_score),
                            away_score=int(fx.away_score),
                        )
                    )
                    saved_count += 1
                await session.commit()
                per_season[str(season_year)] = saved_count
                total_saved += saved_count

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "seasons": seasons,
                "total_fetched": total_fetched,
                "total_saved": total_saved,
                "per_season": per_season,
            }
        )
    except Exception:
        logger.exception("miniapp admin_rpl_history_backfill error")
        return web.json_response({"ok": False, "error": "admin_rpl_history_backfill_failed"}, status=500)


async def admin_rpl_participants_current(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, _user = auth_result

        from app.season_setup import get_active_season, get_active_stage

        async with SessionLocal() as session:
            rpl_q = await session.execute(select(Tournament).where(Tournament.code == "RPL"))
            rpl = rpl_q.scalar_one_or_none()
            if rpl is None:
                return web.json_response({"ok": False, "error": "rpl_tournament_not_found"}, status=404)

            season = await get_active_season(session)
            if season is None:
                return web.json_response(
                    {"ok": False, "error": "no_active_season", "reason": "Сначала создай сезон."}, status=400
                )
            stage = await get_active_stage(session, season.id)
            if stage is None:
                return web.json_response(
                    {"ok": False, "error": "no_active_stage", "reason": "Сначала создай сезон."}, status=400
                )

            members_q = await session.execute(
                select(UserTournament.tg_user_id, UserTournament.display_name, UserTournament.bonus_points)
                .where(UserTournament.tournament_id == rpl.id)
                .order_by(UserTournament.tg_user_id.asc())
            )
            members = members_q.all()

            member_ids = [int(m[0]) for m in members]
            user_map: dict[int, dict[str, Any]] = {}
            if member_ids:
                users_q = await session.execute(
                    select(User.tg_user_id, User.display_name, User.full_name, User.username).where(
                        User.tg_user_id.in_(member_ids)
                    )
                )
                user_map = {
                    int(tg_id): {"display_name": dn, "full_name": fn, "username": un}
                    for tg_id, dn, fn, un in users_q.all()
                }

            league_q = await session.execute(
                select(LeagueParticipant.tg_user_id, League.code)
                .select_from(LeagueParticipant)
                .join(League, League.id == LeagueParticipant.league_id)
                .where(LeagueParticipant.stage_id == stage.id, LeagueParticipant.is_active == 1)
            )
            league_map = {int(uid): str(code).upper() for uid, code in league_q.all()}

            items = []
            for tg_user_id_raw, ut_display_name, ut_bonus_points in members:
                uid = int(tg_user_id_raw)
                u = user_map.get(uid, {})
                display_name = (
                    (ut_display_name or "").strip()
                    or str(u.get("display_name") or "").strip()
                    or str(u.get("full_name") or "").strip()
                    or (f"@{u.get('username')}" if u.get("username") else "")
                    or str(uid)
                )
                items.append(
                    {
                        "tg_user_id": uid,
                        "display_name": display_name,
                        "league_code": league_map.get(uid),
                        "bonus_points": int(ut_bonus_points or 0),
                    }
                )

            items.sort(key=lambda x: x["display_name"].lower())
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "season_name": str(season.name),
                "stage_name": str(stage.name),
                "items": items,
            }
        )
    except Exception as e:
        logger.exception("miniapp admin_rpl_participants_current error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_participants_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_participant_assign(request: web.Request) -> web.Response:
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, _user = auth_result

        body = await request.json()
        tg_user_id = int(body.get("tg_user_id") or 0)
        league_code = str(body.get("league_code") or "").strip().upper()
        if tg_user_id <= 0 or league_code not in ("HIGH", "LOW"):
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)

        from app.season_setup import assign_user_to_active_stage_league

        async with SessionLocal() as session:
            result = await assign_user_to_active_stage_league(session, tg_user_id=tg_user_id, league_code=league_code)
            await session.commit()

        if result is None:
            return web.json_response(
                {"ok": False, "error": "assign_failed", "reason": "Сначала создай сезон (/admin_season_init)."},
                status=400,
            )
        display_name, league_name = result
        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tg_user_id": tg_user_id,
                "display_name": display_name,
                "league_code": league_code,
                "league_name": league_name,
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_rpl_participant_assign error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_participant_assign_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


async def admin_rpl_points_adjust(request: web.Request) -> web.Response:
    """Точечная ручная корректировка очков одного участника РПЛ.

    Технически прибавляет (или вычитает) значение к UserTournament.bonus_points —
    то же поле, что уже участвует в подсчёте общей суммы очков в build_active_stage_league_table
    (total = очки за прогнозы + bonus_points). На ЧМ это поле используется для доп.
    прогнозов (доп. очков за победителя/бомбардира) и не затрагивается этим эндпоинтом,
    так как правки применяются только к участникам турнира с кодом RPL.
    """
    try:
        auth_result = _extract_verified_admin_user(request)
        if auth_result[0] is None:
            return auth_result[1]
        _payload, _user = auth_result

        body = await request.json()
        tg_user_id = int(body.get("tg_user_id") or 0)
        delta_raw = body.get("delta")
        if tg_user_id <= 0 or delta_raw is None:
            return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
        delta = int(delta_raw)
        if delta == 0:
            return web.json_response({"ok": False, "error": "zero_delta"}, status=400)

        async with SessionLocal() as session:
            rpl_q = await session.execute(select(Tournament).where(Tournament.code == "RPL"))
            rpl = rpl_q.scalar_one_or_none()
            if rpl is None:
                return web.json_response({"ok": False, "error": "rpl_tournament_not_found"}, status=404)

            ut_q = await session.execute(
                select(UserTournament).where(
                    UserTournament.tournament_id == rpl.id,
                    UserTournament.tg_user_id == tg_user_id,
                )
            )
            ut = ut_q.scalar_one_or_none()
            if ut is None:
                return web.json_response(
                    {"ok": False, "error": "participant_not_found", "reason": "Участник не найден в РПЛ."},
                    status=404,
                )

            ut.bonus_points = int(ut.bonus_points or 0) + delta
            new_total = int(ut.bonus_points)
            await session.commit()

        return web.json_response(
            {
                "ok": True,
                "trusted": True,
                "is_admin": True,
                "tg_user_id": tg_user_id,
                "delta": delta,
                "bonus_points": new_total,
            }
        )
    except (ValueError, TypeError):
        return web.json_response({"ok": False, "error": "invalid_payload"}, status=400)
    except Exception as e:
        logger.exception("miniapp admin_rpl_points_adjust error")
        return web.json_response(
            {"ok": False, "error": "admin_rpl_points_adjust_failed", "reason": str(e), "signature_checked": True},
            status=500,
        )


@web.middleware
async def cors_middleware(request: web.Request, handler):
    if request.method == "OPTIONS":
        response = web.Response(status=204)
    else:
        response = await handler(request)
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Telegram-Init-Data"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return response


def build_app() -> web.Application:
    app = web.Application(middlewares=[cors_middleware])
    app.router.add_route("OPTIONS", "/{tail:.*}", lambda _request: web.Response(status=204))
    app.router.add_get("/healthz", health)
    app.router.add_get("/api/miniapp/me", me)
    app.router.add_get("/api/miniapp/tournaments", tournaments_list)
    app.router.add_post("/api/miniapp/tournament/select", tournament_select)
    app.router.add_get("/api/miniapp/admin/tournaments/current", admin_tournaments_current)
    app.router.add_post("/api/miniapp/admin/tournaments/visibility", admin_tournament_visibility_set)
    app.router.add_post("/api/miniapp/admin/tournaments/status", admin_tournament_status_set)
    app.router.add_post("/api/miniapp/tournament/join", tournament_join)
    app.router.add_get("/api/miniapp/notifications/current", notifications_current)
    app.router.add_post("/api/miniapp/notifications/set", notifications_set)
    app.router.add_get("/api/miniapp/profile", profile)
    app.router.add_get("/api/miniapp/avatar/{tg_user_id}", avatar_image)
    app.router.add_post("/api/miniapp/profile/avatar", profile_avatar_set)
    app.router.add_post("/api/miniapp/profile/display_name", profile_display_name_set)
    app.router.add_get("/api/miniapp/predictions/current", predictions_current)
    app.router.add_get("/api/miniapp/table/current", table_current)
    app.router.add_get("/api/miniapp/matches/stages", match_stages_current)
    app.router.add_get("/api/miniapp/predict/current", predict_current)
    app.router.add_get("/api/miniapp/match/predictions", match_predictions_current)
    app.router.add_get("/api/miniapp/match/center", match_center_current)
    app.router.add_post("/api/miniapp/match/goal_alert", goal_alert_set)
    app.router.add_post("/api/miniapp/predict/set", predict_set)
    app.router.add_post("/api/miniapp/predict/auto_odds", predict_auto_odds)
    app.router.add_get("/api/miniapp/longterm/current", longterm_current)
    app.router.add_post("/api/miniapp/longterm/set", longterm_set)
    app.router.add_get("/api/miniapp/duels/current", duels_current)
    app.router.add_get("/api/miniapp/digest/round", digest_round)
    app.router.add_get("/api/miniapp/digest/tournament", digest_tournament)
    app.router.add_post("/api/miniapp/duels/challenge", duels_challenge)
    app.router.add_post("/api/miniapp/duels/respond", duels_respond)
    app.router.add_post("/api/miniapp/duels/cancel", duels_cancel)
    app.router.add_get("/api/miniapp/admin/rounds", admin_rounds)
    app.router.add_get("/api/miniapp/admin/results/current", admin_results_current)
    app.router.add_get("/api/miniapp/admin/participants/current", admin_participants_current)
    app.router.add_get("/api/miniapp/admin/duels/current", admin_duels_current)
    app.router.add_post("/api/miniapp/admin/duels/cancel", admin_duel_cancel)
    app.router.add_post("/api/miniapp/admin/participant/remove", admin_participant_remove)
    app.router.add_post("/api/miniapp/admin/result/set", admin_result_set)
    app.router.add_post("/api/miniapp/admin/result/reset", admin_result_reset)
    app.router.add_post("/api/miniapp/admin/recalc_round", admin_recalc_round)
    app.router.add_get("/api/miniapp/admin/playoff_slots/current", admin_playoff_slots_current)
    app.router.add_post("/api/miniapp/admin/playoff_slots/init", admin_playoff_slots_init)
    app.router.add_post("/api/miniapp/admin/playoff_slots/fill", admin_playoff_slot_fill)
    app.router.add_post("/api/miniapp/admin/playoff_slots/clear", admin_playoff_slot_clear)
    app.router.add_get("/api/miniapp/admin/longterm/current", admin_longterm_current)
    app.router.add_post("/api/miniapp/admin/longterm/set", admin_longterm_set)
    app.router.add_post("/api/miniapp/admin/longterm/reset", admin_longterm_reset)
    app.router.add_get("/api/miniapp/admin/rpl/season", admin_rpl_season_status)
    app.router.add_post("/api/miniapp/admin/rpl/stage/finish", admin_rpl_stage_finish)
    app.router.add_get("/api/miniapp/admin/archive", admin_archive_list)
    app.router.add_post("/api/miniapp/admin/archive/tournament", admin_archive_save_tournament)
    app.router.add_post("/api/miniapp/admin/rpl/season/init", admin_rpl_season_init)
    app.router.add_post("/api/miniapp/admin/rpl/season/name", admin_rpl_season_name)
    app.router.add_post("/api/miniapp/admin/rpl/enroll", admin_rpl_enroll_set)
    app.router.add_get("/api/miniapp/admin/rpl/participants", admin_rpl_participants_current)
    app.router.add_get("/api/miniapp/admin/rpl/api_coverage", admin_rpl_api_coverage)
    app.router.add_post("/api/miniapp/admin/rpl/history_backfill", admin_rpl_history_backfill)
    app.router.add_post("/api/miniapp/admin/rpl/participants/assign", admin_rpl_participant_assign)
    app.router.add_post("/api/miniapp/admin/rpl/points/adjust", admin_rpl_points_adjust)
    return app


async def run_miniapp_api_forever() -> None:
    host = os.getenv("MINIAPP_API_HOST", "0.0.0.0")
    port_raw = os.getenv("MINIAPP_API_PORT", "8081")
    try:
        port = int(port_raw)
    except ValueError:
        port = 8081

    await init_db()
    app = build_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host=host, port=port)
    await site.start()
    logger.info("[miniapp-api] started on %s:%s", host, port)

    # Keep task alive.
    while True:
        await asyncio.sleep(3600)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_miniapp_api_forever())
