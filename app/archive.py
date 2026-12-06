from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any

from sqlalchemy import func, select

from app.db import SessionLocal
from app.digest import (
    LEAGUE_ORDER,
    MIN_STREAK_LENGTH,
    STRONG_ROUND_POINTS,
    RoundSnapshot,
    _last_played_round,
    _round_snapshots,
)
from app.league_table import build_active_stage_league_table
from app.models import League, Match, StageArchive, Tournament
from app.season_setup import get_active_season, get_active_stage

logger = logging.getLogger(__name__)

KIND_RPL_STAGE = "rpl_stage"
KIND_TOURNAMENT = "tournament"

# Минимум прогнозов, чтобы процент попаданий считался осмысленным "лучшим".
MIN_PREDICTIONS_FOR_HIT_RATE_RECORD = 10


def _tours_word(n: int) -> str:
    n_abs = abs(int(n))
    if 11 <= n_abs % 100 <= 14:
        return f"{n_abs} туров"
    last = n_abs % 10
    if last == 1:
        return f"{n_abs} тур"
    if 2 <= last <= 4:
        return f"{n_abs} тура"
    return f"{n_abs} туров"


def _names_text(names: list[str], limit: int = 3) -> str:
    if len(names) <= limit:
        return ", ".join(n.strip() for n in names)
    return ", ".join(n.strip() for n in names[:limit]) + f" и ещё {len(names) - limit}"


def _max_streak(snaps: list[RoundSnapshot], predicate) -> tuple[int, list[str]]:
    """Самая длинная серия подряд идущих туров, где predicate(row, размер_лиги)
    истинен, среди всех участников лиги за этап. Возвращает (длина, имена всех,
    у кого такая же максимальная длина)."""
    by_user: dict[int, dict[str, Any]] = {}
    for snap in sorted(snaps, key=lambda s: s.round_number):
        size = len(snap.rows)
        for row in snap.rows:
            info = by_user.setdefault(int(row["tg_user_id"]), {"name": row["name"], "entries": []})
            info["name"] = row["name"]
            info["entries"].append((snap.round_number, row, size))

    best = 0
    names: list[str] = []
    for info in by_user.values():
        run = 0
        prev: int | None = None
        user_best = 0
        for rn, row, size in info["entries"]:
            if predicate(row, size):
                run = run + 1 if (prev is not None and rn == prev + 1) else 1
                prev = rn
                user_best = max(user_best, run)
            else:
                run = 0
                prev = None
        if user_best > best:
            best = user_best
            names = [info["name"]]
        elif user_best == best and best > 0:
            names.append(info["name"])
    return best, names


def _league_records(snaps: list[RoundSnapshot], rows: list[dict[str, Any]]) -> list[str]:
    """Рекорды лиги за этап: лучший тур, самые длинные серии, лучший процент
    попаданий, больше всего пропусков. Только то, что сработало."""
    out: list[str] = []

    best_pts = 0
    best_entries: list[str] = []
    for snap in snaps:
        for row in snap.rows:
            pts = int(row["total"])
            if pts <= 0:
                continue
            entry = f"{row['name']} (тур {snap.round_number})"
            if pts > best_pts:
                best_pts = pts
                best_entries = [entry]
            elif pts == best_pts:
                best_entries.append(entry)
    if best_pts > 0:
        out.append(f"Лучший тур: {_names_text(best_entries)} — {best_pts} очк.")

    streak_defs = (
        ("Лидер тура подряд", lambda row, size: size > 1 and int(row["place"]) == 1),
        (f"{STRONG_ROUND_POINTS}+ очков подряд", lambda row, size: int(row["total"]) >= STRONG_ROUND_POINTS),
        ("Точные счета подряд", lambda row, size: int(row.get("exact", 0)) >= 1),
        ("Последнее место подряд", lambda row, size: size > 1 and int(row["place"]) == size),
    )
    for title, predicate in streak_defs:
        length, names = _max_streak(snaps, predicate)
        if length >= MIN_STREAK_LENGTH:
            out.append(f"{title}: {_names_text(names)} — {_tours_word(length)}")

    eligible = [r for r in rows if int(r.get("pred_total", 0)) >= MIN_PREDICTIONS_FOR_HIT_RATE_RECORD]
    if eligible:
        top_rate = max(float(r.get("hit_rate", 0.0)) for r in eligible)
        top_names = [r["name"] for r in eligible if float(r.get("hit_rate", 0.0)) == top_rate]
        if top_rate > 0:
            out.append(f"Лучший процент попаданий: {_names_text(top_names)} — {top_rate:.0f}%")

    max_missed = max((int(r.get("missed_matches", 0)) for r in rows), default=0)
    if max_missed > 0:
        missed_names = [r["name"] for r in rows if int(r.get("missed_matches", 0)) == max_missed]
        out.append(f"Больше всего пропусков: {_names_text(missed_names)} — {max_missed}")

    return out


async def _count_pending(session, rpl_id: int, season_id: int, round_min: int, round_max: int) -> int:
    q = await session.execute(
        select(func.count(Match.id)).where(
            Match.tournament_id == rpl_id,
            Match.season_id == season_id,
            Match.round_number >= round_min,
            Match.round_number <= round_max,
            (Match.home_score.is_(None) | Match.away_score.is_(None)),
        )
    )
    return int(q.scalar_one() or 0)


async def _build_active_stage_snapshot() -> dict[str, Any] | None:
    """Считает снимок активного этапа РПЛ тем же движком, что и вкладка
    «Таблица» (чтобы цифры совпадали с тем, что видят игроки)."""
    async with SessionLocal() as session:
        season = await get_active_season(session)
        if season is None:
            return None
        stage = await get_active_stage(session, int(season.id))
        if stage is None:
            return None
        rpl = (await session.execute(select(Tournament).where(Tournament.code == "RPL"))).scalar_one_or_none()
        if rpl is None:
            return None
        league_rows = (
            await session.execute(select(League).where(League.season_id == season.id, League.is_active == 1))
        ).scalars().all()
        leagues = {str(x.code).upper(): x for x in league_rows}
        pending = await _count_pending(session, int(rpl.id), int(season.id), int(stage.round_min), int(stage.round_max))
        last_round = await _last_played_round(session, int(rpl.id), int(stage.round_min), int(stage.round_max))
        season_id, season_name = int(season.id), str(season.name)
        stage_id, stage_order, stage_name = int(stage.id), int(stage.stage_order), str(stage.name)
        round_min, round_max = int(stage.round_min), int(stage.round_max)

    all_snaps: list[RoundSnapshot] = []
    if last_round is not None:
        all_snaps = await _round_snapshots(round_min, last_round, leagues)

    league_payloads: list[dict[str, Any]] = []
    for code, label in LEAGUE_ORDER:
        if code not in leagues:
            continue
        rows, _meta = await build_active_stage_league_table(0, code, round_number=None)
        if not rows:
            continue
        total_sum = sum(int(r["total"]) for r in rows)
        league_payloads.append(
            {
                "code": code,
                "name": label,
                "participants": len(rows),
                "total_points": total_sum,
                "avg_points": round(total_sum / len(rows), 1) if rows else 0.0,
                "rows": [
                    {
                        "place": int(r["place"]),
                        "tg_user_id": int(r["tg_user_id"]),
                        "name": str(r["name"]),
                        "total": int(r["total"]),
                        "exact": int(r.get("exact", 0)),
                        "diff": int(r.get("diff", 0)),
                        "outcome": int(r.get("outcome", 0)),
                        "missed": int(r.get("missed_matches", 0)),
                    }
                    for r in rows
                ],
                "records": _league_records([s for s in all_snaps if s.league_code == code], rows),
            }
        )

    return {
        "season_id": season_id,
        "season_name": season_name,
        "stage_id": stage_id,
        "stage_order": stage_order,
        "stage_name": stage_name,
        "round_min": round_min,
        "round_max": round_max,
        "pending": pending,
        "payload": {"leagues": league_payloads, "movements": None},
    }


async def _upsert_archive(
    *,
    kind: str,
    tournament_code: str,
    season_id: int,
    season_name: str,
    stage_id: int,
    stage_order: int,
    stage_name: str,
    round_min: int,
    round_max: int,
    payload: dict[str, Any],
    final: bool,
) -> StageArchive:
    async with SessionLocal() as session:
        row = (
            await session.execute(
                select(StageArchive).where(
                    StageArchive.kind == kind,
                    StageArchive.tournament_code == tournament_code,
                    StageArchive.season_id == season_id,
                    StageArchive.stage_id == stage_id,
                )
            )
        ).scalar_one_or_none()
        now = datetime.utcnow()
        if row is None:
            row = StageArchive(
                kind=kind,
                tournament_code=tournament_code,
                season_id=season_id,
                stage_id=stage_id,
                created_at=now,
            )
            session.add(row)
        elif int(row.is_final or 0) == 1 and not final:
            # Итоговый снимок не затираем предварительным.
            return row
        # Движения между лигами пишутся отдельно при закрытии этапа — сохраняем
        # уже записанные, если пересчёт идёт повторно.
        if row.payload:
            try:
                old = json.loads(row.payload)
                if payload.get("movements") is None and old.get("movements"):
                    payload["movements"] = old["movements"]
            except Exception:
                pass
        row.season_name = season_name
        row.stage_order = stage_order
        row.stage_name = stage_name
        row.round_min = round_min
        row.round_max = round_max
        row.payload = json.dumps(payload, ensure_ascii=False)
        row.is_final = 1 if (final or int(row.is_final or 0) == 1) else 0
        row.updated_at = now
        await session.commit()
        return row


async def save_stage_archive(*, final: bool = False) -> bool:
    """Записывает/обновляет снимок активного этапа РПЛ. Предварительный
    (final=False) пишется только когда у всех матчей этапа уже есть результат;
    итоговый (final=True) — при закрытии этапа."""
    snap = await _build_active_stage_snapshot()
    if snap is None:
        return False
    if snap["pending"] > 0 and not final:
        return False
    await _upsert_archive(
        kind=KIND_RPL_STAGE,
        tournament_code="RPL",
        season_id=snap["season_id"],
        season_name=snap["season_name"],
        stage_id=snap["stage_id"],
        stage_order=snap["stage_order"],
        stage_name=snap["stage_name"],
        round_min=snap["round_min"],
        round_max=snap["round_max"],
        payload=snap["payload"],
        final=final,
    )
    return True


async def maybe_auto_snapshot(*, results_applied: bool) -> None:
    """Вызывается после каждой синхронизации РПЛ: как только у последнего матча
    этапа появился результат, этап сам попадает в архив (предварительным).
    Дешёвая проверка выполняется каждый цикл, тяжёлый пересчёт — только когда
    этапа ещё нет в архиве или в этом цикле пришли новые результаты."""
    try:
        async with SessionLocal() as session:
            season = await get_active_season(session)
            if season is None:
                return
            stage = await get_active_stage(session, int(season.id))
            if stage is None:
                return
            rpl = (await session.execute(select(Tournament).where(Tournament.code == "RPL"))).scalar_one_or_none()
            if rpl is None:
                return
            pending = await _count_pending(
                session, int(rpl.id), int(season.id), int(stage.round_min), int(stage.round_max)
            )
            if pending > 0:
                return
            existing = (
                await session.execute(
                    select(StageArchive).where(
                        StageArchive.kind == KIND_RPL_STAGE,
                        StageArchive.season_id == int(season.id),
                        StageArchive.stage_id == int(stage.id),
                    )
                )
            ).scalar_one_or_none()
            if existing is not None and (int(existing.is_final or 0) == 1 or not results_applied):
                return
        await save_stage_archive(final=False)
    except Exception:
        logger.exception("[archive] auto snapshot failed")


async def finalize_stage_archive(stage_id: int, moved_up_ids: list[int], moved_down_ids: list[int]) -> None:
    """После закрытия этапа: помечает снимок итоговым и записывает, кто перешёл
    между лигами."""
    async with SessionLocal() as session:
        row = (
            await session.execute(
                select(StageArchive).where(
                    StageArchive.kind == KIND_RPL_STAGE, StageArchive.stage_id == int(stage_id)
                )
            )
        ).scalars().first()
        if row is None:
            return
        payload = json.loads(row.payload or "{}")
        names: dict[int, str] = {}
        for lg in payload.get("leagues", []):
            for r in lg.get("rows", []):
                names[int(r["tg_user_id"])] = str(r["name"])
        payload["movements"] = {
            "up": [names.get(int(u), str(u)) for u in moved_up_ids],
            "down": [names.get(int(u), str(u)) for u in moved_down_ids],
        }
        row.payload = json.dumps(payload, ensure_ascii=False)
        row.is_final = 1
        row.updated_at = datetime.utcnow()
        await session.commit()


async def save_tournament_archive(*, code: str, name: str, payload: dict[str, Any]) -> None:
    """Разовый турнир целиком (ЧМ-2026, ЧЕ-2028...) — без сезонов и этапов."""
    await _upsert_archive(
        kind=KIND_TOURNAMENT,
        tournament_code=code,
        season_id=0,
        season_name=name,
        stage_id=0,
        stage_order=0,
        stage_name=name,
        round_min=0,
        round_max=0,
        payload=payload,
        final=True,
    )


def _season_summaries(stage_rows: list[StageArchive]) -> list[dict[str, Any]]:
    """Итог сезона = сумма очков по этапам. Игрок, который между этапами перешёл
    из лиги в лигу, помечается ↑ (повышен) / ↓ (понижен)."""
    by_season: dict[int, list[StageArchive]] = {}
    for r in stage_rows:
        by_season.setdefault(int(r.season_id), []).append(r)

    out: list[dict[str, Any]] = []
    for season_id, items in by_season.items():
        items.sort(key=lambda x: int(x.stage_order))
        players: dict[int, dict[str, Any]] = {}
        for item in items:
            payload = json.loads(item.payload or "{}")
            for lg in payload.get("leagues", []):
                for r in lg.get("rows", []):
                    uid = int(r["tg_user_id"])
                    p = players.setdefault(uid, {"tg_user_id": uid, "name": r["name"], "stages": [], "total": 0})
                    p["name"] = r["name"]
                    p["stages"].append(
                        {"stage_order": int(item.stage_order), "points": int(r["total"]), "league_code": lg["code"]}
                    )
                    p["total"] += int(r["total"])
        rows = list(players.values())
        for p in rows:
            p["move"] = None
            first = next((s for s in p["stages"] if s["stage_order"] == 1), None)
            second = next((s for s in p["stages"] if s["stage_order"] == 2), None)
            if first and second and first["league_code"] != second["league_code"]:
                p["move"] = "up" if second["league_code"] == "HIGH" else "down"
        rows.sort(key=lambda p: (-p["total"], str(p["name"]).lower()))
        for i, p in enumerate(rows, start=1):
            p["place"] = i
        out.append(
            {
                "season_id": season_id,
                "season_name": items[0].season_name,
                "stages_count": len(items),
                "rows": rows,
            }
        )
    return out


async def list_archives() -> dict[str, Any]:
    async with SessionLocal() as session:
        rows = (
            await session.execute(
                select(StageArchive).order_by(StageArchive.season_id.desc(), StageArchive.stage_order.asc())
            )
        ).scalars().all()

    def _ser(r: StageArchive) -> dict[str, Any]:
        return {
            "id": int(r.id),
            "kind": r.kind,
            "tournament_code": r.tournament_code,
            "season_id": int(r.season_id),
            "season_name": r.season_name,
            "stage_order": int(r.stage_order),
            "stage_name": r.stage_name,
            "round_min": int(r.round_min),
            "round_max": int(r.round_max),
            "is_final": bool(int(r.is_final or 0)),
            "updated_at": r.updated_at.isoformat() if r.updated_at else None,
            "payload": json.loads(r.payload or "{}"),
        }

    stage_rows = [r for r in rows if r.kind == KIND_RPL_STAGE]
    return {
        "stages": [_ser(r) for r in stage_rows],
        "tournaments": [_ser(r) for r in rows if r.kind == KIND_TOURNAMENT],
        "season_summaries": _season_summaries(stage_rows),
    }
