"""Persistent rental demands and matching-push for the V3 user bot.

Users register a demand (areas, budget, layouts, move-in, optional note) through
a button dialog. After a rental listing is published to the channel, active
demands are matched and the user bot DMs a compact card. One demand per user.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import sqlite3
from pathlib import Path
from typing import Any, Iterable

PHNOM_PENH = timezone(timedelta(hours=7))

AREA_OPTIONS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("bkk1", "BKK1", ("bkk1", "bkk 1")),
    ("koh_pich", "钻石岛", ("钻石岛", "koh pich", "diamond island")),
    ("tk", "堆谷", ("堆谷", "tk/", "toul kork", "tk区")),
    ("sensok", "森速", ("森速", "2004路", "sensok")),
    ("penghuoth", "炳发城/一号路", ("炳发", "一号路", "1号路", "peng huoth")),
    ("aeon", "永旺1/2/3", ("永旺", "aeon")),
    ("hunsen", "洪森大道", ("洪森大道", "60米大道", "hun sen")),
    ("other", "其他", ()),
)
AREA_LABELS = {code: label for code, label, _ in AREA_OPTIONS}
KNOWN_AREA_TOKENS = tuple(tok for code, _, toks in AREA_OPTIONS if code != "other" for tok in toks)

BUDGET_OPTIONS: tuple[tuple[str, str, int | None, int | None], ...] = (
    ("b1", "$500以下", None, 500),
    ("b2", "$500–800", 500, 800),
    ("b3", "$800–1,200", 800, 1200),
    ("b4", "$1,200–2,000", 1200, 2000),
    ("b5", "$2,000以上", 2000, None),
    ("any", "不限", None, None),
)
BUDGET_LABELS = {code: label for code, label, _, _ in BUDGET_OPTIONS}
BUDGET_RANGE = {code: (lo, hi) for code, _, lo, hi in BUDGET_OPTIONS}

LAYOUT_OPTIONS: tuple[tuple[str, str], ...] = (
    ("studio", "单间"),
    ("1br", "1房"),
    ("2br", "2房"),
    ("3br", "3房+"),
    ("villa", "别墅"),
    ("any", "不限"),
)
LAYOUT_LABELS = dict(LAYOUT_OPTIONS)

MOVEIN_OPTIONS: tuple[tuple[str, str], ...] = (
    ("now", "马上"),
    ("month", "1个月内"),
    ("later", "之后"),
    ("skip", "跳过"),
)
MOVEIN_LABELS = dict(MOVEIN_OPTIONS)

BUDGET_TOLERANCE = 0.15
DAILY_PUSH_LIMIT = 5

DEMAND_DDL = """
CREATE TABLE IF NOT EXISTS user_demands_v3 (
    demand_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL UNIQUE,
    username TEXT NOT NULL DEFAULT '',
    display_name TEXT NOT NULL DEFAULT '',
    areas_json TEXT NOT NULL DEFAULT '[]',
    custom_area TEXT NOT NULL DEFAULT '',
    budget_code TEXT NOT NULL DEFAULT 'any',
    budget_min INTEGER,
    budget_max INTEGER,
    layouts_json TEXT NOT NULL DEFAULT '[]',
    move_in TEXT NOT NULL DEFAULT '',
    note TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'active',
    blocked INTEGER NOT NULL DEFAULT 0,
    source TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS demand_pushes_v3 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL,
    listing_id TEXT NOT NULL,
    public_listing_id TEXT NOT NULL DEFAULT '',
    publication_row_id INTEGER,
    status TEXT NOT NULL DEFAULT 'sent',
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id, listing_id)
);
CREATE INDEX IF NOT EXISTS idx_demand_pushes_user_time ON demand_pushes_v3(user_id, created_at);
CREATE TABLE IF NOT EXISTS demand_push_state_v3 (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL DEFAULT ''
);
"""


def ensure_demand_schema(db_path: str | Path) -> None:
    conn = sqlite3.connect(str(db_path), timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout=30000")
        conn.executescript(DEMAND_DDL)
        conn.commit()
    finally:
        conn.close()


def _loads(raw: Any) -> list[str]:
    try:
        value = json.loads(str(raw or "[]"))
    except Exception:
        return []
    return [str(v) for v in value] if isinstance(value, list) else []


@dataclass
class Demand:
    user_id: int
    username: str = ""
    display_name: str = ""
    areas: list[str] = field(default_factory=list)
    custom_area: str = ""
    budget_code: str = "any"
    layouts: list[str] = field(default_factory=list)
    move_in: str = ""
    note: str = ""
    status: str = "active"
    blocked: int = 0
    demand_id: int | None = None

    def areas_label(self) -> str:
        labels = [AREA_LABELS.get(a, a) for a in self.areas]
        if self.custom_area:
            labels = [l for l in labels if l != "其他"] + [f"其他（{self.custom_area}）"]
        return "、".join(labels) if labels else "不限"

    def budget_label(self) -> str:
        return BUDGET_LABELS.get(self.budget_code, "不限")

    def layouts_label(self) -> str:
        labels = [LAYOUT_LABELS.get(l, l) for l in self.layouts if l != "any"]
        return "、".join(labels) if labels else "不限"

    def move_in_label(self) -> str:
        return MOVEIN_LABELS.get(self.move_in, "") if self.move_in and self.move_in != "skip" else ""

    def status_label(self) -> str:
        return {"active": "🔔 推送中", "paused": "⏸ 已暂停推送"}.get(self.status, self.status)


class DemandRepository:
    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        ensure_demand_schema(self.db_path)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    @staticmethod
    def _row(row: sqlite3.Row) -> Demand:
        return Demand(
            user_id=int(row["user_id"]),
            username=str(row["username"] or ""),
            display_name=str(row["display_name"] or ""),
            areas=_loads(row["areas_json"]),
            custom_area=str(row["custom_area"] or ""),
            budget_code=str(row["budget_code"] or "any"),
            layouts=_loads(row["layouts_json"]),
            move_in=str(row["move_in"] or ""),
            note=str(row["note"] or ""),
            status=str(row["status"] or "active"),
            blocked=int(row["blocked"] or 0),
            demand_id=int(row["demand_id"]),
        )

    def get(self, user_id: int, *, include_deleted: bool = False) -> Demand | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM user_demands_v3 WHERE user_id=?", (int(user_id),)).fetchone()
        if row is None:
            return None
        demand = self._row(row)
        if demand.status == "deleted" and not include_deleted:
            return None
        return demand

    def save(self, demand: Demand, *, source: str = "") -> tuple[Demand, bool]:
        lo, hi = BUDGET_RANGE.get(demand.budget_code, (None, None))
        with self._connect() as conn:
            existing = conn.execute("SELECT demand_id, status FROM user_demands_v3 WHERE user_id=?", (int(demand.user_id),)).fetchone()
            is_new = existing is None or str(existing["status"]) == "deleted"
            conn.execute(
                """INSERT INTO user_demands_v3(user_id, username, display_name, areas_json, custom_area, budget_code,
                       budget_min, budget_max, layouts_json, move_in, note, status, blocked, source)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,'active',0,?)
                   ON CONFLICT(user_id) DO UPDATE SET
                       username=excluded.username, display_name=excluded.display_name,
                       areas_json=excluded.areas_json, custom_area=excluded.custom_area,
                       budget_code=excluded.budget_code, budget_min=excluded.budget_min, budget_max=excluded.budget_max,
                       layouts_json=excluded.layouts_json, move_in=excluded.move_in, note=excluded.note,
                       status='active', blocked=0, updated_at=CURRENT_TIMESTAMP""",
                (
                    int(demand.user_id), demand.username, demand.display_name,
                    json.dumps(demand.areas, ensure_ascii=False), demand.custom_area,
                    demand.budget_code, lo, hi, json.dumps(demand.layouts, ensure_ascii=False),
                    demand.move_in, demand.note, source,
                ),
            )
            conn.commit()
        saved = self.get(demand.user_id)
        assert saved is not None
        return saved, is_new

    def set_status(self, user_id: int, status: str) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE user_demands_v3 SET status=?, updated_at=CURRENT_TIMESTAMP WHERE user_id=?",
                (str(status), int(user_id)),
            )
            conn.commit()

    def mark_blocked(self, user_id: int) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE user_demands_v3 SET blocked=1, updated_at=CURRENT_TIMESTAMP WHERE user_id=?", (int(user_id),))
            conn.commit()

    def active_demands(self) -> list[Demand]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM user_demands_v3 WHERE status='active' AND blocked=0 ORDER BY demand_id").fetchall()
        return [self._row(r) for r in rows]

    # ---- push bookkeeping
    def state(self, key: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM demand_push_state_v3 WHERE key=?", (key,)).fetchone()
        return None if row is None else str(row["value"])

    def set_state(self, key: str, value: object) -> None:
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO demand_push_state_v3(key, value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )
            conn.commit()

    def already_pushed(self, user_id: int, listing_id: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM demand_pushes_v3 WHERE user_id=? AND listing_id=?", (int(user_id), str(listing_id))
            ).fetchone()
        return row is not None

    def pushes_today(self, user_id: int, *, now: datetime | None = None) -> int:
        current = (now or datetime.now(timezone.utc)).astimezone(PHNOM_PENH)
        start_local = current.replace(hour=0, minute=0, second=0, microsecond=0)
        start_utc = start_local.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        with self._connect() as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM demand_pushes_v3 WHERE user_id=? AND status='sent' AND created_at>=?",
                (int(user_id), start_utc),
            ).fetchone()
        return int(row[0])

    def record_push(self, user_id: int, listing_id: str, public_listing_id: str, publication_row_id: int | None, status: str, detail: str = "") -> None:
        with self._connect() as conn:
            conn.execute(
                """INSERT INTO demand_pushes_v3(user_id, listing_id, public_listing_id, publication_row_id, status, detail)
                   VALUES (?,?,?,?,?,?) ON CONFLICT(user_id, listing_id) DO NOTHING""",
                (int(user_id), str(listing_id), str(public_listing_id), publication_row_id, status, detail[:300]),
            )
            conn.commit()

    def new_publications(self, after_row_id: int, channel_chat_id: str) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """SELECT p.id AS publication_row_id, p.listing_id, p.channel_message_id, p.published_at,
                          k.cover_path, k.gallery_json, k.offer_id,
                          l.public_listing_id, l.project_name, l.property_type, l.property_subtype,
                          l.public_location_key, l.public_location_display, l.canonical_area_display,
                          l.layout, l.bedrooms, l.inventory_status,
                          o.offer_type, o.monthly_rent_usd, o.deposit_terms, o.payment_terms, o.contract_term
                   FROM publication_instances p
                   JOIN publication_packages_v3 k ON k.package_id=p.package_id
                   JOIN listings_v3 l ON l.listing_id=p.listing_id
                   LEFT JOIN listing_offers o ON o.offer_id=p.offer_id
                   WHERE p.id > ? AND p.publish_status='published' AND p.platform='telegram'
                     AND p.channel_chat_id=?
                   ORDER BY p.id ASC""",
                (int(after_row_id), str(channel_chat_id)),
            ).fetchall()
        return [dict(r) for r in rows]

    def max_publication_row_id(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COALESCE(MAX(id), 0) FROM publication_instances").fetchone()
        return int(row[0] or 0)


# ---------------- matching ----------------

def _listing_text(listing: dict[str, Any]) -> str:
    parts = [
        listing.get("project_name"),
        listing.get("public_location_key"),
        listing.get("public_location_display"),
        listing.get("canonical_area_display"),
    ]
    return " ".join(str(p) for p in parts if p).lower()


def area_matches(demand: Demand, listing: dict[str, Any]) -> bool:
    areas = [a for a in demand.areas if a]
    if not areas:
        return True
    text = _listing_text(listing)
    for code in areas:
        if code == "other":
            custom = demand.custom_area.strip().lower()
            if custom:
                if custom in text:
                    return True
            elif not any(tok in text for tok in KNOWN_AREA_TOKENS):
                return True
            continue
        tokens = next((toks for c, _, toks in AREA_OPTIONS if c == code), ())
        if any(tok in text for tok in tokens):
            return True
    return False


def budget_matches(demand: Demand, rent: Any, *, tolerance: float = BUDGET_TOLERANCE) -> bool:
    lo, hi = BUDGET_RANGE.get(demand.budget_code, (None, None))
    if lo is None and hi is None:
        return True
    if rent in (None, ""):
        return False
    value = float(rent)
    if lo is not None and value < lo * (1 - tolerance):
        return False
    if hi is not None and value > hi * (1 + tolerance):
        return False
    return True


def _bedrooms(listing: dict[str, Any]) -> int | None:
    raw = listing.get("bedrooms")
    try:
        if raw not in (None, ""):
            return int(raw)
    except Exception:
        pass
    layout = str(listing.get("layout") or "")
    digits = ""
    for ch in layout:
        if ch.isdigit():
            digits += ch
        elif digits:
            break
    return int(digits) if digits else None


def layout_matches(demand: Demand, listing: dict[str, Any]) -> bool:
    layouts = [l for l in demand.layouts if l and l != "any"]
    if not layouts:
        return True
    kind = " ".join(str(listing.get(k) or "") for k in ("property_type", "property_subtype", "layout"))
    beds = _bedrooms(listing)
    for code in layouts:
        if code == "villa" and ("别墅" in kind or "排屋" in kind or "联排" in kind):
            return True
        if code == "studio" and (beds == 0 or any(w in kind for w in ("单间", "开间", "studio", "Studio"))):
            return True
        if code == "1br" and beds == 1:
            return True
        if code == "2br" and beds == 2:
            return True
        if code == "3br" and beds is not None and beds >= 3:
            return True
    return False


def demand_matches(demand: Demand, listing: dict[str, Any]) -> bool:
    if str(listing.get("offer_type") or "rent") != "rent":
        return False
    if str(listing.get("inventory_status") or "active") not in {"active", "reserved", "pending"}:
        return False
    return (
        area_matches(demand, listing)
        and budget_matches(demand, listing.get("monthly_rent_usd"))
        and layout_matches(demand, listing)
    )


def summary_lines(demand: Demand) -> list[str]:
    lines = [
        f"📍 区域：{demand.areas_label()}",
        f"💰 预算：{demand.budget_label()}",
        f"🛏 户型：{demand.layouts_label()}",
    ]
    if demand.move_in_label():
        lines.append(f"📅 入住：{demand.move_in_label()}")
    if demand.note:
        lines.append(f"📝 备注：{demand.note}")
    lines.append(f"状态：{demand.status_label()}")
    return lines


__all__ = [
    "AREA_OPTIONS", "BUDGET_OPTIONS", "LAYOUT_OPTIONS", "MOVEIN_OPTIONS",
    "Demand", "DemandRepository", "ensure_demand_schema",
    "area_matches", "budget_matches", "layout_matches", "demand_matches", "summary_lines",
    "DAILY_PUSH_LIMIT",
]
