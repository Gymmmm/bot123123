import asyncio
import sqlite3
from types import SimpleNamespace

import pytest

from v3_core.user_bot.demand_store import (
    Demand,
    DemandRepository,
    area_matches,
    budget_matches,
    demand_matches,
    layout_matches,
)
from v3_core.user_bot import demand_telegram as dt


def _db(tmp_path):
    path = tmp_path / "d.sqlite3"
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE listings_v3 (listing_id TEXT PRIMARY KEY, public_listing_id TEXT, project_name TEXT,
            property_type TEXT, property_subtype TEXT, public_location_key TEXT, public_location_display TEXT,
            canonical_area_display TEXT, layout TEXT, bedrooms INTEGER, inventory_status TEXT);
        CREATE TABLE listing_offers (offer_id TEXT PRIMARY KEY, listing_id TEXT, offer_type TEXT, monthly_rent_usd INTEGER,
            deposit_terms TEXT, payment_terms TEXT, contract_term TEXT);
        CREATE TABLE publication_packages_v3 (package_id TEXT PRIMARY KEY, cover_path TEXT, gallery_json TEXT, offer_id TEXT);
        CREATE TABLE publication_instances (id INTEGER PRIMARY KEY AUTOINCREMENT, package_id TEXT, listing_id TEXT,
            offer_id TEXT, platform TEXT, channel_chat_id TEXT, channel_message_id TEXT, publish_status TEXT, published_at TEXT);
        """
    )
    conn.commit()
    conn.close()
    return path


def _publish(path, listing_id, *, rent=1000, offer_type="rent", location="一号路炳发", key="一号路", subtype="双拼别墅", ptype="别墅", beds=4, layout="4房5卫", status="active", channel="@Jinbianzufanz"):
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO listings_v3 VALUES (?,?,?,?,?,?,?,?,?,?,?)", (listing_id, "QL-" + listing_id, "", ptype, subtype, key, location, "", layout, beds, status))
    conn.execute("INSERT INTO listing_offers VALUES (?,?,?,?,?,?,?)", ("O-" + listing_id, listing_id, offer_type, rent, "押2付1", "押2付1", "1年"))
    conn.execute("INSERT INTO publication_packages_v3 VALUES (?,?,?,?)", ("P-" + listing_id, "", "[]", "O-" + listing_id))
    conn.execute("INSERT INTO publication_instances(package_id, listing_id, offer_id, platform, channel_chat_id, channel_message_id, publish_status) VALUES (?,?,?,?,?,?,?)",
                 ("P-" + listing_id, listing_id, "O-" + listing_id, "telegram", channel, "1", "published"))
    conn.commit()
    conn.close()


LISTING = dict(offer_type="rent", monthly_rent_usd=1000, public_location_key="一号路", public_location_display="一号路炳发",
               project_name="", property_type="别墅", property_subtype="双拼别墅", layout="4房5卫", bedrooms=4, inventory_status="active")


def test_area_matching_aliases_and_other():
    assert area_matches(Demand(1, areas=["penghuoth"]), LISTING)
    assert not area_matches(Demand(1, areas=["bkk1"]), LISTING)
    assert area_matches(Demand(1, areas=["bkk1", "penghuoth"]), LISTING)
    assert area_matches(Demand(1, areas=["hunsen"]), dict(LISTING, public_location_key="洪森大道", public_location_display="60米大道"))
    assert area_matches(Demand(1, areas=["other"]), dict(LISTING, public_location_key="", public_location_display="德崇机场方向"))
    assert not area_matches(Demand(1, areas=["other"]), LISTING)
    assert area_matches(Demand(1, areas=["other"], custom_area="机场"), dict(LISTING, public_location_display="德崇机场方向"))


def test_budget_tolerance_15_percent():
    d = Demand(1, budget_code="b3")  # 800-1200
    assert budget_matches(d, 1000)
    assert budget_matches(d, 1350)      # 1200 * 1.15 = 1380
    assert not budget_matches(d, 1400)
    assert budget_matches(d, 700)       # 800 * 0.85 = 680
    assert not budget_matches(d, 650)
    assert budget_matches(Demand(1, budget_code="b1"), 560)
    assert not budget_matches(Demand(1, budget_code="b1"), 600)
    assert budget_matches(Demand(1, budget_code="any"), 9999)
    assert not budget_matches(d, None)


def test_layout_matching():
    assert layout_matches(Demand(1, layouts=["villa"]), LISTING)
    assert layout_matches(Demand(1, layouts=["3br"]), LISTING)
    assert not layout_matches(Demand(1, layouts=["1br"]), LISTING)
    assert layout_matches(Demand(1, layouts=["1br", "villa"]), LISTING)
    assert layout_matches(Demand(1, layouts=["any"]), LISTING)
    apt = dict(LISTING, property_type="公寓", property_subtype="", layout="2房1卫", bedrooms=2)
    assert layout_matches(Demand(1, layouts=["2br"]), apt)
    assert not layout_matches(Demand(1, layouts=["villa"]), apt)


def test_sale_and_offline_never_match():
    d = Demand(1, areas=["penghuoth"], budget_code="b3", layouts=["villa"])
    assert demand_matches(d, LISTING)
    assert not demand_matches(d, dict(LISTING, offer_type="sale"))
    assert not demand_matches(d, dict(LISTING, inventory_status="rented"))


class FakeBot:
    def __init__(self, blocked=()):
        self.sent = []
        self.blocked = set(blocked)

    async def send_message(self, **kwargs):
        if kwargs["chat_id"] in self.blocked:
            raise RuntimeError("Forbidden: bot was blocked by the user")
        self.sent.append(kwargs)

    async def send_photo(self, **kwargs):
        return await self.send_message(**kwargs)


def test_push_matches_dedups_and_skips_sales(tmp_path):
    path = _db(tmp_path)
    repo = DemandRepository(path)
    repo.set_state("last_publication_row_id", 0)
    repo.save(Demand(11, areas=["penghuoth"], budget_code="b3", layouts=["villa"]))
    repo.save(Demand(12, areas=["bkk1"], budget_code="b3", layouts=["villa"]))
    _publish(path, "a")
    _publish(path, "s", offer_type="sale")
    bot = FakeBot()
    results = asyncio.run(dt.run_demand_push(bot, repo, channel_chat_id="@Jinbianzufanz", bot_username="XxxXiaopengbot"))
    assert [r["user_id"] for r in results if r["result"] == "sent"] == [11]
    assert len(bot.sent) == 1
    labels = [b.text for row in bot.sent[0]["reply_markup"].inline_keyboard for b in row]
    assert labels[:4] == ["📸 看全部实拍", "📋 房源详情", "📅 预约看房", "💬 咨询这套"]
    # Re-publishing the same listing does not push twice.
    conn = sqlite3.connect(path)
    conn.execute("INSERT INTO publication_instances(package_id, listing_id, offer_id, platform, channel_chat_id, channel_message_id, publish_status) VALUES ('P-a','a','O-a','telegram','@Jinbianzufanz','2','published')")
    conn.commit()
    conn.close()
    results = asyncio.run(dt.run_demand_push(bot, repo, channel_chat_id="@Jinbianzufanz", bot_username="XxxXiaopengbot"))
    assert any(r["result"] == "dedup" for r in results)
    assert len(bot.sent) == 1


def test_first_run_does_not_push_history(tmp_path):
    path = _db(tmp_path)
    _publish(path, "old")
    repo = DemandRepository(path)
    repo.save(Demand(11, areas=["penghuoth"]))
    bot = FakeBot()
    assert asyncio.run(dt.run_demand_push(bot, repo, channel_chat_id="@Jinbianzufanz", bot_username="XxxXiaopengbot")) == []
    assert bot.sent == []


def test_daily_limit_pause_and_blocked(tmp_path):
    path = _db(tmp_path)
    repo = DemandRepository(path)
    repo.set_state("last_publication_row_id", 0)
    repo.save(Demand(21, areas=["penghuoth"]))
    repo.save(Demand(22, areas=["penghuoth"]))
    repo.set_status(22, "paused")
    repo.save(Demand(23, areas=["penghuoth"]))
    for i in range(7):
        _publish(path, "l%d" % i)
    bot = FakeBot(blocked={23})
    results = asyncio.run(dt.run_demand_push(bot, repo, channel_chat_id="@Jinbianzufanz", bot_username="XxxXiaopengbot"))
    assert sum(1 for r in results if r["user_id"] == 21 and r["result"] == "sent") == 5
    assert sum(1 for r in results if r["user_id"] == 21 and r["result"] == "rate_limited") == 2
    assert not any(r["user_id"] == 22 for r in results)
    assert repo.get(23).blocked == 1
    assert sum(1 for s in bot.sent if s["chat_id"] == 23) == 0


def test_schema_is_additive(tmp_path):
    path = _db(tmp_path)
    DemandRepository(path)
    DemandRepository(path)
    conn = sqlite3.connect(path)
    names = {r[0] for r in conn.execute("select name from sqlite_master where type='table'")}
    assert {"user_demands_v3", "demand_pushes_v3", "demand_push_state_v3", "listings_v3"} <= names
