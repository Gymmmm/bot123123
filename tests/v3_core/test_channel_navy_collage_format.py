
"""Channel format decided 2026-12-31: navy hero collage cover, 精简速读 caption, 4 buttons."""
from PIL import Image

from v3_core.inventory.canonical_facts import canonicalize_source
from v3_core.media.hero_collage_cover import HeroCoverData, channel_cover_style, render_hero_collage
from v3_core.publishing.channel_contract import official_channel_action_urls, official_channel_button_spec
from v3_core.publishing.channel_renderer import render_channel_caption


def _photo(path, size, color):
    Image.new("RGB", size, color).save(path)
    return str(path)


def test_cover_styles_and_photo_counts(tmp_path, monkeypatch):
    monkeypatch.delenv("QIAOLIAN_CHANNEL_COVER_STYLE", raising=False)
    assert channel_cover_style() == "navy_card"
    assert channel_cover_style("ref1") == "dark_villa"
    assert channel_cover_style("ref3") == "left_column"
    monkeypatch.setenv("QIAOLIAN_CHANNEL_COVER_STYLE", "ref3")
    assert channel_cover_style() == "left_column"
    photos = [
        _photo(tmp_path / f"p{i}.jpg", (1200, 800) if i % 2 == 0 else (800, 1200), (90 + i * 20, 120, 150))
        for i in range(7)
    ]
    data = HeroCoverData(title="金边炳发城国际社区一期超长项目名称测试", layout="4房5卫", property_type="双拼别墅",
                         price="$12,500", furniture="全家具", payment="押2付1", contract="合同1年")
    for style in ("navy_card", "dark_villa", "left_column"):
        for count in (1, 2, 3, 4, 7):
            out = tmp_path / f"{style}_{count}.jpg"
            render_hero_collage(photos=photos[:count], output_path=out, data=data, style=style, total_photos=count)
            with Image.open(out) as im:
                assert im.size == (1500, 1000)
    # missing fields render without error
    render_hero_collage(photos=photos[:1], output_path=tmp_path / "empty.jpg", data=HeroCoverData(), style="navy_card")


def test_caption_short_and_omits_unknown_fields():
    listing = {"project_name": "", "public_location_display": "一号路炳发城", "property_type": "别墅",
               "property_subtype": "双拼别墅", "layout": "4房5卫", "inventory_status": "active"}
    offer = {"offer_type": "rent", "monthly_rent_usd": 1000, "payment_terms": "押2付1", "contract_term": "1年",
             "available_date": "随时"}
    text = render_channel_caption(listing=listing, offer=offer, public_listing_id="QL-PP-T3A2")
    assert "<b>出租 · 双拼别墅｜一号路炳发城</b>" in text
    assert "<b>$1,000/月</b>　4房5卫" in text
    assert "押2付1 · 合同1年 · 可入住：随时" in text
    assert "🟢 当前可预约　QL-PP-T3A2" in text
    assert "start=need" in text and "@Jinbianzufanz" in text
    assert "未知" not in text and "\n\n\n" not in text
    sparse = render_channel_caption(listing={**listing, "layout": ""}, offer={"offer_type": "rent", "monthly_rent_usd": 800},
                                    public_listing_id="QL-PP-T3A2")
    assert "合同" not in sparse and "押" not in sparse and "可入住" not in sparse
    assert "\n\n🔔" in sparse


def test_buttons_include_photos_count():
    actions = official_channel_action_urls("XxxXiaopengbot", "QL-PP-T3A2")
    rows = official_channel_button_spec(actions, inventory_status="active", photo_count=6)
    labels = [label for row in rows for label, _ in row]
    assert labels == ["📸 看全部实拍（6张）", "📋 房源详情", "📅 预约看房", "💬 咨询这套"]
    assert rows[0][0][1].endswith("property_QL-PP-T3A2_photos")


def test_dot_thousands_sale_price_does_not_conflict_with_rent():
    facts = canonicalize_source("排屋 · #1号路炳发\n租金价格：750$\n出售价格：165.000$\n房间情况：4房5卫\n合同期限：1年/押2付1")
    assert facts["monthly_rent_usd"] == 750
    assert facts["price_status"] == "confirmed"
    assert facts["sale_price_usd"] == 165000
    assert facts["contract_term_display"] == "1年"
    facts = canonicalize_source("独栋别墅 · #1号路炳发\n租金价格：5500$\n出售价格：1.800.000$\n房间情况：7+1房8卫")
    assert facts["monthly_rent_usd"] == 5500 and facts["sale_price_usd"] == 1800000
