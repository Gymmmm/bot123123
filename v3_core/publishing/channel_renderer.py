"""Final V3 public channel caption renderer.

The renderer consumes already materialized listing/offer facts and emits only
public information. It performs no DB lookup and never exposes internal ids.
"""
from __future__ import annotations

import re
from typing import Any

from .formatting import display_floor, display_layout, display_property_type
from .channel_contract import build_bot_start_url
from .public_ids import normalize_public_id

_EMPTY_FACTS = {
    "", "—", "-", "--", "暂无", "[暂无]", "未知", "待确认", "待定", "none", "null", "unknown",
}
_GENERIC_HEADINGS = {"侨联地产", "侨联精选", "精选房源", "优质房源", "房源", "金边房源"}

_CHANNEL_STATUS_PRESENTATION = {
    "active": ("🟢", "当前可预约"),
    "reserved": ("🟡", "已有预约，仍可预约"),
    "high_demand": ("🟠", "预约较多"),
    "pending": ("🔵", "房态确认中"),
    "rented": ("🔴", "已租出"),
    "inactive": ("⚫", "已下架"),
    "offline": ("⚫", "已下架"),
    "withdrawn": ("⚫", "已下架"),
}


def channel_status_presentation(status: object) -> tuple[str, str]:
    return _CHANNEL_STATUS_PRESENTATION.get(
        str(status or "").strip().lower(),
        ("🔵", "房态确认中"),
    )


def _clean(value: Any, limit: int = 40) -> str:
    text = re.sub(r"\s+", " ", str(value or "").strip()).replace("|", "｜")
    if text.lower() in _EMPTY_FACTS or text in _EMPTY_FACTS:
        return ""
    return text[:limit]


def _display_size(value: Any) -> str:
    raw = _clean(value, 18)
    if not raw:
        return ""
    normalized = raw.replace("平方米", "㎡").replace("平米", "㎡")
    normalized = re.sub(r"(?<=\d)平$", "㎡", normalized)
    if re.fullmatch(r"\d+(?:\.\d+)?", normalized):
        normalized += "㎡"
    return normalized


def _normalize_contract(value: Any) -> str:
    text = _clean(value, 20)
    if not text:
        return ""
    return re.sub(r"^(?:租期|合同)\s*[:：]?\s*", "", text)


def _status_line(status: str, public_id: str) -> str:
    icon, label = channel_status_presentation(status)
    return f"{icon} {label}　{public_id}"


def _hashtag(value: str) -> str:
    text = re.sub(r"[^0-9A-Za-z\u4e00-\u9fff]+", "", str(value or "").strip())
    return f"#{text}" if text else ""


def _layout_tag(value: Any, property_type: Any = "") -> str:
    raw = _clean(display_layout(value, property_type), 20)
    if raw == "单间":
        return "单间"
    match = re.search(r"\d+房", raw)
    return match.group(0) if match else raw


def _price_tag(amount: int) -> str:
    if amount <= 0:
        return ""
    if amount <= 400:
        return "400以下"
    if amount <= 600:
        return "400至600"
    if amount <= 800:
        return "600至800"
    if amount <= 1200:
        return "800至1200"
    if amount <= 1500:
        return "1200至1500"
    return "1500以上"


def _user_bot_username() -> str:
    import os
    return str(os.environ.get("USER_BOT_USERNAME") or "XxxXiaopengbot").strip().lstrip("@")


def _lead_cta_line() -> str:
    url = build_bot_start_url(_user_bot_username(), "need")
    return f'🔔 没找到合适的？<a href="{url}">私信找房助手</a>留下预算和区域，新房源第一时间推给你'


def _channel_footer_line() -> str:
    import os
    channel = str(os.environ.get("CHANNEL_USERNAME") or os.environ.get("CHANNEL_ID") or "@Jinbianzufanz").strip().lstrip("@")
    if not channel or not channel.replace("_", "").isalnum():
        return ""
    return f'🏠 侨联地产 · <a href="https://t.me/{channel}">@{channel}</a>'


def _available_text(value: Any) -> str:
    text = _clean(value, 24)
    if not text:
        return ""
    text = text.strip("：: ，,。")
    if not text or text.lower() in _EMPTY_FACTS:
        return ""
    # Source captions sometimes put a utility allowance after 入住时间 (e.g. "1K以内").
    if re.search(r"\d\s*(?:k|K|$|美元|美金)|以内|电费|水费|物业", text) and not re.search(r"入住|随时|即可|号|月|日", text):
        return ""
    return text


def render_channel_caption(*, listing: dict[str, Any], offer: dict[str, Any], public_listing_id: object, status: str | None = None, adviser_note: str = "") -> str:
    """精简速读 caption: type/location, price + layout, payment/contract/availability, status.

    Unknown fields are omitted entirely (no placeholders, no empty lines).
    """
    public_id = normalize_public_id(public_listing_id)
    if not public_id:
        raise ValueError("valid public_listing_id is required")
    project = _clean(listing.get("project_name") or listing.get("project"), 28)
    area = _clean(listing.get("public_location_display") or listing.get("area"), 28)
    place = project if project and project not in _GENERIC_HEADINGS else area
    if project and area and area not in project and project not in area and len(project) + len(area) <= 22:
        place = f"{area}{project}" if area.endswith(("路", "区")) else place
    property_type = _clean(display_property_type(_clean(listing.get("property_subtype") or listing.get("property_type"), 24)), 24)
    raw_layout = listing.get("layout") or ""
    layout = _clean(display_layout(raw_layout, property_type), 20)
    offer_type = str(offer.get("offer_type") or "rent").strip().lower()
    if offer_type == "rent":
        price = offer.get("monthly_rent_usd")
    elif offer_type == "sale":
        price = offer.get("sale_price_usd")
    else:
        raise ValueError(f"unsupported offer_type:{offer_type}")
    try:
        amount = int(float(price or 0))
    except (TypeError, ValueError):
        amount = 0
    price_text = f"${amount:,}" + ("/月" if offer_type == "rent" else "") if amount > 0 else ""

    deal = "出租" if offer_type == "rent" else "出售"
    head_left = " · ".join(v for v in (deal, property_type) if v)
    heading = "｜".join(v for v in (head_left, place) if v)
    lines = [f"<b>{heading}</b>"]
    second = "　".join(v for v in ((f"<b>{price_text}</b>" if price_text else ""), layout) if v)
    if second:
        lines.append(second)
    if offer_type == "rent":
        deposit = _clean(offer.get("payment_terms") or offer.get("deposit_terms"), 20)
        contract = _normalize_contract(offer.get("contract_term"))
        if contract and not contract.startswith("合同"):
            contract = f"合同{contract}"
        available = _available_text(offer.get("available_date") or listing.get("available_date"))
        terms = " · ".join(v for v in (deposit, contract) if v)
        if available:
            terms = " · ".join(v for v in (terms, f"可入住：{available}") if v)
        if terms:
            lines.append(terms)
    effective_status = str(status if status is not None else listing.get("inventory_status") or "pending")
    lines.append(_status_line(effective_status, public_id))
    lines.append("")
    lines.append(_lead_cta_line())
    footer = _channel_footer_line()
    if footer:
        lines.append(footer)
    return "\n".join(lines).strip()[:1024]


__all__ = ["channel_status_presentation", "render_channel_caption"]
