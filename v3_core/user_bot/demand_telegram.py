"""Telegram dialog, commands and push job for rental demand registration."""
from __future__ import annotations

from html import escape
import logging
from pathlib import Path
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.constants import ParseMode

from v3_core.publishing.channel_contract import build_bot_start_url

from .admin_notifications import AdminNotification, TelegramAdminNotifier
from .demand_store import (
    AREA_OPTIONS,
    BUDGET_OPTIONS,
    DAILY_PUSH_LIMIT,
    LAYOUT_OPTIONS,
    MOVEIN_OPTIONS,
    Demand,
    DemandRepository,
    demand_matches,
    summary_lines,
)

logger = logging.getLogger(__name__)

SESSION_KEY = "v3_demand_dialog"
PREFIX = "v3d:"


def _kb(rows):
    return InlineKeyboardMarkup(rows)


def _btn(label: str, action: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(label, callback_data=PREFIX + action)


def _draft(user_data: dict) -> dict:
    draft = user_data.get(SESSION_KEY)
    if not isinstance(draft, dict):
        draft = {"step": "", "areas": [], "layouts": [], "budget": "", "move_in": "", "note": "", "custom_area": ""}
        user_data[SESSION_KEY] = draft
    return draft


def area_view(draft: dict):
    chosen = set(draft.get("areas") or [])
    buttons = [_btn(("✅ " if code in chosen else "") + label, "area:" + code) for code, label, _ in AREA_OPTIONS]
    rows = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
    rows.append([_btn("➡️ 选好了，下一步", "area:done")])
    text = (
        "🔔 <b>登记找房需求</b>（1/5）\n\n"
        "想住哪些区域？可以多选，选好后点「➡️ 选好了，下一步」。\n"
        "有合适的新房源上架时，我会第一时间推给你。"
    )
    return text, _kb(rows)


def budget_view():
    buttons = [_btn(label, "budget:" + code) for code, label, _, _ in BUDGET_OPTIONS]
    rows = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
    rows.append([_btn("⬅️ 返回改区域", "back:area")])
    return "🔔 <b>登记找房需求</b>（2/5）\n\n每月预算大概多少？", _kb(rows)


def layout_view(draft: dict):
    chosen = set(draft.get("layouts") or [])
    buttons = [_btn(("✅ " if code in chosen else "") + label, "layout:" + code) for code, label in LAYOUT_OPTIONS]
    rows = [buttons[i:i + 3] for i in range(0, len(buttons), 3)]
    rows.append([_btn("➡️ 选好了，下一步", "layout:done")])
    rows.append([_btn("⬅️ 返回改预算", "back:budget")])
    return "🔔 <b>登记找房需求</b>（3/5）\n\n想要什么户型？可以多选。", _kb(rows)


def movein_view():
    rows = [[_btn(label, "movein:" + code) for code, label in MOVEIN_OPTIONS]]
    rows.append([_btn("⬅️ 返回改户型", "back:layout")])
    return "🔔 <b>登记找房需求</b>（4/5）\n\n什么时候入住？", _kb(rows)


def note_view():
    return (
        "🔔 <b>登记找房需求</b>（5/5）\n\n还有其他要求吗？直接打字发给我，比如「要养宠物」「要有泳池」。",
        _kb([[_btn("跳过", "note:skip")]]),
    )


def custom_area_view():
    return (
        "请直接打字告诉我你想住的其他区域。",
        _kb([[_btn("跳过", "custom:skip")]]),
    )


def summary_view(demand: Demand, *, saved_prefix: str = ""):
    head = saved_prefix or "🔔 <b>我的找房需求</b>"
    lines = [head, ""] + [escape(line) for line in summary_lines(demand)]
    if demand.status == "active":
        lines += ["", "有匹配的新租房房源上架时，我会私信推给你。"]
    elif demand.status == "paused":
        lines += ["", "推送已暂停，点「▶️ 恢复推送」可以重新开启。"]
    toggle = _btn("⏸ 暂停推送", "pause") if demand.status == "active" else _btn("▶️ 恢复推送", "resume")
    rows = [[_btn("✏️ 修改", "edit"), toggle], [_btn("🗑 删除", "delete")]]
    return "\n".join(lines), _kb(rows)


def _user_fields(update: Any):
    user = getattr(update, "effective_user", None)
    uid = int(getattr(user, "id", 0) or 0)
    username = str(getattr(user, "username", "") or "")
    name = str(getattr(user, "full_name", "") or "")
    return uid, username, name


async def open_demand_entry(update: Any, context: Any, repo: DemandRepository, *, edit: bool = False) -> None:
    uid, _, _ = _user_fields(update)
    existing = repo.get(uid)
    if existing is not None and not edit:
        text, markup = summary_view(existing)
        target = getattr(update, "callback_query", None)
        if target is not None:
            await target.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        else:
            await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return
    draft = {"step": "area", "areas": [], "layouts": [], "budget": "", "move_in": "", "note": "", "custom_area": ""}
    if existing is not None:
        draft.update(areas=list(existing.areas), layouts=list(existing.layouts), budget=existing.budget_code,
                     move_in=existing.move_in, note=existing.note, custom_area=existing.custom_area)
    context.user_data[SESSION_KEY] = draft
    text, markup = area_view(draft)
    target = getattr(update, "callback_query", None)
    if edit and target is not None:
        await target.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
    else:
        await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)


async def mydemand_command(update: Any, context: Any, repo: DemandRepository) -> None:
    uid, _, _ = _user_fields(update)
    demand = repo.get(uid)
    if demand is None:
        await update.effective_message.reply_text(
            "你还没有登记找房需求。",
            reply_markup=_kb([[_btn("🔔 登记找房需求", "start")]]),
        )
        return
    text, markup = summary_view(demand)
    await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)


async def _notify_admin(admins, bot: Any, demand: Demand, *, is_new: bool) -> None:
    if admins is None:
        return
    who = escape(demand.display_name or "用户")
    if demand.username:
        who += " @" + escape(demand.username)
    lines = ["用户：" + who + "（ID " + str(demand.user_id) + "）"] + [escape(l) for l in summary_lines(demand)]
    if demand.username:
        lines.append('<a href="https://t.me/' + escape(demand.username) + '">联系用户</a>')
    try:
        await admins.send(bot, AdminNotification(title="新登记找房需求" if is_new else "找房需求已修改", lines=tuple(lines)))
    except Exception:
        logger.exception("demand admin notification failed")


async def _finish(target: Any, context: Any, repo: DemandRepository, update: Any, admins, *, edit: bool) -> None:
    uid, username, name = _user_fields(update)
    draft = _draft(context.user_data)
    demand = Demand(
        user_id=uid, username=username, display_name=name,
        areas=list(draft.get("areas") or []), custom_area=str(draft.get("custom_area") or ""),
        budget_code=str(draft.get("budget") or "any"), layouts=list(draft.get("layouts") or []),
        move_in=str(draft.get("move_in") or ""), note=str(draft.get("note") or "")[:200],
    )
    saved, is_new = repo.save(demand, source="demand_dialog")
    context.user_data.pop(SESSION_KEY, None)
    text, markup = summary_view(saved, saved_prefix="✅ <b>需求已登记</b>" if is_new else "✅ <b>需求已更新</b>")
    if edit:
        await target.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
    else:
        await target.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
    await _notify_admin(admins, getattr(context, "bot", None), saved, is_new=is_new)


async def handle_demand_callback(update: Any, context: Any, repo: DemandRepository, admins=None) -> None:
    query = update.callback_query
    data = str(query.data or "")[len(PREFIX):]
    uid, _, _ = _user_fields(update)
    draft = _draft(context.user_data)

    if data in {"start", "mine"}:
        await query.answer()
        if data == "mine":
            demand = repo.get(uid)
            if demand is None:
                await query.message.reply_text("你还没有登记找房需求。", reply_markup=_kb([[_btn("🔔 登记找房需求", "start")]]))
            else:
                text, markup = summary_view(demand)
                await query.message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
            return
        await open_demand_entry(update, context, repo, edit=False)
        return
    if data == "edit":
        await query.answer()
        await open_demand_entry(update, context, repo, edit=True)
        return
    if data in {"pause", "resume", "delete"}:
        if data == "delete":
            repo.set_status(uid, "deleted")
            context.user_data.pop(SESSION_KEY, None)
            await query.answer("已删除")
            await query.edit_message_text("🗑 已删除你的找房需求，不会再推送。", reply_markup=_kb([[_btn("🔔 重新登记", "start")]]))
            return
        repo.set_status(uid, "paused" if data == "pause" else "active")
        demand = repo.get(uid)
        await query.answer("已暂停推送" if data == "pause" else "已恢复推送")
        if demand is not None:
            text, markup = summary_view(demand)
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return

    if data.startswith("area:"):
        code = data.split(":", 1)[1]
        areas = list(draft.get("areas") or [])
        if code == "done":
            if not areas:
                await query.answer("请至少选择一个区域")
                return
            await query.answer()
            if "other" in areas and not draft.get("custom_area"):
                draft["step"] = "custom_area"
                text, markup = custom_area_view()
            else:
                draft["step"] = "budget"
                text, markup = budget_view()
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
            return
        if code in areas:
            areas.remove(code)
        else:
            areas.append(code)
        draft["areas"] = areas
        await query.answer()
        text, markup = area_view(draft)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return

    if data == "custom:skip":
        await query.answer()
        draft["step"] = "budget"
        text, markup = budget_view()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return

    if data.startswith("budget:"):
        draft["budget"] = data.split(":", 1)[1]
        draft["step"] = "layout"
        await query.answer()
        text, markup = layout_view(draft)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return

    if data.startswith("layout:"):
        code = data.split(":", 1)[1]
        layouts = list(draft.get("layouts") or [])
        if code == "done":
            if not layouts:
                await query.answer("请至少选择一个户型")
                return
            draft["step"] = "movein"
            await query.answer()
            text, markup = movein_view()
            await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
            return
        if code == "any":
            layouts = [] if "any" in layouts else ["any"]
        else:
            layouts = [l for l in layouts if l != "any"]
            if code in layouts:
                layouts.remove(code)
            else:
                layouts.append(code)
        draft["layouts"] = layouts
        await query.answer()
        text, markup = layout_view(draft)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return

    if data.startswith("movein:"):
        draft["move_in"] = data.split(":", 1)[1]
        draft["step"] = "note"
        await query.answer()
        text, markup = note_view()
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return

    if data == "note:skip":
        await query.answer()
        await _finish(query, context, repo, update, admins, edit=True)
        return

    if data.startswith("back:"):
        step = data.split(":", 1)[1]
        await query.answer()
        draft["step"] = step
        if step == "area":
            text, markup = area_view(draft)
        elif step == "budget":
            text, markup = budget_view()
        else:
            text, markup = layout_view(draft)
        await query.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return
    await query.answer()


async def handle_demand_text(update: Any, context: Any, repo: DemandRepository, admins=None) -> bool:
    user_data = getattr(context, "user_data", None)
    if not isinstance(user_data, dict):
        return False
    draft = user_data.get(SESSION_KEY)
    if not isinstance(draft, dict):
        return False
    step = draft.get("step")
    text = str(getattr(update.effective_message, "text", "") or "").strip()
    if step == "custom_area":
        draft["custom_area"] = text[:60]
        draft["step"] = "budget"
        view_text, markup = budget_view()
        await update.effective_message.reply_text(view_text, parse_mode=ParseMode.HTML, reply_markup=markup)
        return True
    if step == "note":
        draft["note"] = text[:200]
        await _finish(update.effective_message, context, repo, update, admins, edit=False)
        return True
    return False


def push_caption(listing: dict) -> str:
    kind = str(listing.get("property_subtype") or listing.get("property_type") or "").strip()
    place = str(listing.get("project_name") or listing.get("public_location_display") or "").strip()
    rent = listing.get("monthly_rent_usd")
    layout = str(listing.get("layout") or "").strip()
    lines = ["🔔 <b>有新房源符合你的找房需求</b>", ""]
    title = " · ".join(p for p in (kind, place) if p)
    lines.append("<b>出租 · " + escape(title) + "</b>" if title else "<b>出租</b>")
    price = "<b>$" + format(int(rent), ",") + "/月</b>" if rent not in (None, "") else ""
    second = "　".join(p for p in (price, escape(layout)) if p)
    if second:
        lines.append(second)
    terms = []
    pay = str(listing.get("payment_terms") or listing.get("deposit_terms") or "").strip()
    contract = str(listing.get("contract_term") or "").strip()
    if pay:
        terms.append(escape(pay))
    if contract:
        terms.append(escape(contract) if contract.startswith("合同") else "合同" + escape(contract))
    if terms:
        lines.append(" · ".join(terms))
    lines.append("编号 " + escape(str(listing.get("public_listing_id") or "")))
    return "\n".join(lines)


def push_keyboard(public_listing_id: str, bot_username: str) -> InlineKeyboardMarkup:
    pid = str(public_listing_id)

    def url(action: str) -> str:
        return build_bot_start_url(bot_username, "property_" + pid + "_" + action)

    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📸 看全部实拍", url=url("photos")), InlineKeyboardButton("📋 房源详情", url=url("details"))],
        [InlineKeyboardButton("📅 预约看房", url=url("book")), InlineKeyboardButton("💬 咨询这套", url=url("contact"))],
        [_btn("🔔 我的找房需求", "mine")],
    ])


def _is_blocked_error(exc: Exception) -> bool:
    text = str(exc).lower()
    return "blocked" in text or "deactivated" in text or "chat not found" in text


async def run_demand_push(bot: Any, repo: DemandRepository, *, channel_chat_id: str, bot_username: str, dry_run: bool = False) -> list:
    """Scan newly published rental posts and DM matching active demands."""
    cursor = repo.state("last_publication_row_id")
    if cursor is None:
        # First run: do not push listings published before this feature existed.
        repo.set_state("last_publication_row_id", repo.max_publication_row_id())
        return []
    results = []
    publications = repo.new_publications(int(cursor), channel_chat_id)
    demands = repo.active_demands()
    for pub in publications:
        row_id = int(pub["publication_row_id"])
        if str(pub.get("offer_type") or "") != "rent":
            if not dry_run:
                repo.set_state("last_publication_row_id", row_id)
            continue
        retry = False
        for demand in demands:
            if not demand_matches(demand, pub):
                continue
            if repo.already_pushed(demand.user_id, str(pub["listing_id"])):
                results.append({"user_id": demand.user_id, "listing": pub["public_listing_id"], "result": "dedup"})
                continue
            if repo.pushes_today(demand.user_id) >= DAILY_PUSH_LIMIT:
                results.append({"user_id": demand.user_id, "listing": pub["public_listing_id"], "result": "rate_limited"})
                continue
            caption = push_caption(pub)
            keyboard = push_keyboard(str(pub["public_listing_id"]), bot_username)
            if dry_run:
                results.append({"user_id": demand.user_id, "listing": pub["public_listing_id"], "result": "would_send", "caption": caption, "cover": pub.get("cover_path")})
                continue
            try:
                cover = Path(str(pub.get("cover_path") or ""))
                if cover.is_file():
                    with cover.open("rb") as handle:
                        await bot.send_photo(chat_id=demand.user_id, photo=handle, caption=caption, parse_mode=ParseMode.HTML, reply_markup=keyboard)
                else:
                    await bot.send_message(chat_id=demand.user_id, text=caption, parse_mode=ParseMode.HTML, reply_markup=keyboard)
                repo.record_push(demand.user_id, str(pub["listing_id"]), str(pub["public_listing_id"]), row_id, "sent")
                results.append({"user_id": demand.user_id, "listing": pub["public_listing_id"], "result": "sent"})
            except Exception as exc:
                if _is_blocked_error(exc):
                    repo.mark_blocked(demand.user_id)
                    repo.record_push(demand.user_id, str(pub["listing_id"]), str(pub["public_listing_id"]), row_id, "blocked", str(exc))
                    results.append({"user_id": demand.user_id, "listing": pub["public_listing_id"], "result": "blocked"})
                else:
                    retry = True
                    logger.warning("demand push failed user=%s: %s", demand.user_id, exc)
                    results.append({"user_id": demand.user_id, "listing": pub["public_listing_id"], "result": "failed", "error": str(exc)})
        if retry:
            break
        if not dry_run:
            repo.set_state("last_publication_row_id", row_id)
    return results


__all__ = [
    "SESSION_KEY", "PREFIX", "open_demand_entry", "mydemand_command",
    "handle_demand_callback", "handle_demand_text", "run_demand_push",
    "push_caption", "push_keyboard",
]
