
"""Full-bleed hero collage covers in the navy reference style (Gym 2026-12-31).

Three selectable styles, all built on one collage idea: a large hero photo
(~70% of the canvas width) plus a column of smaller photos on the right, with
the reference text treatment drawn over the hero. One photo renders hero only;
two or three photos adapt the thumbnail column.

* navy_card   (default, ref2): navy gradient band top-left with the 侨联地产
  lockup, frosted navy info card at the bottom of the hero.
* dark_villa  (ref1): dark gradients, gold lockup, price badge top-right,
  dark info bar with fact cells at the bottom of the hero.
* left_column (ref3): dark text column on the left with lockup, big title,
  layout pill and facts; white price card at the bottom-right of the hero.

The last thumbnail carries a +N badge when the album has more photos than the
cover shows. Missing facts are omitted, never printed as placeholders.
"""
from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from PIL import Image, ImageDraw, ImageFilter, ImageFont, ImageOps, ImageStat

CANVAS = (1500, 1000)
GAP = 8

STYLE_NAVY = "navy_card"
STYLE_DARK = "dark_villa"
STYLE_LEFT = "left_column"
STYLES = (STYLE_NAVY, STYLE_DARK, STYLE_LEFT)
STYLE_ALIASES = {
    "ref2": STYLE_NAVY, "navy": STYLE_NAVY, "navy_card": STYLE_NAVY,
    "ref1": STYLE_DARK, "dark": STYLE_DARK, "dark_villa": STYLE_DARK,
    "ref3": STYLE_LEFT, "left": STYLE_LEFT, "left_column": STYLE_LEFT,
}
ENV_STYLE = "QIAOLIAN_CHANNEL_COVER_STYLE"

NAVY = (22, 38, 84)
NAVY_DEEP = (12, 22, 54)
GOLD = (214, 184, 120)
GOLD_LIGHT = (236, 210, 150)
WHITE = (255, 255, 255)
BLUE = (36, 78, 170)

_ROOT = Path(__file__).resolve().parents[2]
_FONT_DIR = _ROOT / "assets" / "fonts"
_EMPTY = {"", "-", "--", "—", "未知", "待确认", "待定", "暂无", "none", "null", "unknown"}


def channel_cover_style(value: object = None) -> str:
    raw = str(value if value not in (None, "") else os.environ.get(ENV_STYLE, "")).strip().lower()
    return STYLE_ALIASES.get(raw, STYLE_NAVY)


@dataclass
class HeroCoverData:
    title: str = ""
    layout: str = ""
    property_type: str = ""
    price: str = ""
    price_suffix: str = "/月"
    size: str = ""
    floor: str = ""
    furniture: str = ""
    features: list = field(default_factory=list)
    payment: str = ""
    contract: str = ""
    location: str = ""


def _clean(value: object, limit: int = 40) -> str:
    text = " ".join(str(value or "").split())
    return "" if text.lower() in _EMPTY else text[:limit]


def _font(weight: str, size: int):
    name = {"bold": "NotoSansSC-Bold.otf", "medium": "NotoSansSC-Medium.otf"}.get(weight, "NotoSansSC-Regular.otf")
    for path in (_FONT_DIR / name, Path("/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc")):
        try:
            return ImageFont.truetype(str(path), int(size))
        except OSError:
            continue
    return ImageFont.load_default()


def _tw(draw, text: str, font) -> int:
    box = draw.textbbox((0, 0), text, font=font)
    return box[2] - box[0]


def _fit_font(draw, text: str, weight: str, start: int, minimum: int, max_width: int):
    size = int(start)
    while size > minimum and _tw(draw, text, _font(weight, size)) > max_width:
        size -= 2
    font = _font(weight, size)
    if _tw(draw, text, font) <= max_width:
        return text, font
    trimmed = text
    while trimmed and _tw(draw, trimmed + "…", font) > max_width:
        trimmed = trimmed[:-1]
    return (trimmed + "…") if trimmed else "", font


def _open(path) -> Image.Image | None:
    try:
        with Image.open(path) as raw:
            image = ImageOps.exif_transpose(raw).convert("RGB")
            image.load()
            return image
    except Exception:
        return None


def _fill(image: Image.Image, size, focus=(0.5, 0.45)) -> Image.Image:
    tw, th = size
    scale = max(tw / image.width, th / image.height)
    resized = image.resize((max(tw, round(image.width * scale)), max(th, round(image.height * scale))), Image.Resampling.LANCZOS)
    left = int((resized.width - tw) * focus[0])
    top = int((resized.height - th) * focus[1])
    return resized.crop((left, top, left + tw, top + th))


def _hero_fill(image: Image.Image, size) -> Image.Image:
    tw, th = size
    if image.height > image.width * 1.15 and tw / th > 1.1:
        back = _fill(image, size).filter(ImageFilter.GaussianBlur(28))
        back = Image.blend(back, Image.new("RGB", size, (20, 24, 32)), 0.25)
        fw = max(1, round(image.width * th / image.height))
        front = image.resize((fw, th), Image.Resampling.LANCZOS)
        back.paste(front, ((tw - fw) // 2, 0))
        return back
    return _fill(image, size)


def _luminance(image: Image.Image) -> float:
    return float(ImageStat.Stat(image.convert("L").resize((64, 64))).mean[0])


def choose_hero(paths: list) -> int:
    images = [_open(p) for p in paths]
    if not images:
        return 0
    if images[0] is None:
        for i, im in enumerate(images):
            if im is not None:
                return i
        return 0
    first = _luminance(images[0])
    if first >= 85:
        return 0
    best, best_lum = 0, first
    for i, im in enumerate(images[1:], start=1):
        if im is None:
            continue
        lum = _luminance(im)
        if lum > best_lum:
            best, best_lum = i, lum
    return best if best_lum >= first + 30 else 0


def _logo(height: int, color) -> Image.Image | None:
    path = _ROOT / "media_pipeline" / "assets" / "qiaolian_logo_black_gold_lockup.png"
    try:
        with Image.open(path) as raw:
            image = raw.convert("RGBA")
    except OSError:
        return None
    bbox = image.getchannel("A").getbbox()
    if bbox:
        image = image.crop(bbox)
    tinted = Image.new("RGBA", image.size, tuple(color) + (0,))
    tinted.putalpha(image.getchannel("A"))
    width = max(1, round(image.width * height / image.height))
    return tinted.resize((width, height), Image.Resampling.LANCZOS)


def _gradient(size, color, *, direction: str, start_alpha: int, extent: float = 1.0) -> Image.Image:
    w, h = size
    layer = Image.new("RGBA", size, (0, 0, 0, 0))
    px = layer.load()
    vertical = direction in {"down", "up"}
    span = max(1, int((h if vertical else w) * extent))
    length = h if vertical else w
    alphas = []
    for i in range(length):
        pos = i if direction in {"down", "right"} else length - 1 - i
        alphas.append(int(start_alpha * max(0.0, 1.0 - pos / span)))
    for i, a in enumerate(alphas):
        if a <= 0:
            continue
        if vertical:
            for x in range(w):
                px[x, i] = tuple(color) + (a,)
        else:
            for y in range(h):
                px[i, y] = tuple(color) + (a,)
    return layer


def _icon(kind: str, size: int, color) -> Image.Image:
    s = size * 4
    im = Image.new("RGBA", (s, s), (0, 0, 0, 0))
    d = ImageDraw.Draw(im)
    c = tuple(color) + (255,)
    clear = (0, 0, 0, 0)
    if kind == "home":
        d.polygon([(s * .06, s * .5), (s * .5, s * .08), (s * .94, s * .5)], fill=c)
        d.rectangle((s * .18, s * .46, s * .82, s * .92), fill=c)
        d.rectangle((s * .41, s * .62, s * .59, s * .92), fill=clear)
    elif kind == "area":
        d.rounded_rectangle((s * .12, s * .12, s * .88, s * .88), s * .08, outline=c, width=int(s * .08))
        d.line((s * .32, s * .68, s * .68, s * .32), fill=c, width=int(s * .07))
    elif kind == "building":
        d.rectangle((s * .22, s * .08, s * .78, s * .92), fill=c)
        for r in range(3):
            for col in range(2):
                x = s * (.32 + col * .22)
                y = s * (.2 + r * .2)
                d.rectangle((x, y, x + s * .12, y + s * .1), fill=clear)
    elif kind == "bed":
        d.rectangle((s * .08, s * .28, s * .18, s * .84), fill=c)
        d.rounded_rectangle((s * .22, s * .4, s * .44, s * .56), s * .05, fill=c)
        d.rectangle((s * .08, s * .56, s * .92, s * .72), fill=c)
        d.rectangle((s * .84, s * .42, s * .92, s * .84), fill=c)
        d.rectangle((s * .1, s * .72, s * .16, s * .9), fill=c)
        d.rectangle((s * .84, s * .72, s * .9, s * .9), fill=c)
    elif kind == "pin":
        d.ellipse((s * .2, s * .06, s * .8, s * .66), fill=c)
        d.polygon([(s * .27, s * .52), (s * .73, s * .52), (s * .5, s * .95)], fill=c)
        d.ellipse((s * .4, s * .26, s * .6, s * .46), fill=clear)
    elif kind == "pay":
        d.rounded_rectangle((s * .08, s * .24, s * .92, s * .78), s * .08, outline=c, width=int(s * .08))
        d.rectangle((s * .08, s * .36, s * .92, s * .46), fill=c)
    else:
        pts = []
        for i in range(10):
            ang = -math.pi / 2 + i * math.pi / 5
            rad = s * (.46 if i % 2 == 0 else .2)
            pts.append((s * .5 + rad * math.cos(ang), s * .5 + rad * math.sin(ang)))
        d.polygon(pts, fill=c)
    return im.resize((size, size), Image.Resampling.LANCZOS)


def _paste_icon(canvas, kind, xy, size, color) -> None:
    icon = _icon(kind, size, color)
    canvas.paste(icon, (int(xy[0]), int(xy[1])), icon)


def _rounded_mask(size, radius) -> Image.Image:
    mask = Image.new("L", size, 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, size[0] - 1, size[1] - 1), radius, fill=255)
    return mask


def _frosted(canvas, box, radius: int, tint, alpha: int) -> None:
    x0, y0, x1, y1 = [int(v) for v in box]
    region = canvas.crop((x0, y0, x1, y1)).filter(ImageFilter.GaussianBlur(22)).convert("RGBA")
    region = Image.alpha_composite(region, Image.new("RGBA", region.size, tuple(tint) + (alpha,)))
    canvas.paste(region.convert("RGB"), (x0, y0), _rounded_mask(region.size, radius))


def _layout_boxes(count: int, full):
    x0, y0, x1, y1 = full
    thumbs_n = max(0, min(3, count - 1))
    if thumbs_n == 0:
        return full, []
    col_w = int((x1 - x0) * 0.30)
    hero = (x0, y0, x1 - col_w - GAP, y1)
    tx0 = x1 - col_w
    total_h = y1 - y0
    th = (total_h - GAP * (thumbs_n - 1)) // thumbs_n
    boxes = []
    for i in range(thumbs_n):
        top = y0 + i * (th + GAP)
        bottom = y1 if i == thumbs_n - 1 else top + th
        boxes.append((tx0, top, x1, bottom))
    return hero, boxes


def _draw_thumbnails(canvas, boxes, images, total_photos: int, shown: int) -> None:
    for box, im in zip(boxes, images):
        x0, y0, x1, y1 = box
        canvas.paste(_fill(im, (x1 - x0, y1 - y0)), (x0, y0))
    remaining = total_photos - shown
    if boxes and remaining > 0:
        x0, y0, x1, y1 = boxes[-1]
        shade = Image.new("RGBA", (x1 - x0, y1 - y0), (8, 12, 24, 125))
        canvas.paste(Image.alpha_composite(canvas.crop((x0, y0, x1, y1)).convert("RGBA"), shade).convert("RGB"), (x0, y0))
        d = ImageDraw.Draw(canvas)
        label = "+" + str(remaining)
        font = _font("bold", 84 if len(boxes) < 3 else 76)
        b = d.textbbox((0, 0), label, font=font)
        d.text(((x0 + x1) / 2 - (b[2] - b[0]) / 2 - b[0], (y0 + y1) / 2 - (b[3] - b[1]) / 2 - b[1]), label, font=font, fill=WHITE)


def _title_text(data: HeroCoverData) -> str:
    parts = [p for p in (_clean(data.title, 30), _clean(data.layout, 16)) if p]
    if not parts:
        parts = [p for p in (_clean(data.property_type, 16),) if p] or ["金边房源"]
    return " · ".join(parts)


def _facts_row(data: HeroCoverData) -> list:
    row = []
    if _clean(data.size):
        row.append(("area", _clean(data.size, 12)))
    if _clean(data.floor):
        floor = _clean(data.floor, 10)
        row.append(("building", floor if floor.endswith(("楼", "层")) else floor + "楼"))
    return row


def _pay_text(data: HeroCoverData) -> str:
    return " · ".join(p for p in (_clean(data.payment, 10), _clean(data.contract, 10)) if p)


def _feature_row(data: HeroCoverData) -> list:
    row = []
    if _clean(data.furniture):
        row.append(("bed", _clean(data.furniture, 12)))
    for feat in list(data.features)[:2]:
        if _clean(feat):
            row.append(("home", _clean(feat, 12)))
    pay = _pay_text(data)
    if pay and len(row) < 3:
        row.append(("pay", pay))
    return row[:3]


def _overlay(canvas, box, layer) -> None:
    base = canvas.crop(box).convert("RGBA")
    canvas.paste(Image.alpha_composite(base, layer).convert("RGB"), (box[0], box[1]))


def _style_navy(canvas, hero_box, data: HeroCoverData) -> None:
    x0, y0, x1, y1 = hero_box
    hw, hh = x1 - x0, y1 - y0
    band = _gradient((hw, hh), NAVY_DEEP, direction="down", start_alpha=220, extent=0.36)
    side = _gradient((hw, hh), NAVY_DEEP, direction="right", start_alpha=160, extent=0.66)
    base = canvas.crop(hero_box).convert("RGBA")
    canvas.paste(Image.alpha_composite(Image.alpha_composite(base, band), side).convert("RGB"), (x0, y0))
    logo = _logo(118, WHITE)
    if logo:
        canvas.paste(logo, (x0 + 56, y0 + 44), logo)

    d = ImageDraw.Draw(canvas)
    pad = 44
    card_x0 = x0 + 40
    card_x1 = x1 - 40
    inner_w = card_x1 - card_x0 - pad * 2
    features = _feature_row(data)
    facts = _facts_row(data)
    price = _clean(data.price, 16)
    rows = 1 + (1 if (facts or price) else 0) + (1 if features else 0)
    row_h = {1: 124, 2: 230, 3: 322}[rows]
    card_y1 = y1 - 40
    card_y0 = card_y1 - row_h
    _frosted(canvas, (card_x0, card_y0, card_x1, card_y1), 34, NAVY, 200)
    d = ImageDraw.Draw(canvas, "RGBA")
    y = card_y0 + 26
    title, tf = _fit_font(d, _title_text(data), "bold", 70, 40, inner_w - 70)
    _paste_icon(canvas, "home", (card_x0 + pad, y + 14), 54, WHITE)
    d.text((card_x0 + pad + 70, y), title, font=tf, fill=WHITE)
    y += 96
    if facts or price:
        d.line((card_x0 + pad, y - 8, card_x1 - pad, y - 8), fill=(255, 255, 255, 80), width=2)
        x = card_x0 + pad
        ff = _font("medium", 50)
        for kind, text in facts:
            _paste_icon(canvas, kind, (x, y + 22), 44, WHITE)
            x += 56
            d.text((x, y + 12), text, font=ff, fill=WHITE)
            x += _tw(d, text, ff) + 26
            d.text((x, y + 12), "|", font=ff, fill=(210, 216, 230))
            x += _tw(d, "|", ff) + 26
        if price:
            pf = _font("bold", 76)
            d.text((x, y - 4), price, font=pf, fill=GOLD_LIGHT)
            x += _tw(d, price, pf) + 6
            if data.price_suffix:
                d.text((x, y + 26), data.price_suffix, font=_font("medium", 38), fill=GOLD_LIGHT)
        y += 100
    if features:
        x = card_x0 + pad
        ff = _font("medium", 40)
        for kind, text in features:
            if x > card_x1 - pad - 140:
                break
            _paste_icon(canvas, kind, (x, y + 8), 38, (232, 236, 244))
            x += 48
            d.text((x, y), text, font=ff, fill=(236, 239, 246))
            x += _tw(d, text, ff) + 40


def _style_dark(canvas, hero_box, data: HeroCoverData) -> None:
    x0, y0, x1, y1 = hero_box
    hw, hh = x1 - x0, y1 - y0
    top = _gradient((hw, hh), (6, 8, 12), direction="down", start_alpha=195, extent=0.42)
    bottom = _gradient((hw, hh), (6, 8, 12), direction="up", start_alpha=130, extent=0.30)
    base = canvas.crop(hero_box).convert("RGBA")
    canvas.paste(Image.alpha_composite(Image.alpha_composite(base, top), bottom).convert("RGB"), (x0, y0))
    logo = _logo(92, GOLD)
    if logo:
        canvas.paste(logo, (x0 + 52, y0 + 44), logo)
    d = ImageDraw.Draw(canvas)
    price = _clean(data.price, 16)
    if price:
        pf = _font("bold", 70)
        sf = _font("medium", 34)
        label = "月租" if data.price_suffix else ""
        fw = _tw(d, price, pf) + ((_tw(d, data.price_suffix, sf) + 4) if data.price_suffix else 0)
        pw = max(fw, 200)
        bx1 = x1 - 40
        bx0 = bx1 - pw - 64
        by0 = y0 + 44
        by1 = by0 + 132
        d.rounded_rectangle((bx0, by0, bx1, by1), 18, fill=(18, 20, 24), outline=GOLD, width=2)
        if label:
            lf = _font("regular", 26)
            d.text((bx1 - 32 - _tw(d, label, lf), by0 + 12), label, font=lf, fill=(200, 200, 200))
        px = bx1 - 32 - fw
        d.text((px, by0 + (44 if label else 26)), price, font=pf, fill=GOLD_LIGHT)
        if data.price_suffix:
            d.text((px + _tw(d, price, pf) + 4, by0 + (76 if label else 58)), data.price_suffix, font=sf, fill=GOLD_LIGHT)

    title_y = y0 + 190
    title, tf = _fit_font(d, _title_text(data), "bold", 76, 42, hw - 110)
    d.text((x0 + 52, title_y), title, font=tf, fill=WHITE)
    ptype = _clean(data.property_type, 12)
    if ptype:
        pill_font = _font("medium", 36)
        pw = _tw(d, ptype, pill_font)
        py = title_y + 112
        d.rounded_rectangle((x0 + 52, py, x0 + 52 + pw + 44, py + 60), 8, fill=(28, 30, 34), outline=(210, 210, 210), width=2)
        d.text((x0 + 74, py + 8), ptype, font=pill_font, fill=WHITE)

    cells = []
    if ptype:
        cells.append(("类型", ptype))
    if _clean(data.layout):
        cells.append(("户型", _clean(data.layout, 12)))
    for kind, text in _facts_row(data):
        cells.append(("面积" if kind == "area" else "楼层", text))
    pay = _pay_text(data)
    if pay:
        cells.append(("付款", pay))
    if _clean(data.furniture) and len(cells) < 4:
        cells.append(("家具", _clean(data.furniture, 10)))
    cells = cells[:4]
    if not cells:
        return
    bar_h = 150
    bar = (x0 + 36, y1 - bar_h - 36, x1 - 36, y1 - 36)
    _frosted(canvas, bar, 18, (10, 12, 16), 210)
    d = ImageDraw.Draw(canvas)
    cw = (bar[2] - bar[0]) // len(cells)
    for i, (label, value) in enumerate(cells):
        cx = bar[0] + i * cw
        if i:
            d.line((cx, bar[1] + 30, cx, bar[3] - 30), fill=(120, 120, 120), width=2)
        d.text((cx + 30, bar[1] + 22), label, font=_font("medium", 30), fill=GOLD)
        value, vf = _fit_font(d, value, "bold", 44, 22, cw - 48)
        d.text((cx + 30, bar[1] + 70), value, font=vf, fill=WHITE)


def _style_left(canvas, hero_box, data: HeroCoverData) -> None:
    x0, y0, x1, y1 = hero_box
    hw, hh = x1 - x0, y1 - y0
    col_w = int(hw * 0.46)
    col = _gradient((col_w + 140, hh), (14, 20, 28), direction="right", start_alpha=228, extent=1.0)
    base = canvas.crop((x0, y0, x0 + col_w + 140, y1)).convert("RGBA")
    canvas.paste(Image.alpha_composite(base, col).convert("RGB"), (x0, y0))
    logo = _logo(96, WHITE)
    if logo:
        canvas.paste(logo, (x0 + 48, y0 + 44), logo)
    d = ImageDraw.Draw(canvas)
    max_w = col_w - 70
    y = y0 + 240
    title = _clean(data.title, 30) or _clean(data.property_type, 16) or "金边房源"
    tf = _font("bold", 92)
    lines = [title]
    if _tw(d, title, tf) > max_w and len(title) > 8:
        cut = (len(title) + 1) // 2
        for sep in ("·", " ", "｜"):
            if sep in title[1:-1]:
                cut = title.index(sep, 1)
                break
        lines = [title[:cut].strip("· ｜"), title[cut:].strip("· ｜")]
    elif _tw(d, title, tf) > max_w:
        _, tf = _fit_font(d, title, "bold", 92, 48, max_w)
    for ln in lines:
        if not ln:
            continue
        ln, lf = _fit_font(d, ln, "bold", tf.size if len(lines) == 1 else 84, 44, max_w)
        d.text((x0 + 48, y), ln, font=lf, fill=WHITE)
        y += lf.size + 22
    layout = _clean(data.layout, 16)
    if layout:
        pf = _font("bold", 54)
        pw = _tw(d, layout, pf)
        y += 14
        d.rounded_rectangle((x0 + 48, y, x0 + 48 + pw + 64, y + 92), 46, fill=(248, 248, 246))
        d.text((x0 + 80, y + 14), layout, font=pf, fill=BLUE)
        y += 124
    else:
        y += 20
    facts = []
    ptype = _clean(data.property_type, 12)
    if ptype and ptype != title:
        facts.append(("pin", ptype))
    for kind, text in _facts_row(data):
        facts.append((kind, text))
    pay = _pay_text(data)
    if pay:
        facts.append(("pay", pay))
    if _clean(data.furniture):
        facts.append(("bed", _clean(data.furniture, 12)))
    for kind, text in facts[:4]:
        _paste_icon(canvas, kind, (x0 + 52, y + 6), 38, GOLD_LIGHT if kind == "pin" else WHITE)
        text, tff = _fit_font(d, text, "medium", 40, 28, max_w - 60)
        d.text((x0 + 104, y), text, font=tff, fill=WHITE)
        y += 62

    price = _clean(data.price, 16)
    if price:
        pf = _font("bold", 84)
        suffix_f = _font("medium", 40)
        pw = _tw(d, price, pf) + ((_tw(d, data.price_suffix, suffix_f) + 4) if data.price_suffix else 0)
        card_w = max(pw + 110, 330)
        card_h = 176
        cx1 = x1 - 40
        cx0 = cx1 - card_w
        cy1 = y1 - 40
        cy0 = cy1 - card_h
        d.rounded_rectangle((cx0, cy0, cx1, cy1), 26, fill=(250, 246, 238))
        lf = _font("medium", 30)
        d.text((cx1 - 40 - _tw(d, "租金", lf), cy0 + 18), "租金", font=lf, fill=(60, 80, 140))
        px = cx0 + (card_w - pw) / 2
        d.text((px, cy0 + 62), price, font=pf, fill=BLUE)
        if data.price_suffix:
            d.text((px + _tw(d, price, pf) + 4, cy0 + 100), data.price_suffix, font=suffix_f, fill=BLUE)


_STYLE_DRAW = {STYLE_NAVY: _style_navy, STYLE_DARK: _style_dark, STYLE_LEFT: _style_left}


def render_hero_collage(
    *,
    photos: Iterable[str],
    output_path,
    data: HeroCoverData,
    style: str | None = None,
    total_photos: int | None = None,
    hero_path: str | None = None,
) -> str:
    ordered: list = []
    for p in photos:
        p = str(p)
        if p and p not in ordered and _open(p) is not None:
            ordered.append(p)
    if hero_path and _open(hero_path) is not None:
        hero_key = str(hero_path)
        rest = [p for p in ordered if Path(p).resolve() != Path(hero_key).resolve()]
        probe = [hero_key] + rest
    else:
        probe = ordered
    if not probe:
        raise ValueError("cover_no_usable_images")
    idx = choose_hero(probe)
    hero = probe[idx]
    others = [p for p in probe if p != hero]
    hero_img = _open(hero)
    thumbs = [im for im in (_open(p) for p in others) if im is not None]
    total = int(total_photos or (1 + len(thumbs)))
    style_key = channel_cover_style(style)

    W, H = CANVAS
    canvas = Image.new("RGB", CANVAS, (255, 255, 255))
    hero_box, thumb_boxes = _layout_boxes(1 + len(thumbs), (0, 0, W, H))
    hx0, hy0, hx1, hy1 = hero_box
    canvas.paste(_hero_fill(hero_img, (hx1 - hx0, hy1 - hy0)), (hx0, hy0))
    shown = thumbs[: len(thumb_boxes)]
    _draw_thumbnails(canvas, thumb_boxes, shown, max(total, 1 + len(thumbs)), 1 + len(shown))
    _STYLE_DRAW[style_key](canvas, hero_box, data)
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.suffix.lower() in {".jpg", ".jpeg"}:
        canvas.save(target, quality=92)
    else:
        canvas.save(target)
    return str(target)


__all__ = ["HeroCoverData", "render_hero_collage", "channel_cover_style", "STYLES", "ENV_STYLE"]
