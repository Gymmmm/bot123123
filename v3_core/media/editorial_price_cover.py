"""High-end editorial covers and the original floating-ticket covers.

editorial_45: 4:5 cream magazine page. Small logo, serif title, thin gold
rules, generous spacing, big hero plus 2-3 smaller photos, clear price.

float_ticket: original "浮票" layout. Photos run edge to edge; an ivory
ticket with a gold edge floats over the lower-left of the hero and carries
the price. Apartments are 3:2, villas are 4:5. 3 or 4 photos.
"""
from __future__ import annotations

from pathlib import Path
from typing import Iterable

from PIL import Image, ImageDraw, ImageFont

from .hero_collage_cover import HeroCoverData, _clean, _fill, _logo, _open, _tw
from .price_tag_cover import (
    _column_boxes,
    _pick_by_rooms,
    _row_boxes,
    _source_stem,
    _unique_photos,
    _wanted_count,
    choose_exterior,
    choose_living_room,
    property_kind,
    resolve_price_style,
)

EDITORIAL_CANVAS = (1080, 1350)
APT_CANVAS = (1500, 1000)
VILLA_CANVAS = (1080, 1350)
GAP = 8

CREAM = (246, 241, 232)
INK = (28, 36, 58)
NAVY = (16, 28, 62)
GOLD = (176, 142, 78)
GOLD_SOFT = (198, 168, 108)
MUTED = (92, 86, 74)
IVORY = (250, 246, 238)

SERIF = "/usr/share/fonts/opentype/noto/NotoSerifCJK-Regular.ttc"
SERIF_BOLD = "/usr/share/fonts/opentype/noto/NotoSerifCJK-Bold.ttc"


def _serif(size: int, bold: bool = False):
    path = SERIF_BOLD if bold else SERIF
    try:
        return ImageFont.truetype(path, size, index=0)
    except OSError:
        return ImageFont.truetype("DejaVuSerif.ttf", size)


def _prepare(photos, hero_path, labels):
    ordered = _unique_photos(photos)
    if hero_path and _open(hero_path) is not None:
        hero_key = str(hero_path)
        hero_stem = _source_stem(hero_key)
        replaced = False
        cleaned = []
        for p in ordered:
            if p == hero_key or _source_stem(p) == hero_stem:
                if not replaced:
                    cleaned.append(hero_key)
                    replaced = True
                continue
            cleaned.append(p)
        if not replaced:
            cleaned = [hero_key] + cleaned
        ordered = cleaned
    if not ordered:
        raise ValueError("cover_no_usable_images")
    return ordered, dict(labels or {})


def _select(ordered, labels, kind, style, hero_path):
    want = _wanted_count(resolve_price_style(style) if style else "price_tag", len(ordered))
    if kind == "villa":
        hero = choose_exterior(ordered, labels, hero_path)
        rooms = ("客厅", "卧室", "厨房", "庭院", "泳池", "景观", "阳台")
    else:
        hero = choose_living_room(ordered, labels, hero_path)
        rooms = ("卧室", "厨房", "景观", "阳台", "泳池")
    thumbs = _pick_by_rooms(ordered, labels, rooms, max(0, want - 1), {hero, _source_stem(hero)})
    return hero, thumbs


def _paste(canvas, path, box):
    image = _open(path)
    if image is None:
        return
    x0, y0, x1, y1 = box
    canvas.paste(_fill(image, (max(1, x1 - x0), max(1, y1 - y0))), (x0, y0))


def _save(canvas, output_path):
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.suffix.lower() in {".jpg", ".jpeg"}:
        canvas.save(target, quality=92)
    else:
        canvas.save(target)
    return str(target)


def _terms(data):
    return "  ·  ".join(p for p in (_clean(data.payment, 12), _clean(data.contract, 12)) if p)


def render_editorial_cover(
    *,
    photos: Iterable[str],
    output_path,
    data: HeroCoverData,
    style: str | None = None,
    total_photos: int | None = None,
    hero_path: str | None = None,
    labels: dict | None = None,
    kind: str | None = None,
) -> str:
    ordered, labels = _prepare(photos, hero_path, labels)
    kind_key = kind or property_kind(data.property_type, data.title, data.layout)
    hero, thumbs = _select(ordered, labels, kind_key, style, hero_path)
    W, H = EDITORIAL_CANVAS
    canvas = Image.new("RGB", (W, H), CREAM)
    d = ImageDraw.Draw(canvas)

    margin = 46
    logo = _logo(42, NAVY)
    if logo:
        canvas.paste(logo, (margin, 36), logo)
    brand = "侨联地产"
    bf = _serif(28)
    d.text((W - margin - _tw(d, brand, bf), 42), brand, font=bf, fill=NAVY)
    d.line((margin, 104, W - margin, 104), fill=GOLD, width=1)

    photo_top = 128
    info_top = 1048
    photo_bottom = info_top - 22
    left, right = margin, W - margin

    if not thumbs:
        _paste(canvas, hero, (left, photo_top, right, photo_bottom))
    elif kind_key == "villa":
        hero_h = int((photo_bottom - photo_top) * 0.66)
        _paste(canvas, hero, (left, photo_top, right, photo_top + hero_h))
        boxes = _row_boxes(left, photo_top + hero_h + GAP, right, photo_bottom, [1] * len(thumbs))
        for box, path in zip(boxes, thumbs):
            _paste(canvas, path, box)
    else:
        hero_w = int((right - left) * 0.66)
        _paste(canvas, hero, (left, photo_top, left + hero_w, photo_bottom))
        boxes = _column_boxes(left + hero_w + GAP, photo_top, right, photo_bottom, len(thumbs))
        for box, path in zip(boxes, thumbs):
            _paste(canvas, path, box)

    d = ImageDraw.Draw(canvas)
    d.line((margin, info_top, W - margin, info_top), fill=GOLD, width=1)

    kind_text = _clean(data.property_type, 16) or ("别墅" if kind_key == "villa" else "公寓")
    location = _clean(getattr(data, "location", "") or data.title, 22)
    eyebrow = "出租" + "   ·   " + kind_text
    d.text((margin, info_top + 28), eyebrow, font=_serif(26), fill=GOLD)

    title = location or kind_text
    title_font = _serif(68)
    d.text((margin, info_top + 72), title, font=title_font, fill=INK)

    bits = []
    layout = _clean(data.layout, 16)
    if layout:
        bits.append(layout)
    furniture = _clean(data.furniture, 12)
    if furniture:
        bits.append(furniture)
    if bits:
        d.text((margin, info_top + 168), "   ·   ".join(bits), font=_serif(30), fill=MUTED)

    price = _clean(data.price, 18) or "价格详询"
    pf = _serif(72)
    pw = _tw(d, price, pf)
    px = W - margin - pw
    d.text((px, info_top + 62), price, font=pf, fill=NAVY)
    if data.price_suffix and price != "价格详询":
        sf = _serif(28)
        d.text((px - _tw(d, "月租", sf) - 16, info_top + 96), "月租", font=sf, fill=GOLD)
        d.text((px, info_top + 150), data.price_suffix, font=sf, fill=MUTED)
    terms = _terms(data)
    if terms:
        tf = _serif(26)
        d.text((W - margin - _tw(d, terms, tf), info_top + 196), terms, font=tf, fill=MUTED)

    total = int(total_photos or len(ordered))
    foot = "共" + str(total) + "张实拍"
    ff = _serif(22)
    d.line((margin, H - 58, W - margin, H - 58), fill=(214, 204, 186), width=1)
    d.text((margin, H - 46), foot, font=ff, fill=MUTED)
    small = "QIAO LIAN PROPERTY"
    d.text((W - margin - _tw(d, small, ff), H - 46), small, font=ff, fill=GOLD_SOFT)
    return _save(canvas, output_path)


def render_float_ticket_cover(
    *,
    photos: Iterable[str],
    output_path,
    data: HeroCoverData,
    style: str | None = None,
    total_photos: int | None = None,
    hero_path: str | None = None,
    labels: dict | None = None,
    kind: str | None = None,
) -> str:
    ordered, labels = _prepare(photos, hero_path, labels)
    kind_key = kind or property_kind(data.property_type, data.title, data.layout)
    hero, thumbs = _select(ordered, labels, kind_key, style, hero_path)
    W, H = VILLA_CANVAS if kind_key == "villa" else APT_CANVAS
    canvas = Image.new("RGB", (W, H), (255, 255, 255))

    if kind_key == "villa":
        if thumbs and _aspect_portrait(hero):
            side_w = int(W * 0.24)
            _paste(canvas, hero, (side_w + GAP, 0, W - side_w - GAP, H))
            if len(thumbs) == 1:
                left_imgs, right_imgs = thumbs, []
            elif len(thumbs) == 2:
                left_imgs, right_imgs = thumbs[:1], thumbs[1:]
            else:
                left_imgs, right_imgs = thumbs[:2], thumbs[2:]
            if left_imgs:
                for box, path in zip(_column_boxes(0, 0, side_w, H, len(left_imgs)), left_imgs):
                    _paste(canvas, path, box)
            if right_imgs:
                for box, path in zip(_column_boxes(W - side_w, 0, W, H, len(right_imgs)), right_imgs):
                    _paste(canvas, path, box)
        elif thumbs:
            hero_h = int(H * 0.66)
            _paste(canvas, hero, (0, 0, W, hero_h))
            boxes = _row_boxes(0, hero_h + GAP, W, H, [1] * len(thumbs))
            for box, path in zip(boxes, thumbs):
                _paste(canvas, path, box)
        else:
            _paste(canvas, hero, (0, 0, W, H))
    else:
        if thumbs:
            hero_w = int(W * 0.68)
            _paste(canvas, hero, (0, 0, hero_w, H))
            boxes = _column_boxes(hero_w + GAP, 0, W, H, len(thumbs))
            for box, path in zip(boxes, thumbs):
                _paste(canvas, path, box)
        else:
            _paste(canvas, hero, (0, 0, W, H))

    # small logo on a soft top-left shade
    logo = _logo(52, (255, 255, 255))
    if logo:
        band_h = 120
        band = Image.new("RGBA", (canvas.width, band_h), (0, 0, 0, 0))
        px = band.load()
        for y in range(band_h):
            alpha = int(150 * (1 - y / band_h))
            for x in range(min(canvas.width, 480)):
                fade = 1 if x < 320 else max(0.0, 1 - (x - 320) / 160)
                px[x, y] = (10, 16, 36, int(alpha * fade))
        base = canvas.crop((0, 0, canvas.width, band_h)).convert("RGBA")
        canvas.paste(Image.alpha_composite(base, band).convert("RGB"), (0, 0))
        canvas.paste(logo, (28, 22), logo)

    total = int(total_photos or len(ordered))
    _ticket(canvas, data, kind_key, total)
    return _save(canvas, output_path)


def _aspect_portrait(path: str) -> bool:
    image = _open(path)
    if image is None or image.height == 0:
        return False
    return image.width / image.height < 0.95


def _ticket(canvas, data: HeroCoverData, kind: str, total: int) -> None:
    W, H = canvas.size
    card_w = 560 if W > 1200 else 500
    card_h = 250 if W > 1200 else 268
    x0, y0 = 36, H - card_h - 36
    x1, y1 = x0 + card_w, y0 + card_h
    shadow = Image.new("RGBA", canvas.size, (0, 0, 0, 0))
    sd = ImageDraw.Draw(shadow)
    sd.rounded_rectangle((x0 + 8, y0 + 10, x1 + 8, y1 + 12), 8, fill=(8, 12, 28, 90))
    canvas.paste(Image.alpha_composite(canvas.convert("RGBA"), shadow).convert("RGB"))
    d = ImageDraw.Draw(canvas)
    d.rounded_rectangle((x0, y0, x1, y1), 6, fill=IVORY)
    d.rectangle((x0, y0, x0 + 8, y1), fill=GOLD)
    d.rounded_rectangle((x0, y0, x1, y1), 6, outline=GOLD, width=1)

    kind_text = _clean(data.property_type, 14) or ("别墅" if kind == "villa" else "公寓")
    location = _clean(getattr(data, "location", "") or data.title, 18)
    head = "出租  ·  " + kind_text
    if location:
        head += "  ·  " + location
    d.text((x0 + 32, y0 + 22), head, font=_serif(26), fill=GOLD)

    price = _clean(data.price, 16) or "价格详询"
    pf = _serif(78)
    d.text((x0 + 28, y0 + 62), price, font=pf, fill=NAVY)
    if data.price_suffix and price != "价格详询":
        d.text((x0 + 36 + _tw(d, price, pf), y0 + 108), data.price_suffix, font=_serif(28), fill=GOLD)

    bits = []
    layout = _clean(data.layout, 16)
    if layout:
        bits.append(layout)
    furniture = _clean(data.furniture, 12)
    if furniture:
        bits.append(furniture)
    terms = _terms(data)
    if terms:
        bits.append(terms)
    line = "   ·   ".join(bits)
    d.line((x0 + 32, y0 + card_h - 62, x1 - 28, y0 + card_h - 62), fill=(214, 200, 170), width=1)
    if line:
        d.text((x0 + 32, y0 + card_h - 48), line, font=_serif(24), fill=MUTED)
    if total:
        hint = "共" + str(total) + "张"
        hf = _serif(22)
        d.text((x1 - 24 - _tw(d, hint, hf), y0 + 24), hint, font=hf, fill=MUTED)
