"""Template-6 price-tag covers in the navy visual language (Gym 2026-12-31).

Photo collage on top, full-width navy info block underneath:
left price tag (月租 / big price / 押付 · 合同), right type, location and layout.
The 侨联 lockup sits top-left on the photo, same as the navy collage.

Layouts
* apartment: landscape canvas. Living room is the large hero on the left
  (~2/3), with 1-3 smaller photos stacked on the right. 3 photos total by
  default when forced, otherwise 4 when the album has enough photos.
* villa: portrait canvas, tall exterior hero, plus 2-3 thumbnails.
  Portrait exteriors stay tall in the center with thumbnails beside them.

Only 3 or 4 photos are drawn. The full album stays on the photos button.

Fewer photos drop cells instead of leaving blanks. Missing facts are omitted.
"""
from __future__ import annotations

from pathlib import Path
from typing import Iterable

from PIL import Image, ImageDraw

from .hero_collage_cover import (
    GOLD,
    GOLD_LIGHT,
    NAVY,
    NAVY_DEEP,
    WHITE,
    HeroCoverData,
    _clean,
    _fill,
    _font,
    _fit_font,
    _hero_fill,
    _logo,
    _luminance,
    _open,
    _tw,
)

CANVAS = (1080, 1350)  # 4:5 portrait, including the navy block
APT_CANVAS = (1500, 1000)  # 3:2 landscape, including the navy block
APT_BLOCK_H = 280
GAP = 6
BLOCK_H = 292

STYLE_PRICE = "price_tag"
STYLE_APT_WIDE = "price_tag_apt_wide"
STYLE_APT_GRID = "price_tag_apt_grid"
STYLE_THREE = "price_tag_3"
STYLE_FOUR = "price_tag_4"
PRICE_STYLES = (STYLE_PRICE, STYLE_APT_WIDE, STYLE_APT_GRID)
PRICE_ALIASES = {
    "price_tag": STYLE_PRICE,
    "template6": STYLE_PRICE,
    "t6": STYLE_PRICE,
    "navy_price": STYLE_PRICE,
    "price_tag_apt_wide": STYLE_APT_WIDE,
    "apt_wide": STYLE_APT_WIDE,
    "price_tag_apt_grid": STYLE_APT_GRID,
    "apt_grid": STYLE_APT_GRID,
    "price_tag_3": STYLE_THREE,
    "three": STYLE_THREE,
    "price_tag_4": STYLE_FOUR,
    "four": STYLE_FOUR,
}

VILLA_WORDS = ("别墅", "双拼", "独栋", "联排", "排屋", "villa")
APARTMENT_WORDS = ("公寓", "单间", "condo", "apartment", "studio")

PILL = (236, 240, 248)
MUTED = (206, 214, 230)


def is_price_tag_style(value: object) -> bool:
    return str(value or "").strip().lower() in PRICE_ALIASES


def resolve_price_style(value: object) -> str:
    return PRICE_ALIASES.get(str(value or "").strip().lower(), STYLE_PRICE)


def property_kind(*values: object) -> str:
    text = " ".join(str(v or "") for v in values).lower()
    if any(word in text for word in APARTMENT_WORDS):
        return "apartment"
    if any(word in text for word in VILLA_WORDS):
        return "villa"
    return "apartment"


def _same(a: str, b: str) -> bool:
    try:
        return Path(a).resolve() == Path(b).resolve()
    except OSError:
        return str(a) == str(b)


def _source_stem(path: str) -> str:
    stem = Path(path).stem
    for suffix in ("_interior_corrected", "_exterior_corrected"):
        if stem.endswith(suffix):
            stem = stem[: -len(suffix)]
    return stem


def _label_for(path: str, labels: dict) -> str:
    if path in labels:
        return str(labels[path] or "")
    name = Path(path).name
    stem = _source_stem(path)
    for key, value in labels.items():
        if Path(str(key)).name == name or Path(str(key)).stem == stem:
            return str(value or "")
    return ""


def _brightness(path: str) -> float:
    image = _open(path)
    return _luminance(image) if image is not None else 0.0


def _aspect(path: str) -> float:
    image = _open(path)
    if image is None or image.height == 0:
        return 1.0
    return image.width / image.height


def choose_living_room(paths: list, labels: dict, preferred: str | None = None) -> str:
    if preferred and _label_for(preferred, labels) == "客厅":
        for p in paths:
            if _same(p, preferred) or _source_stem(p) == _source_stem(preferred):
                return p
    living = [p for p in paths if _label_for(p, labels) == "客厅"]
    pool = living or [
        p for p in paths
        if _label_for(p, labels) not in {"外观", "入口", "卫生间", "厨房", "停车位"}
    ] or list(paths)

    def score(path: str) -> tuple:
        wide = 1 if _aspect(path) >= 1.05 else 0
        return (wide, _brightness(path), _aspect(path))

    return max(pool, key=score)


def choose_exterior(paths: list, labels: dict, planned: str | None) -> str:
    exteriors = [p for p in paths if _label_for(p, labels) in {"外观", "入口"}]
    if exteriors:
        land = [p for p in exteriors if _aspect(p) >= 1.0] or exteriors
        return max(land, key=_brightness)
    if planned and any(_same(planned, p) for p in paths):
        return next(p for p in paths if _same(planned, p))
    return paths[0]


def _row_boxes(x0, y0, x1, y1, weights: list) -> list:
    n = len(weights)
    if n <= 0:
        return []
    gaps = GAP * (n - 1)
    usable = (x1 - x0) - gaps
    total = sum(weights) or n
    boxes = []
    x = x0
    for i, weight in enumerate(weights):
        w = usable * weight / total
        right = x1 if i == n - 1 else int(round(x + w))
        boxes.append((int(round(x)), y0, int(right), y1))
        x = right + GAP
    return boxes


def _paste_cell(canvas, path, box, hero=False) -> None:
    image = _open(path)
    if image is None:
        return
    x0, y0, x1, y1 = box
    size = (max(1, x1 - x0), max(1, y1 - y0))
    fitted = _hero_fill(image, size) if hero else _fill(image, size)
    canvas.paste(fitted, (x0, y0))


def _badge_count(canvas, box, remaining: int) -> None:
    if remaining <= 0 or not box:
        return
    x0, y0, x1, y1 = box
    shade = Image.new("RGBA", (x1 - x0, y1 - y0), (8, 12, 28, 130))
    canvas.paste(
        Image.alpha_composite(canvas.crop((x0, y0, x1, y1)).convert("RGBA"), shade).convert("RGB"),
        (x0, y0),
    )
    d = ImageDraw.Draw(canvas)
    label = "+" + str(remaining)
    font = _font("bold", 64)
    b = d.textbbox((0, 0), label, font=font)
    d.text(
        ((x0 + x1) / 2 - (b[2] - b[0]) / 2 - b[0], (y0 + y1) / 2 - (b[3] - b[1]) / 2 - b[1]),
        label,
        font=font,
        fill=WHITE,
    )


def _logo_on_photo(canvas) -> None:
    logo = _logo(78, WHITE)
    if not logo:
        return
    band_h = 150
    band = Image.new("RGBA", (canvas.width, band_h), (0, 0, 0, 0))
    px = band.load()
    for y in range(band_h):
        alpha = int(175 * (1 - y / band_h))
        for x in range(min(canvas.width, 620)):
            fade = 1 if x < 420 else max(0.0, 1 - (x - 420) / 200)
            px[x, y] = NAVY_DEEP + (int(alpha * fade),)
    base = canvas.crop((0, 0, canvas.width, band_h)).convert("RGBA")
    canvas.paste(Image.alpha_composite(base, band).convert("RGB"), (0, 0))
    canvas.paste(logo, (36, 28), logo)


def _terms(data: HeroCoverData) -> str:
    return " · ".join(p for p in (_clean(data.payment, 12), _clean(data.contract, 12)) if p)


def _draw_block(canvas, data: HeroCoverData, kind: str, block_h: int | None = None) -> None:
    W, H = canvas.size
    y0 = H - (BLOCK_H if block_h is None else block_h)
    bh = BLOCK_H if block_h is None else block_h
    grad = Image.new("RGB", (W, bh), NAVY_DEEP)
    px = grad.load()
    for y in range(bh):
        t = y / max(1, bh - 1)
        color = tuple(int(NAVY_DEEP[i] * (1 - t) + NAVY[i] * t) for i in range(3))
        for x in range(W):
            px[x, y] = color
    canvas.paste(grad, (0, y0))
    split = 455
    left = Image.new("RGB", (split, bh), (10, 20, 50))
    lp = left.load()
    for x in range(split):
        t = x / max(1, split - 1)
        color = tuple(int((8, 16, 42)[i] * (1 - t) + (18, 34, 78)[i] * t) for i in range(3))
        for y in range(bh):
            lp[x, y] = color
    canvas.paste(left, (0, y0))
    d = ImageDraw.Draw(canvas)
    d.line((split, y0 + 36, split, H - 36), fill=GOLD, width=2)
    d.line((0, y0, W, y0), fill=GOLD, width=3)

    price = _clean(data.price, 18)
    if price:
        label = "月租" if data.price_suffix else "价格"
        d.text((48, y0 + 36), label, font=_font("medium", 34), fill=GOLD_LIGHT)
        shown, pf = _fit_font(d, price, "bold", 92, 52, 300)
        d.text((44, y0 + 86), shown, font=pf, fill=WHITE)
        if data.price_suffix:
            sx = 48 + _tw(d, shown, pf) + 8
            d.text((sx, y0 + 132), data.price_suffix, font=_font("medium", 34), fill=GOLD_LIGHT)
        terms = _terms(data)
        if terms:
            shown_terms, tf = _fit_font(d, terms, "medium", 32, 22, split - 80)
            d.text((48, y0 + 214), shown_terms, font=tf, fill=GOLD_LIGHT)
    else:
        d.text((48, y0 + 110), "价格详询", font=_font("bold", 56), fill=WHITE)

    rx = split + 36
    right_w = W - rx - 36
    pill = "出租"
    pill_font = _font("bold", 28)
    pw = _tw(d, pill, pill_font) + 36
    py = y0 + 38
    d.rounded_rectangle((rx, py, rx + pw, py + 48), 24, fill=PILL)
    d.text((rx + 18, py + 6), pill, font=pill_font, fill=NAVY_DEEP)
    kind_text = _clean(data.property_type, 16) or ("别墅" if kind == "villa" else "公寓")
    kind_text, kf = _fit_font(d, kind_text, "bold", 40, 26, right_w - pw - 18)
    d.text((rx + pw + 16, py + 2), kind_text, font=kf, fill=WHITE)

    location = _clean(getattr(data, "location", "") or data.title, 24)
    if location:
        location, lf = _fit_font(d, location, "bold", 52, 30, right_w)
        d.text((rx, y0 + 112), location, font=lf, fill=WHITE)

    bits = []
    layout = _clean(data.layout, 16)
    if layout:
        bits.append(layout)
    furniture = _clean(data.furniture, 12)
    if furniture:
        bits.append(furniture)
    size = _clean(data.size, 12)
    if size and len(bits) < 3:
        bits.append(size)
    detail = "  ·  ".join(bits)
    if detail:
        detail, df = _fit_font(d, detail, "medium", 34, 22, right_w)
        d.text((rx, y0 + 196), detail, font=df, fill=MUTED)
    foot = "侨联地产"
    ff = _font("medium", 24)
    d.text((W - 36 - _tw(d, foot, ff), H - 42), foot, font=ff, fill=(168, 180, 206))


def _unique_photos(photos: Iterable[str]) -> list:
    ordered = []
    for p in photos:
        p = str(p)
        if p and p not in ordered and _open(p) is not None:
            ordered.append(p)
    return ordered


def _wanted_count(style: str, available: int) -> int:
    if style == STYLE_THREE:
        return min(3, available)
    if style == STYLE_FOUR:
        return min(4, available)
    if available >= 4:
        return 4
    return available


def _pick_by_rooms(paths: list, labels: dict, rooms: tuple, limit: int, exclude: set) -> list:
    chosen = []
    used = set(exclude)
    for room in rooms:
        if len(chosen) >= limit:
            break
        for path in paths:
            if path in used or _source_stem(path) in used:
                continue
            if _label_for(path, labels) == room:
                chosen.append(path)
                used.add(path)
                used.add(_source_stem(path))
                break
    used_rooms = {_label_for(p, labels) for p in chosen}
    for path in paths:
        if path in exclude or _source_stem(path) in exclude:
            used_rooms.add(_label_for(path, labels))
    for path in paths:
        if len(chosen) >= limit:
            break
        if path in used or _source_stem(path) in used:
            continue
        room = _label_for(path, labels)
        if room in {"卫生间", "停车位", "外观", "入口"} and len(chosen) + 1 < limit:
            continue
        if room and room in used_rooms:
            continue
        chosen.append(path)
        used_rooms.add(room)
        used.add(path)
        used.add(_source_stem(path))
    if len(chosen) < limit:
        for path in paths:
            if len(chosen) >= limit:
                break
            if path in used or _source_stem(path) in used:
                continue
            chosen.append(path)
            used.add(path)
    return chosen


def _column_boxes(x0, y0, x1, y1, count: int) -> list:
    if count <= 0:
        return []
    boxes = []
    h = (y1 - y0 - GAP * (count - 1)) // count
    for i in range(count):
        top = y0 + i * (h + GAP)
        bottom = y1 if i == count - 1 else top + h
        boxes.append((x0, top, x1, bottom))
    return boxes


def _count_pill(canvas, total: int) -> None:
    if total <= 0:
        return
    label = "共" + str(total) + "张实拍"
    d = ImageDraw.Draw(canvas)
    font = _font("medium", 30)
    tw = _tw(d, label, font)
    pad_x, pad_y = 22, 12
    w, h = tw + pad_x * 2, 30 + pad_y * 2
    x1 = canvas.width - 28
    x0 = x1 - w
    y0 = 28
    pill = Image.new("RGBA", (w, h), (8, 14, 36, 165))
    mask = Image.new("L", (w, h), 0)
    ImageDraw.Draw(mask).rounded_rectangle((0, 0, w - 1, h - 1), h // 2, fill=255)
    canvas.paste(pill.convert("RGB"), (x0, y0), mask)
    d = ImageDraw.Draw(canvas)
    d.text((x0 + pad_x, y0 + pad_y - 4), label, font=font, fill=WHITE)


def render_price_tag_cover(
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
    ordered = _unique_photos(photos)
    if hero_path and _open(hero_path) is not None:
        hero_key = str(hero_path)
        hero_stem = _source_stem(hero_key)
        replaced = False
        cleaned = []
        for p in ordered:
            if _same(p, hero_key) or _source_stem(p) == hero_stem:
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
    labels = dict(labels or {})
    style_key = resolve_price_style(style)
    kind_key = kind or property_kind(data.property_type, data.title, data.layout)
    total = int(total_photos or len(ordered))
    want = _wanted_count(style_key, len(ordered))

    if kind_key == "villa":
        canvas_size = CANVAS
        block_h = BLOCK_H
    else:
        canvas_size = APT_CANVAS
        block_h = APT_BLOCK_H
    W, H = canvas_size
    photo_bottom = H - block_h
    canvas = Image.new("RGB", canvas_size, (255, 255, 255))

    if kind_key == "villa":
        hero = choose_exterior(ordered, labels, hero_path)
        support_n = max(0, want - 1)
        thumbs = _pick_by_rooms(
            ordered,
            labels,
            ("客厅", "卧室", "厨房", "庭院", "泳池", "景观", "阳台"),
            support_n,
            {hero, _source_stem(hero)},
        )
        if thumbs and _aspect(hero) < 0.95:
            side_w = int(W * 0.24)
            center = (side_w + GAP, 0, W - side_w - GAP, photo_bottom)
            _paste_cell(canvas, hero, center, hero=False)
            if len(thumbs) == 1:
                left_imgs, right_imgs = thumbs, []
            elif len(thumbs) == 2:
                left_imgs, right_imgs = thumbs[:1], thumbs[1:]
            else:
                left_imgs, right_imgs = thumbs[:2], thumbs[2:]
            if left_imgs:
                for box, path in zip(_column_boxes(0, 0, side_w, photo_bottom, len(left_imgs)), left_imgs):
                    _paste_cell(canvas, path, box)
            if right_imgs:
                for box, path in zip(_column_boxes(W - side_w, 0, W, photo_bottom, len(right_imgs)), right_imgs):
                    _paste_cell(canvas, path, box)
        elif thumbs:
            hero_h = int(photo_bottom * 0.68)
            _paste_cell(canvas, hero, (0, 0, W, hero_h), hero=True)
            boxes = _row_boxes(0, hero_h + GAP, W, photo_bottom, [1] * len(thumbs))
            for box, path in zip(boxes, thumbs):
                _paste_cell(canvas, path, box)
        else:
            _paste_cell(canvas, hero, (0, 0, W, photo_bottom), hero=True)
    else:
        living = choose_living_room(ordered, labels, hero_path)
        support_n = max(0, want - 1)
        thumbs = _pick_by_rooms(
            ordered,
            labels,
            ("卧室", "厨房", "景观", "阳台", "泳池"),
            support_n,
            {living, _source_stem(living)},
        )
        if thumbs:
            hero_w = int(W * 0.68)
            _paste_cell(canvas, living, (0, 0, hero_w, photo_bottom), hero=False)
            boxes = _column_boxes(hero_w + GAP, 0, W, photo_bottom, len(thumbs))
            for box, path in zip(boxes, thumbs):
                _paste_cell(canvas, path, box)
        else:
            _paste_cell(canvas, living, (0, 0, W, photo_bottom), hero=False)

    _logo_on_photo(canvas)
    _count_pill(canvas, total)
    # Keep the navy price block height consistent with the previous portrait block
    # by drawing it at the bottom of whichever canvas this layout uses.
    _draw_block(canvas, data, kind_key, block_h)
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.suffix.lower() in {".jpg", ".jpeg"}:
        canvas.save(target, quality=92)
    else:
        canvas.save(target)
    return str(target)


__all__ = [
    "render_price_tag_cover",
    "property_kind",
    "is_price_tag_style",
    "resolve_price_style",
    "STYLE_PRICE",
    "STYLE_APT_WIDE",
    "STYLE_APT_GRID",
    "PRICE_STYLES",
]
