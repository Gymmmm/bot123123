"""Template-6 price-tag covers in the navy visual language (Gym 2026-12-31).

Photo collage on top, full-width navy info block underneath:
left price tag (月租 / big price / 押付 · 合同), right type, location and layout.
The 侨联 lockup sits top-left on the photo, same as the navy collage.

Layouts
* apartment: default apt_grid is 上3下4, living room is the wide middle photo
  of the top row. apt_wide is the alternate reading: one wide living-room hero
  across the top, up to 4 thumbnails below.
* villa: tall exterior hero (~68% of the photo area), thumbnail row underneath.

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

CANVAS = (1080, 1350)
GAP = 6
BLOCK_H = 292

STYLE_PRICE = "price_tag"
STYLE_APT_WIDE = "price_tag_apt_wide"
STYLE_APT_GRID = "price_tag_apt_grid"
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


def _draw_block(canvas, data: HeroCoverData, kind: str) -> None:
    W, H = canvas.size
    y0 = H - BLOCK_H
    grad = Image.new("RGB", (W, BLOCK_H), NAVY_DEEP)
    px = grad.load()
    for y in range(BLOCK_H):
        t = y / max(1, BLOCK_H - 1)
        color = tuple(int(NAVY_DEEP[i] * (1 - t) + NAVY[i] * t) for i in range(3))
        for x in range(W):
            px[x, y] = color
    canvas.paste(grad, (0, y0))
    split = 455
    left = Image.new("RGB", (split, BLOCK_H), (10, 20, 50))
    lp = left.load()
    for x in range(split):
        t = x / max(1, split - 1)
        color = tuple(int((8, 16, 42)[i] * (1 - t) + (18, 34, 78)[i] * t) for i in range(3))
        for y in range(BLOCK_H):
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


def _layout_name(kind: str, style: str, count: int) -> str:
    if style == STYLE_APT_WIDE:
        return "apt_wide"
    if style == STYLE_APT_GRID:
        return "apt_grid" if count >= 5 else "apt_wide"
    if kind == "villa":
        return "villa_tall"
    if count >= 5:
        return "apt_grid"
    return "apt_wide"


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
    layout = _layout_name(kind_key, style_key, len(ordered))

    W, H = CANVAS
    photo_bottom = H - BLOCK_H
    canvas = Image.new("RGB", CANVAS, (255, 255, 255))
    total = int(total_photos or len(ordered))

    if layout == "villa_tall":
        hero = choose_exterior(ordered, labels, hero_path)
        rest = [p for p in ordered if not _same(p, hero)]
        thumbs = rest[:4]
        if thumbs and _aspect(hero) < 0.95:
            # Portrait exterior: keep the facade tall and uncropped in the center,
            # with supporting photos in the side columns and, if needed, below.
            side_w = int(W * 0.24)
            center = (side_w + GAP, 0, W - side_w - GAP, photo_bottom)
            _paste_cell(canvas, hero, center, hero=False)
            left_imgs = thumbs[:2]
            right_imgs = thumbs[2:4]
            if left_imgs:
                boxes = []
                n = len(left_imgs)
                h = (photo_bottom - GAP * (n - 1)) // n
                for i in range(n):
                    top = i * (h + GAP)
                    bottom = photo_bottom if i == n - 1 else top + h
                    boxes.append((0, top, side_w, bottom))
                for box, path in zip(boxes, left_imgs):
                    _paste_cell(canvas, path, box)
            if right_imgs:
                n = len(right_imgs)
                h = (photo_bottom - GAP * (n - 1)) // n
                boxes = []
                for i in range(n):
                    top = i * (h + GAP)
                    bottom = photo_bottom if i == n - 1 else top + h
                    boxes.append((W - side_w, top, W, bottom))
                for box, path in zip(boxes, right_imgs):
                    _paste_cell(canvas, path, box)
                _badge_count(canvas, boxes[-1], max(0, total - (1 + len(thumbs))))
            elif left_imgs:
                pass
        elif thumbs:
            hero_h = int(photo_bottom * 0.68)
            _paste_cell(canvas, hero, (0, 0, W, hero_h), hero=True)
            boxes = _row_boxes(0, hero_h + GAP, W, photo_bottom, [1] * len(thumbs))
            for box, path in zip(boxes, thumbs):
                _paste_cell(canvas, path, box)
            shown = 1 + len(thumbs)
            _badge_count(canvas, boxes[-1], max(0, total - shown))
        else:
            _paste_cell(canvas, hero, (0, 0, W, photo_bottom), hero=True)
    elif layout == "apt_grid":
        living = choose_living_room(ordered, labels, hero_path)
        rest = [p for p in ordered if not _same(p, living)]
        top_side = rest[:2]
        bottom = rest[2:6]
        top_h = int((photo_bottom - GAP) * 0.56)
        cells = []
        if len(top_side) >= 1:
            cells.append((top_side[0], 0.78))
        cells.append((living, 1.7 if top_side else 3.0))
        if len(top_side) >= 2:
            cells.append((top_side[1], 0.78))
        boxes = _row_boxes(0, 0, W, top_h, [w for _, w in cells])
        for box, (path, _) in zip(boxes, cells):
            _paste_cell(canvas, path, box, hero=_same(path, living))
        shown = len(cells)
        if bottom:
            boxes_b = _row_boxes(0, top_h + GAP, W, photo_bottom, [1] * len(bottom))
            for box, path in zip(boxes_b, bottom):
                _paste_cell(canvas, path, box)
            shown += len(bottom)
            _badge_count(canvas, boxes_b[-1], max(0, total - shown))
    else:
        living = choose_living_room(ordered, labels, hero_path)
        rest = [p for p in ordered if not _same(p, living)]
        thumbs = rest[:4]
        if thumbs:
            hero_h = int(photo_bottom * 0.66)
            _paste_cell(canvas, living, (0, 0, W, hero_h), hero=True)
            boxes = _row_boxes(0, hero_h + GAP, W, photo_bottom, [1] * len(thumbs))
            for box, path in zip(boxes, thumbs):
                _paste_cell(canvas, path, box)
            shown = 1 + len(thumbs)
            _badge_count(canvas, boxes[-1], max(0, total - shown))
        else:
            _paste_cell(canvas, living, (0, 0, W, photo_bottom), hero=True)

    _logo_on_photo(canvas)
    _draw_block(canvas, data, kind_key)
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
