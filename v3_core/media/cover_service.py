"""Resolve V3 inventory facts into one final rendered cover.

The service owns cover output naming and the inventory -> renderer contract.
It does not read drafts or mutate publication packages. ``renderer`` is
injectable so rendering contracts can be tested independently. Pillow is the production renderer.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
from typing import Callable

from v3_core.publishing.formatting import display_floor, display_layout, display_property_type
from v3_core.storage.inventory_reader import InventoryReader
from .cover_renderer import CoverRenderData, _is_apartment, render_cover
from .straighten import straighten_file
from .cover_styles import (
    is_video_cover_style,
    recommended_cover_style,
    resolve_cover_style_for_source,
)
from .service import PreparedSourceMedia

_EMPTY_TERMS = {"", "none", "null", "未知", "待确认", "-", "无"}


def cover_terms(offer: dict) -> str:
    """'押2付1 · 1年' from the offer's real fields (payment/deposit + contract); missing parts omitted."""
    if str(offer.get("offer_type") or "rent").strip().lower() != "rent":
        return ""
    def clean(value: object) -> str:
        text = " ".join(str(value or "").split())
        return "" if text.lower() in _EMPTY_TERMS else text[:16]
    deposit = clean(offer.get("payment_terms")) or clean(offer.get("deposit_terms"))
    contract = clean(offer.get("contract_term"))
    for prefix in ("租期", "合同"):
        contract = contract.removeprefix(prefix).lstrip(":： ")
    return " · ".join(part for part in (deposit, contract) if part)


def _clean_term(value: object) -> str:
    text = " ".join(str(value or "").split())
    return "" if text.lower() in _EMPTY_TERMS else text[:16]


def _normalize_contract_label(value: str) -> str:
    text = str(value or "").strip()
    for prefix in ("租期", "合同期限", "合同"):
        if text.startswith(prefix):
            text = text[len(prefix):].lstrip(":： ")
    if not text:
        return ""
    return text if text.startswith("合同") else "合同" + text


@dataclass(frozen=True)
class RenderedCover:
    listing_id: str
    offer_id: str
    style: str
    source_image: str
    output_path: str
    data: CoverRenderData


Renderer = Callable[..., str]


class CoverRenderService:
    def __init__(
        self,
        *,
        reader: InventoryReader,
        output_dir: str | Path,
        renderer: Renderer = render_cover,
    ):
        self.reader = reader
        self.output_dir = Path(output_dir).expanduser().resolve()
        self.renderer = renderer

    @staticmethod
    def _price(offer: dict) -> str:
        if str(offer.get("offer_type") or "") == "rent":
            value = offer.get("monthly_rent_usd")
        else:
            value = offer.get("sale_price_usd")
        if value in (None, ""):
            return ""
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return str(value)
        return str(int(numeric)) if numeric.is_integer() else str(numeric)

    def render(
        self,
        *,
        listing_id: str,
        offer_id: str,
        media: PreparedSourceMedia,
        style: str | None = None,
        output_path: str | Path | None = None,
    ) -> RenderedCover:
        listing = self.reader.listing(listing_id)
        offer = self.reader.offer(offer_id)
        if str(offer.get("listing_id") or "") != str(listing_id):
            raise ValueError("cover_offer_listing_mismatch")
        canonical = self.reader.canonical(str(listing["canonical_record_id"]))
        facts = dict(canonical["facts"])
        selected_style = style or recommended_cover_style(
            listing.get("property_type"),
            listing.get("property_subtype"),
            listing.get("display_title"),
            facts.get("property_type"),
            facts.get("property_subtype"),
        )
        public_id = str(listing.get("public_listing_id") or "").strip()
        if not public_id:
            raise ValueError("cover_requires_public_listing_id")
        cover_source = Path(media.cover_source_path).resolve()
        if not cover_source.is_file():
            raise FileNotFoundError(f"cover_source_not_found:{media.cover_source_path}")
        # Style family from admin/default; canvas orientation follows the main photo.
        normalized_style = resolve_cover_style_for_source(
            selected_style,
            cover_source,
            allow_video=is_video_cover_style(selected_style),
        )

        property_type = display_property_type(listing.get("property_subtype") or listing.get("property_type") or "")
        layout = display_layout(listing.get("layout") or "", property_type)
        floor = display_floor(listing.get("floor") or "", property_type)
        data = CoverRenderData(
            public_listing_id=public_id,
            project=str(listing.get("project_name") or ""),
            project_alias=str(listing.get("project_alias") or ""),
            property_type=property_type,
            deal_type=str(offer.get("offer_type") or facts.get("deal_type") or "rent"),
            layout=layout,
            area=str(
                listing.get("public_location_display")
                or listing.get("canonical_area_display")
                or ""
            ),
            size=str(listing.get("size_sqm") or ""),
            floor=floor,
            price=self._price(offer),
            # Channel covers stay factual and minimal. Marketing/adviser copy
            # belongs in the rental-detail view, never on the cover itself.
            highlight_1="",
            highlight_2="",
            highlight_3="",
            terms=cover_terms(offer),
        )
        target = (
            Path(output_path).expanduser().resolve()
            if output_path
            else self.output_dir / f"{public_id}_{normalized_style}.png"
        )
        target.parent.mkdir(parents=True, exist_ok=True)
        render_kwargs = {
            "style": normalized_style,
            "source_image": str(cover_source),
            "output_path": str(target),
            "data": data,
        }
        if self.renderer is render_cover:
            from .hero_collage_cover import HeroCoverData, channel_cover_style, render_hero_collage

            gallery = [str(x) for x in (media.gallery_paths or ()) if str(x).strip()]
            approved = [str(x) for x in (media.cover_gallery_paths or ()) if str(x).strip()]
            photos: list[str] = []
            seen: set[str] = set()
            for candidate in [str(cover_source), *(approved or gallery)]:
                if not candidate or not Path(candidate).is_file():
                    continue
                digest = hashlib.sha1(Path(candidate).read_bytes()).hexdigest()
                if digest in seen:
                    continue
                seen.add(digest)
                photos.append(candidate)
            planned = str(getattr(media, "cover_render_source", "") or "")
            hero = planned if planned and Path(planned).is_file() else str(cover_source)
            size = ""
            if facts.get("size_sqm") not in (None, ""):
                size = f"{facts.get('size_sqm')}㎡"
            highlights = [str(h) for h in (facts.get("highlights") or []) if str(h).strip()]
            furniture = ""
            for h in highlights:
                if "家具" in h:
                    furniture = h
                    break
            features = [h for h in highlights if h != furniture][:2]
            payment = ""
            contract = ""
            if str(offer.get("offer_type") or "rent").strip().lower() == "rent":
                payment = _clean_term(offer.get("payment_terms")) or _clean_term(offer.get("deposit_terms"))
                contract = _normalize_contract_label(_clean_term(offer.get("contract_term")))
            price_text = data.price_line()
            suffix = ""
            if price_text.endswith("/月"):
                price_text, suffix = price_text[:-2], "/月"
            project = str(listing.get("project_name") or "").strip()
            area = str(listing.get("public_location_display") or listing.get("canonical_area_display") or "").strip()
            generic = {"侨联地产", "侨联精选", "精选房源", "优质房源", "房源", "金边房源"}
            title = project if project and project not in generic else area
            requested = str(style or "").strip().lower()
            from .price_tag_cover import (
                is_price_tag_style,
                property_kind,
                render_price_tag_cover,
                resolve_price_style,
            )
            import os
            env_style = str(os.environ.get("QIAOLIAN_CHANNEL_COVER_STYLE", "") or "").strip().lower()
            old_styles = {"navy_card", "dark_villa", "left_column", "ref1", "ref2", "ref3", "navy", "dark", "left"}
            use_old = requested in old_styles or (not requested and env_style in old_styles)
            editorial_styles = {"editorial", "editorial_45", "editorial45"}
            float_styles = {"float_ticket", "ticket", "fupiao"}
            variant = requested if requested in editorial_styles | float_styles else ""
            if not variant and not requested and env_style in editorial_styles | float_styles:
                variant = env_style
            if variant and not use_old:
                from .editorial_price_cover import render_editorial_cover, render_float_ticket_cover
                labels = {}
                for item in (getattr(media, "cover_plan", None) or {}).get("photos") or []:
                    if isinstance(item, dict) and item.get("path"):
                        labels[str(item["path"])] = str(item.get("room_type") or "")
                kind = property_kind(
                    property_type,
                    listing.get("property_type"),
                    listing.get("property_subtype"),
                    listing.get("display_title"),
                )
                location = str(listing.get("public_location_display") or listing.get("canonical_area_display") or "").strip()
                hero_data = HeroCoverData(
                    title=title,
                    layout=layout,
                    property_type=property_type,
                    price=price_text,
                    price_suffix=suffix,
                    size=size,
                    floor=floor,
                    furniture=furniture,
                    features=features,
                    payment=payment,
                    contract=contract,
                    location=location or title,
                )
                renderer = render_editorial_cover if variant in editorial_styles else render_float_ticket_cover
                stored = "editorial_45" if variant in editorial_styles else "float_ticket"
                target.parent.mkdir(parents=True, exist_ok=True)
                rendered = renderer(
                    photos=photos,
                    output_path=str(target),
                    data=hero_data,
                    style=variant,
                    total_photos=len(gallery) or len(photos),
                    hero_path=hero,
                    labels=labels,
                    kind=kind,
                )
                rendered_path = Path(rendered).expanduser().resolve()
                if not rendered_path.is_file():
                    raise RuntimeError("cover_renderer_did_not_create_output")
                return RenderedCover(
                    listing_id=str(listing_id),
                    offer_id=str(offer_id),
                    style=stored,
                    source_image=str(cover_source),
                    output_path=str(rendered_path),
                    data=data,
                )
            if not use_old:
                labels = {}
                for item in (getattr(media, "cover_plan", None) or {}).get("photos") or []:
                    if isinstance(item, dict) and item.get("path"):
                        labels[str(item["path"])] = str(item.get("room_type") or "")
                chosen = requested if is_price_tag_style(requested) else (env_style if is_price_tag_style(env_style) else "price_tag")
                price_style = resolve_price_style(chosen)
                kind = property_kind(
                    property_type,
                    listing.get("property_type"),
                    listing.get("property_subtype"),
                    listing.get("display_title"),
                )
                location = str(listing.get("public_location_display") or listing.get("canonical_area_display") or "").strip()
                hero_data = HeroCoverData(
                    title=title,
                    layout=layout,
                    property_type=property_type,
                    price=price_text,
                    price_suffix=suffix,
                    size=size,
                    floor=floor,
                    furniture=furniture,
                    features=features,
                    payment=payment,
                    contract=contract,
                    location=location or title,
                )
                target.parent.mkdir(parents=True, exist_ok=True)
                rendered = render_price_tag_cover(
                    photos=photos,
                    output_path=str(target),
                    data=hero_data,
                    style=price_style,
                    total_photos=len(gallery) or len(photos),
                    hero_path=hero,
                    labels=labels,
                    kind=kind,
                )
                rendered_path = Path(rendered).expanduser().resolve()
                if not rendered_path.is_file():
                    raise RuntimeError("cover_renderer_did_not_create_output")
                stored = price_style if price_style != "price_tag" else "price_tag"
                return RenderedCover(
                    listing_id=str(listing_id),
                    offer_id=str(offer_id),
                    style=stored,
                    source_image=str(cover_source),
                    output_path=str(rendered_path),
                    data=data,
                )
            style_key = channel_cover_style(requested if requested in old_styles else None)
            hero_data = HeroCoverData(
                title=title,
                layout=layout,
                property_type=property_type,
                price=price_text,
                price_suffix=suffix,
                size=size,
                floor=floor,
                furniture=furniture,
                features=features,
                payment=payment,
                contract=contract,
            )
            target.parent.mkdir(parents=True, exist_ok=True)
            rendered = render_hero_collage(
                photos=photos,
                output_path=str(target),
                data=hero_data,
                style=style_key,
                total_photos=len(gallery) or len(photos),
                hero_path=hero,
            )
            rendered_path = Path(rendered).expanduser().resolve()
            if not rendered_path.is_file():
                raise RuntimeError("cover_renderer_did_not_create_output")
            return RenderedCover(
                listing_id=str(listing_id),
                offer_id=str(offer_id),
                style=style_key,
                source_image=str(cover_source),
                output_path=str(rendered_path),
                data=data,
            )
        rendered = self.renderer(**render_kwargs)
        rendered_path = Path(rendered).expanduser().resolve()
        if not rendered_path.is_file():
            raise RuntimeError("cover_renderer_did_not_create_output")
        return RenderedCover(
            listing_id=str(listing_id),
            offer_id=str(offer_id),
            style=normalized_style,
            source_image=str(cover_source),
            output_path=str(rendered_path),
            data=data,
        )


__all__ = ["CoverRenderService", "RenderedCover"]
