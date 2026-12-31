from pathlib import Path

from PIL import Image

from v3_core.media.hero_collage_cover import HeroCoverData
from v3_core.media.price_tag_cover import property_kind, render_price_tag_cover


def _photo(path: Path, color, size=(800, 600)):
    Image.new("RGB", size, color).save(path)
    return str(path)


def test_property_kind_splits_apartments_and_villas():
    assert property_kind("公寓") == "apartment"
    assert property_kind("单间") == "apartment"
    assert property_kind("双拼别墅") == "villa"
    assert property_kind("独栋") == "villa"
    assert property_kind("联排") == "villa"
    assert property_kind("排屋") == "villa"


def test_price_tag_layouts_render(tmp_path):
    colors = [(200, 40, 40), (40, 180, 40), (40, 40, 200), (200, 180, 40), (180, 40, 180), (40, 180, 180), (120, 80, 40)]
    photos = [_photo(tmp_path / f"p{i}.jpg", color) for i, color in enumerate(colors)]
    labels = {photos[0]: "外观", photos[2]: "客厅"}
    data = HeroCoverData(
        title="BKK1",
        location="BKK1",
        layout="2房1卫",
        property_type="公寓",
        price="$850",
        price_suffix="/月",
        payment="押1付1",
        contract="合同1年",
        furniture="家具家电全",
    )
    expected = {
        ("price_tag", "apartment"): (1500, 1000),
        ("price_tag_apt_wide", "apartment"): (1500, 1000),
        ("price_tag_apt_grid", "apartment"): (1500, 1000),
        ("price_tag_3", "apartment"): (1500, 1000),
        ("price_tag_4", "apartment"): (1500, 1000),
        ("price_tag", "villa"): (1080, 1350),
    }
    for style, kind in expected:
        out = tmp_path / f"{style}_{kind}.jpg"
        render_price_tag_cover(
            photos=photos,
            output_path=out,
            data=data,
            style=style,
            kind=kind,
            labels=labels,
            total_photos=len(photos),
        )
        with Image.open(out) as image:
            assert image.size == expected[(style, kind)]
    few = photos[:3]
    out = tmp_path / "few.jpg"
    render_price_tag_cover(photos=few, output_path=out, data=data, style="price_tag", kind="apartment", total_photos=3)
    with Image.open(out) as image:
        assert image.size == (1500, 1000)
