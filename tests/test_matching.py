from slicer_profiles_db.brands import BRAND_MAPS
from slicer_profiles_db.matching import match_printer_model
from slicer_profiles_db.models import SlicerType

MODELS = [
    {"id": 301, "brand": "Prusa", "name": "XL"},
    {"id": 870, "brand": "Prusa", "name": "XL+"},
]


def match(name: str) -> set[int]:
    return match_printer_model(
        MODELS,
        ["Prusa"],
        {},
        "PrusaResearch",
        name,
        BRAND_MAPS[SlicerType.PRUSASLICER],
    )


def test_a_multi_tool_configuration_is_the_printer_it_is_built_on():
    assert match("Original Prusa XL - 2T") == {301}
    assert match("Original Prusa XL - 5T Input Shaper") == {301}
    assert match("Prusa XL+ 2T") == {870}
    assert match("Prusa XL+ 5T") == {870}


def test_single_tool_printers_still_match():
    assert match("Original Prusa XL") == {301}
    assert match("Original Prusa XL Input Shaper") == {301}
    assert match("Prusa XL+") == {870}
