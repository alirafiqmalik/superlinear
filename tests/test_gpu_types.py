import pytest

from lib.gpu_types import canonical_gpu_type


@pytest.mark.parametrize("spelling, canonical", [
    ("1080_ti", "1080ti"), ("2080_ti", "2080ti"), ("2080-ti", "2080ti"), ("RTX_8000", "rtx8000"),
    ("titan_x", "titanx"), ("titan x", "titanx"), (" a100 ", "a100"), ("l40s", "l40s"),
    ("gpu:unspecified", "gpu:unspecified"),
])
def test_a_separator_before_digits_or_a_model_suffix_goes_away(spelling, canonical):
    assert canonical_gpu_type(spelling) == canonical


@pytest.mark.parametrize("spelling, canonical", [
    ("h200_nvl", "h200_nvl"), ("h200-nvl", "h200_nvl"), ("a100_80gb", "a100_80gb"), ("gtx_aa", "gtx_aa"),
])
def test_a_separator_before_a_word_becomes_one_underscore(spelling, canonical):
    assert canonical_gpu_type(spelling) == canonical
