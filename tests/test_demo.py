
import pytest

def test_addition_works():
    """Verify that adding 2 and 2 produces 4."""

    assert 2 + 2 == 4


def test_text_matches():
    """Verify that two text values are equal."""

    assert "nova".upper() == "NOVA!", "fails on purpose, to see a failure in Nova"
