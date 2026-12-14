"""pytest options shared by the tests.

--update-goldens   the golden tests write their current output to output_GOLDEN.json instead of comparing (see
                   tests.check_golden). Only the tests selected run, so `pytest tests/test_simple --update-goldens`
                   rewrites that one golden. CI never passes it.
"""
import pytest


def pytest_addoption(parser):
    parser.addoption("--update-goldens", action="store_true", default=False,
                     help="Golden tests: write the current output to output_GOLDEN.json instead of comparing")


@pytest.fixture
def update_goldens(request) -> bool:
    return request.config.getoption("--update-goldens")
