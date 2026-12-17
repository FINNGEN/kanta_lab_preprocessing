"""pytest options shared by the tests.

fresh_refs         the engine's reference tables read fresh (no pickle cache, loaders' caches cleared).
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


@pytest.fixture
def fresh_refs(monkeypatch):
    """The engine's reference tables read fresh from the paths in config: no pickle cache, and every loader's memo
    cleared before and after the test. Yields the clearing function, for a test that points config at another file."""
    from kanta.engine import reference_data

    def clear():
        for f in vars(reference_data).values():
            if hasattr(f, "cache_clear"):
                f.cache_clear()

    monkeypatch.setattr(reference_data, "_CACHE_DIR", None)
    clear()
    yield clear
    clear()
