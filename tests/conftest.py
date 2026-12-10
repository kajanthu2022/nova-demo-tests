import pathlib
import re

import pytest
import nova_pytest as nova                                    # [Nova]

ARTIFACTS = pathlib.Path("artifacts/screenshots")


def folder_for(nodeid: str) -> pathlib.Path:
    path = ARTIFACTS / re.sub(r"[^A-Za-z0-9_.-]+", "_", nodeid)[:150]
    path.mkdir(parents=True, exist_ok=True)
    return path


@pytest.hookimpl(wrapper=True)
def pytest_runtest_call(item):
    """On failure, take a screenshot during the call phase, so pytest-nova sends it.
    Files attached in fixture teardown are not sent (plugin.py L266-270)."""
    try:
        return (yield)
    except BaseException as error:
        page = item.funcargs.get("page")
        if page is not None and not isinstance(error, pytest.skip.Exception):
            path = folder_for(item.nodeid) / "failure.png"
            try:
                page.screenshot(path=str(path), full_page=True)
                nova.attach(str(path))                        # [Nova] uploaded at the end of the session
            except Exception:
                pass                                          # never hide the real failure
        raise
