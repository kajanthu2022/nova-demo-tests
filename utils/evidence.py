import nova_pytest as nova                                    # [Nova]
from tests.conftest import folder_for


def screenshot(page, request, name: str):
    """Save a screenshot and attach it to this test's Nova result (not to a single step: not supported)."""
    path = folder_for(request.node.nodeid) / f"{name}.png"
    page.screenshot(path=str(path))
    nova.attach(str(path))                                    # [Nova] needs a file path; bytes are dropped
    return path
