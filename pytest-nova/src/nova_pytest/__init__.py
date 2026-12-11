"""Run pytest tests from Nova and report them live.

    import nova_pytest as nova

    @nova.case("TC-12")
    def test_checkout(): ...

    @nova.case("TC-14")
    @pytest.mark.parametrize("nova_row", nova.rows("TC-14", default=[{"user": "ana"}]))
    def test_sign_in(nova_row):
        with nova.step("Sign in as " + nova_row.values["user"]):
            ...
        nova.attach("screenshot.png")

Dependent tests share values through Nova (test 1 creates an order, tests 2 and 3 use it):

    @nova.case("TC-20")
    def test_create_order():
        nova.publish("order.id", create_order())

    @nova.case("TC-21")   # TC-21 depends on TC-20 in Nova
    def test_ship_order():
        ship(nova.need("order.id"))

Tests sign in with accounts borrowed from Nova's pools: the job asks for a role (MAKER), each worker gets its own
login for the test, and authenticator codes come from Nova:

    def test_approve_payment(page):
        with nova.account("MAKER") as maker, nova.account("CHECKER") as checker:
            sign_in(page, maker.username, maker.password, code=maker.code())

Steps check the case's own steps: give `index` (0-based), or start the title with "Step N". Evidence goes to the step
running when it is attached, and screenshots come from the test's Playwright page or Selenium driver:

    def test_sign_in(page):
        with nova.step("Step 1: Open the sign-in page"):
            page.goto(BASE_URL + "/login")
            nova.screenshot("sign-in page")

When Nova starts the pipeline (NOVA is set), only the tests of the run's manifest run, in the order their
dependencies need, Nova's secrets are in the environment, and each step appears in Nova as it starts and ends (sent
within a moment, without the test waiting for Nova); a test's result and its evidence follow as soon as it ends. A
test whose prerequisite failed is not started and shows as blocked by it. Whatever keeps tests from reporting is sent
too: tests that match no case of the run, files that do not load, a session that stops early. Secrets and lent
passwords are masked in the CI log (GitHub Actions, Azure Pipelines) and kept out of what is sent to Nova. Without
NOVA the plugin does nothing, published values stay in this process, and nova.account("MAKER") reads
NOVA_ACCOUNT_MAKER_USERNAME, NOVA_ACCOUNT_MAKER_PASSWORD and NOVA_ACCOUNT_MAKER_TOTP (an authenticator key) from the
environment."""
from __future__ import annotations

import contextlib
import inspect
import itertools
import os
import re
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field

import pytest

_local = threading.local()
STATE = {"runtime": None, "manifest": None}
_VALUES = {}  # without Nova: values the tests of this process share
_MISSING = object()
_CURRENT = object()  # attach(): to the step running now
STEP_TITLE = re.compile(r"^\s*step\s+(\d+)\b", re.IGNORECASE)  # "Step 2: Pay" checks the case's step 2, as the other reporters read it
MAX_STEP_INDEX = 199  # Nova keeps the results of a case's first 200 steps
BROWSERS = ("page", "driver", "selenium", "browser", "web_driver", "webdriver")  # fixtures that usually hold the test's browser
_numbers = itertools.count(1)


@dataclass
class Row:
    """A test data row of a case: its number in the dataset and its values (sensitive ones masked unless revealed)."""
    number: int | None
    values: dict = field(default_factory=dict)
    code: str = ""
    item_id: str = ""

    def __repr__(self):
        return f"row{self.number}" if self.number else "data"


def case(code):
    """The Nova test case this test runs, such as TC-12."""
    return pytest.mark.nova_case(code)


def rows(code, default=None):
    """The test data rows of a case in this run, for pytest.mark.parametrize. Without Nova, `default` (a list of
    dicts) is used so the test still runs locally."""
    manifest = STATE.get("manifest")
    if manifest is not None:
        found = manifest.rows(code)
        return [pytest.param(Row(t["row"], dict(t.get("data") or {}), code, t["item_id"]), id=f"row{t['row']}") for t in found]
    return [pytest.param(Row(i, dict(values), code), id=f"row{i}") for i, values in enumerate(default or [], start=1)]


def step_index(title, index=None):
    """The case step (0-based) a framework step checks: `index` when given, else "Step N" at the start of the title."""
    if index is None:
        match = STEP_TITLE.match(str(title))
        index = int(match.group(1)) - 1 if match else None
    return index if isinstance(index, int) and not isinstance(index, bool) and 0 <= index <= MAX_STEP_INDEX else None


@contextlib.contextmanager
def step(title, index=None):
    """A named step of the test, shown in Nova as it starts and as it ends. `index` is the case step it checks
    (0-based); without it, a title that starts with "Step N" checks the case's step N. A step that fails takes a
    screenshot when the run asks for them (--nova-screenshots)."""
    title = str(title)[:500]
    index = step_index(title, index)
    current = getattr(_local, "test", None)
    runtime = STATE.get("runtime")
    live = runtime is not None and current is not None and bool(current.get("item_id"))
    number = None
    if current is not None:
        current["step_count"] = number = current.get("step_count", 0) + 1
        current.setdefault("step_stack", []).append({"title": title, "index": index, "number": number})
    detailed = live and runtime.supports("steps")
    if live:
        runtime.event("step.started", item_id=current["item_id"], title=title, attempt=current.get("attempt", 1),
                      **({"index": index, "number": number} if detailed else {}))
    started = time.monotonic()
    error = None
    try:
        yield
    except BaseException as exc:
        error = exc
        raise
    finally:
        duration = int((time.monotonic() - started) * 1000)
        skipped = error is not None and isinstance(error, pytest.skip.Exception)
        status = "skipped" if skipped else "failed" if error is not None else "passed"
        message = _describe(error) if error is not None else ""
        entry = {"title": title, "status": status, "duration_ms": duration, **({"index": index} if index is not None else {}),
                 **({"error": message[:1000]} if message else {})}
        if current is not None:
            mode = STATE.get("screenshots") or "off"
            if status == "failed" and mode != "off" and not current.get("failure_shot"):
                current["failure_shot"] = bool(screenshot(f"step {number} failed", step=index))
            elif mode == "every-step" and status != "failed":
                screenshot(f"step {number}", step=index)
            stack = current.get("step_stack") or []
            if stack:
                stack.pop()
            current["steps"].append(entry)
        if live:
            runtime.event("step.finished", item_id=current["item_id"], title=title, status=status, duration_ms=duration, attempt=current.get("attempt", 1),
                          **({"message": message[:1000]} if message else {}), **({"index": index, "number": number} if detailed else {}))


def _describe(error):
    text = str(error).strip()
    return f"{type(error).__name__}: {text}" if text and not isinstance(error, AssertionError) else text or type(error).__name__


def _step_now(current):
    """The case step the test is in now: the innermost running step that checks one."""
    for running in reversed(current.get("step_stack") or []):
        if running.get("index") is not None:
            return running["index"]
    return None


def _evidence_folder(current):
    root = os.environ.get("NOVA_EVIDENCE_DIR") or os.path.join(tempfile.gettempdir(), "nova-evidence")
    name = re.sub(r"[^A-Za-z0-9._-]+", "_", current.get("nodeid") or "test").strip("_")[-120:] or "test"
    folder = os.path.join(root, f"{os.getpid()}", name)
    os.makedirs(folder, exist_ok=True)
    return folder


def _evidence_path(current, name):
    base, ext = os.path.splitext(re.sub(r"[^A-Za-z0-9._ -]+", "_", str(name)).strip() or "attachment")
    return os.path.join(_evidence_folder(current), f"{next(_numbers):03d}-{base[:80]}{ext[:10]}")


def attach(path=None, content=None, name=None, content_type=None, step=_CURRENT):
    """Attach evidence to this test's result in Nova: a file, or `content` (bytes or text) saved under `name`. It
    goes to the case step running now (a step with an index), to `step` (a case step, 0-based), or to the result
    alone (step=None), and is sent as soon as the test ends. Returns the file sent, or None outside a test."""
    current = getattr(_local, "test", None)
    if current is None:
        return None
    if path is None and content is None:
        raise ValueError("nova.attach needs a file path or the content")
    made = False
    if path is None:
        data = content.encode("utf-8") if isinstance(content, str) else bytes(content)
        path = _evidence_path(current, name or "attachment.txt")
        with open(path, "wb") as handle:
            handle.write(data)
        made = True
    index = _step_now(current) if step is _CURRENT else step_index("", step) if step is not None else None
    import mimetypes
    kind = content_type or mimetypes.guess_type(name or str(path))[0] or ""
    current["attachments"].append({"id": uuid.uuid4().hex, "path": os.path.abspath(str(path)), "name": os.path.basename(name) if name else os.path.basename(str(path)),
                                   "content_type": kind, "step_index": index, "made": made})
    return str(path)


def browser(current=None):
    """The test's browser: a Playwright page (sync API) or a Selenium WebDriver among its fixtures, else None."""
    current = current if current is not None else getattr(_local, "test", None)
    item = (current or {}).get("item")
    values = dict(getattr(item, "funcargs", None) or {})
    named = [values[n] for n in BROWSERS if n in values]
    for candidate in named + [v for k, v in values.items() if k not in BROWSERS]:
        if callable(getattr(candidate, "screenshot", None)) and callable(getattr(candidate, "goto", None)):
            return candidate  # Playwright Page
        if callable(getattr(candidate, "save_screenshot", None)) and callable(getattr(candidate, "get", None)):
            return candidate  # Selenium WebDriver
    return None


def screenshot(name=None, step=_CURRENT, full_page=True):
    """Take a screenshot of the test's browser (a Playwright page or Selenium driver among its fixtures) and attach
    it, to the step running now unless `step` says otherwise. Returns the file, or None when the test has no browser
    or the screenshot could not be taken (a test never fails for want of a screenshot)."""
    current = getattr(_local, "test", None)
    target = browser(current)
    if target is None:
        return None
    path = _evidence_path(current, (name or "screenshot") + ".png")
    try:
        if callable(getattr(target, "goto", None)):
            made = target.screenshot(path=path, full_page=full_page)
            if inspect.isawaitable(made):  # the async API: the test takes its own screenshots
                getattr(made, "close", lambda: None)()
                return None
        else:
            target.save_screenshot(path)
    except Exception:  # a closed page or a crashed browser: no screenshot
        return None
    if not os.path.isfile(path):
        return None
    return attach(path, content_type="image/png", step=step)


def publish(key, value, sensitive=False):
    """Share a value (anything JSON can hold, up to 64 KB) with the tests after this one in the same automated run.
    `sensitive` values are never shown in Nova. Publishing the key again replaces it."""
    _VALUES[key] = value
    runtime = STATE.get("runtime")
    if runtime is None:
        return
    current = getattr(_local, "test", None) or {}
    runtime.put_value(key, value, sensitive=sensitive, item_id=current.get("item_id"), attempt=current.get("attempt", 1))


def need(key, timeout=60, default=_MISSING):
    """A value an earlier test of this run published, waiting up to `timeout` seconds for it. Without it the test
    fails with LookupError (or `default` is returned when given)."""
    runtime = STATE.get("runtime")
    if runtime is None:
        if key in _VALUES:
            return _VALUES[key]
        if default is not _MISSING:
            return default
        raise LookupError(f"No earlier test published {key!r}")
    current = getattr(_local, "test", None) or {}
    deadline = time.monotonic() + max(0, timeout)
    while True:
        left = int(deadline - time.monotonic())
        try:
            return runtime.get_value(key, item_id=current.get("item_id"), wait=max(0, min(20, left)))["value"]
        except Exception as error:  # NovaError; a 404 means no test has published it yet
            if "HTTP 404" not in str(error):
                raise
            if time.monotonic() >= deadline:
                if default is not _MISSING:
                    return default
                raise LookupError(f"No earlier test of this Nova run published {key!r} within {timeout} seconds") from None


class Account:
    """A test account lent to this test: user name, password, details, and authenticator codes. Give it back with
    release() or by leaving a `with` block; a test's accounts go back when it ends anyway."""

    def __init__(self, alias, lease=None, local=None):
        self.alias, self.lease_id = alias, (lease or {}).get("lease_id", "")
        details = (lease or {}).get("account") or local or {}
        self.name, self.application, self.role = details.get("name", alias), details.get("application", ""), details.get("role", alias)
        self.environment, self.username, self.password = details.get("environment", ""), details.get("username", ""), details.get("password", "")
        self.attributes = dict(details.get("attributes") or {})
        self.expires_at = (lease or {}).get("expires_at")
        self.mfa = (lease or {}).get("mfa") or ({"kind": "totp"} if (local or {}).get("totp") else None)
        self._totp = (local or {}).get("totp", "")
        self.released = False

    def code(self):
        """The current authenticator code (a fresh one when the current one is about to end)."""
        if not self.mfa:
            raise LookupError(f"Account {self.name} has no authenticator")
        runtime = STATE.get("runtime")
        if self.lease_id and runtime is not None:
            return runtime.account_code(self.lease_id)["code"]
        from .runtime import totp
        return totp(self._totp, fresh=5)

    def release(self):
        if self.released:
            return
        self.released = True
        runtime = STATE.get("runtime")
        if self.lease_id and runtime is not None:
            try:
                runtime.return_account(self.lease_id)
            except Exception:  # NovaError: the lease lapses and Nova takes the account back at the run's end
                pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.release()

    def __repr__(self):
        return f"Account({self.alias!r}, {self.username!r})"  # never the password


def account(alias, wait=None, keep=False):
    """Borrow an account for the role the job names `alias` (such as MAKER) from Nova's pool. While every account of
    the pool is in use the test waits for one, up to the pool's longest wait (or `wait` seconds). The account goes
    back when the test ends, or at the end of the session with `keep=True`."""
    import os
    runtime = STATE.get("runtime")
    current = getattr(_local, "test", None)
    if runtime is None:
        prefix = f"NOVA_ACCOUNT_{alias.upper()}_"
        if not os.environ.get(prefix + "USERNAME"):
            raise LookupError(f"No Nova run and no {prefix}USERNAME: set it (and {prefix}PASSWORD) to run this test locally")
        return Account(alias, local={"username": os.environ[prefix + "USERNAME"], "password": os.environ.get(prefix + "PASSWORD", ""),
                                     "totp": os.environ.get(prefix + "TOTP", "")})
    holder = f"{os.environ.get('PYTEST_XDIST_WORKER', 'main')} {(current or {}).get('nodeid', '')}".strip()
    lent = Account(alias, lease=runtime.lease_account(alias, holder=holder, item_id=(current or {}).get("item_id"), max_wait=wait))
    if current is not None and not keep:
        current.setdefault("accounts", []).append(lent)
    return lent


def data(row=None):
    """The real values of this test's test data row (sensitive values revealed when the job allows it; audited)."""
    current = getattr(_local, "test", None)
    runtime = STATE.get("runtime")
    item_id = (row.item_id if isinstance(row, Row) else None) or (current or {}).get("item_id")
    if runtime is None or not item_id:
        return dict(row.values) if isinstance(row, Row) else {}
    return runtime.reveal([item_id]).get(item_id, {})
