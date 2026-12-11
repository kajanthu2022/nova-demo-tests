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

When Nova starts the pipeline (NOVA is set), only the tests of the run's manifest run, in the order their
dependencies need, Nova's secrets are in the environment, and each test's steps and result appear live in Nova. A
test whose prerequisite failed is not started and shows as blocked by it. Secrets and lent passwords are masked in the CI log
(GitHub Actions, Azure Pipelines) and kept out of what is sent to Nova. Without NOVA the plugin does nothing,
published values stay in this process, and nova.account("MAKER") reads NOVA_ACCOUNT_MAKER_USERNAME,
NOVA_ACCOUNT_MAKER_PASSWORD and NOVA_ACCOUNT_MAKER_TOTP (an authenticator key) from the environment."""
from __future__ import annotations

import contextlib
import threading
import time
from dataclasses import dataclass, field

import pytest

_local = threading.local()
STATE = {"runtime": None, "manifest": None}
_VALUES = {}  # without Nova: values the tests of this process share
_MISSING = object()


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


@contextlib.contextmanager
def step(title, index=None):
    """A named step of the test: shown live in Nova. `index` is the case step it checks (0-based), if any."""
    started = time.monotonic()
    current = getattr(_local, "test", None)
    error = None
    try:
        yield
    except BaseException as exc:
        error = exc
        raise
    finally:
        duration = int((time.monotonic() - started) * 1000)
        status = "failed" if error is not None and not isinstance(error, pytest.skip.Exception) else "passed"
        entry = {"title": str(title)[:500], "status": status, "duration_ms": duration, **({"index": index} if index is not None else {}),
                 **({"error": str(error)[:1000]} if error is not None else {})}
        if current is not None:
            current["steps"].append(entry)
            runtime = STATE.get("runtime")
            if runtime is not None and current.get("item_id"):
                runtime.event("step.finished", item_id=current["item_id"], title=entry["title"], status=status, duration_ms=duration)


def attach(path=None, content=None, name=None, content_type=None):
    """Attach evidence (a file path, or bytes with a name) to this test's result in Nova."""
    current = getattr(_local, "test", None)
    if current is None:
        return
    import mimetypes
    kind = content_type or (mimetypes.guess_type(name or path or "")[0] or "application/octet-stream")
    current["attachments"].append({"path": str(path) if path else None, "content": content, "name": name, "content_type": kind})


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
