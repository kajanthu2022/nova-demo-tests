"""Nova automation runtime client: no dependencies beyond the standard library.

The pipeline receives NOVA, a JSON text {"url", "dispatch", "handoff", "shards"} (or NOVA_URL, NOVA_DISPATCH and
NOVA_HANDOFF). The client exchanges the handoff for a run token for its shard (NOVA_SHARD, default 0) — or, when
NOVA_TOKEN holds a project API token, uses that instead — then reads the manifest and posts events and results.

Secrets and lent passwords are masked in the CI log (GitHub Actions and Azure Pipelines) and removed from everything
the client sends to Nova; Nova removes them again on its side. Test accounts are borrowed from Nova's pools for a
while, renewed in the background and given back; authenticator codes are made by Nova."""
import base64
import contextlib
import hashlib
import hmac
import json
import os
import struct
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

PREFIX = "/api/v1/automation-runtime"
MASK = "***"
MIN_HIDDEN = 4  # shorter values would blank ordinary words


class NovaError(RuntimeError):
    def __init__(self, message, status=0, headers=None):
        super().__init__(message)
        self.status, self.headers = status, dict(headers or {})


def hidden_pieces(value, whole=True):
    """What to hide of a value: the value itself (`whole`) and each of its lines, leaving out pieces too short to hide."""
    text = "" if value is None else str(value)
    lines = [line.strip() for line in text.splitlines()]
    pieces = ([text] if whole or len(lines) <= 1 else []) + (lines if len(lines) > 1 else [])
    return [p for p in pieces if len(p) >= MIN_HIDDEN]


def ci_mask(values, stream=None, environ=None):
    """Ask the CI system to mask these values in the job log (GitHub Actions and Azure Pipelines read these lines
    from the output; GitLab masks only its own CI variables). A value of several lines is masked line by line."""
    env = environ if environ is not None else os.environ
    github, azure = env.get("GITHUB_ACTIONS") == "true", bool(env.get("TF_BUILD"))
    if not (github or azure):
        return 0
    out = stream or sys.stdout
    lines = sorted({p for value in values for p in hidden_pieces(value, whole=False)}, key=lambda p: (-len(p), p))
    for line in lines:
        if github:
            out.write(f"::add-mask::{line}\n")
        if azure:
            out.write(f"##vso[task.setsecret]{line}\n")
    out.flush()
    return len(lines)


def totp(key, at=None, digits=6, period=30, algorithm="SHA1", fresh=0):
    """RFC 6238 time-based one-time password, for accounts outside a Nova run (the key from a local variable): a
    base32 key or an otpauth:// address. With `fresh`, a code with fewer seconds left is skipped for the next one."""
    if isinstance(key, str):
        text = key.strip()
        if text.lower().startswith("otpauth://"):
            from urllib.parse import parse_qs, urlsplit
            query = parse_qs(urlsplit(text).query)
            text = (query.get("secret") or [""])[0]
            digits = int((query.get("digits") or [digits])[0])
            period = int((query.get("period") or [period])[0])
            algorithm = (query.get("algorithm") or [algorithm])[0].upper()
        text = text.replace(" ", "").replace("-", "").upper()
        key = base64.b32decode(text + "=" * (-len(text) % 8))
    at = time.time() if at is None else at
    if fresh and period - at % period < fresh:
        at += period - at % period
    counter = int(at // period)
    digest = hmac.new(key, struct.pack(">Q", counter), getattr(hashlib, algorithm.lower(), hashlib.sha1)).digest()
    offset = digest[-1] & 0x0F
    return str((struct.unpack(">I", digest[offset:offset + 4])[0] & 0x7FFFFFFF) % (10 ** digits)).zfill(digits)


def settings_from_env(environ=None):
    env = environ if environ is not None else os.environ
    raw = env.get("NOVA", "").strip()
    data = {}
    if raw:
        try:
            data = json.loads(raw)
        except ValueError:
            raise NovaError("NOVA is not the JSON value Nova passed to the pipeline")
    url = (env.get("NOVA_URL") or data.get("url") or "").rstrip("/")
    dispatch = env.get("NOVA_DISPATCH") or data.get("dispatch") or ""
    if not url or not dispatch:
        return None
    shard = env.get("NOVA_SHARD", "") or "0"
    if not shard.isdigit():
        raise NovaError("NOVA_SHARD is the shard number, from 0")
    return {"url": url, "dispatch": dispatch, "handoff": env.get("NOVA_HANDOFF") or data.get("handoff") or "", "shard": int(shard),
            "api_token": env.get("NOVA_TOKEN", ""), "token": env.get("NOVA_RUN_TOKEN", "")}


class Runtime:
    def __init__(self, url, dispatch, handoff="", shard=0, api_token="", token="", timeout=30, opener=None):
        self.url, self.dispatch, self.handoff, self.shard = url.rstrip("/"), dispatch, handoff, shard
        self.api_token, self.token, self.timeout = api_token, token, timeout
        self.opener = opener or urllib.request.build_opener(NoRedirect())
        self.lock = threading.Lock()
        self.pending = []
        self.seq_base = 0
        self.seq = 0
        self.failures = 0
        self.hidden = set()  # values to keep out of what this client sends (secrets, lent passwords)
        self.leases = {}  # lease id -> seconds a lease lasts, renewed in the background while held
        self.keeper = None
        self.uncaptured = contextlib.nullcontext  # the pytest plugin lets mask lines past output capturing
        self.mask_stream = None  # where mask lines go (stdout; a pytest-xdist worker uses its error stream)

    @classmethod
    def from_env(cls, environ=None):
        found = settings_from_env(environ)
        return cls(**found) if found else None

    # ------------------------------------------------------------------ HTTP
    def call(self, method, path, body=None, auth=True, content_type="application/json", raw=None, retries=3):
        url = self.url + PREFIX + path
        if not (url.startswith("https://") or url.startswith("http://127.0.0.1") or url.startswith("http://localhost")):
            raise NovaError("Nova's address must use HTTPS")
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        headers = {"Accept": "application/json", "User-Agent": "nova-reporter/1.0"}
        if data is not None:
            headers["Content-Type"] = content_type
        if auth:
            headers["Authorization"] = "Bearer " + self.token
        elif self.api_token:
            headers["Authorization"] = "Bearer " + self.api_token
        last = None
        for attempt in range(retries):
            request = urllib.request.Request(url, data=data, method=method, headers=headers)
            try:
                with self.opener.open(request, timeout=self.timeout) as response:
                    content = response.read()
                    return json.loads(content) if content else {}
            except urllib.error.HTTPError as error:
                detail = error.read().decode("utf-8", "replace")[:500]
                try:
                    detail = json.loads(detail).get("detail", detail)
                except ValueError:
                    pass
                answer_headers = {k.lower(): v for k, v in (error.headers.items() if error.headers else [])}
                if error.code in (429, 502, 503, 504) and attempt + 1 < retries:
                    time.sleep(min(10, 2 ** attempt))
                    last = NovaError(f"Nova answered HTTP {error.code}: {detail}", error.code, answer_headers)
                    continue
                raise NovaError(f"Nova answered HTTP {error.code}: {detail}", error.code, answer_headers) from None
            except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
                last = NovaError(f"Could not reach Nova: {getattr(error, 'reason', error)}")
                if attempt + 1 < retries:
                    time.sleep(min(10, 2 ** attempt))
        raise last

    # ------------------------------------------------------------------ protocol
    def start(self):
        if self.token:
            return self.token
        if not self.handoff and not self.api_token:
            raise NovaError("NOVA has no handoff code; set NOVA_TOKEN to a project API token with the automation scope instead")
        answer = self.call("POST", "/session", {"dispatch": self.dispatch, "handoff": self.handoff, "shard": self.shard}, auth=False)
        self.token = answer["token"]
        return self.token

    def manifest(self):
        return self.call("GET", "/manifest")

    def secrets(self):
        values = self.call("GET", "/secrets").get("environment", {})
        self.remember(values.values())
        return values

    # ------------------------------------------------------------------ keeping values out of reports
    def remember(self, values):
        for value in values:
            self.hidden.update(hidden_pieces(value))

    def mask(self, values=None, stream=None):
        """Mask values in the CI log; by default every value this client was given."""
        with self.uncaptured():
            return ci_mask(sorted(self.hidden if values is None else values, key=len, reverse=True), stream or self.mask_stream)

    def scrub(self, obj):
        """The object with every hidden value replaced by ***, in strings, lists and dicts."""
        if not self.hidden:
            return obj
        if isinstance(obj, str):
            for value in sorted(self.hidden, key=len, reverse=True):
                if value in obj:
                    obj = obj.replace(value, MASK)
            return obj
        if isinstance(obj, list):
            return [self.scrub(x) for x in obj]
        if isinstance(obj, dict):
            return {k: self.scrub(v) for k, v in obj.items()}
        return obj

    # ------------------------------------------------------------------ test accounts
    def lease_account(self, alias, holder="", item_id=None, max_wait=None):
        """Borrow an account of the pool the job names `alias`. While every account is in use Nova answers 423; the
        client waits (as Retry-After says) up to the pool's longest wait, or `max_wait` seconds."""
        started = time.monotonic()
        while True:
            try:
                lease = self.call("POST", "/accounts/lease", {"alias": alias, "holder": holder[:120], "item_id": item_id}, retries=3)
                break
            except NovaError as error:
                if error.status != 423:
                    raise
                limit = max_wait if max_wait is not None else float(error.headers.get("x-nova-max-wait", "120") or 120)
                pause = max(0.5, float(error.headers.get("retry-after", "2") or 2))
                if time.monotonic() - started + pause > limit:
                    raise NovaError(f"No {alias} account became free within {int(limit)} seconds: {error}", 423, error.headers) from None
                time.sleep(pause)
        account = lease.get("account") or {}
        self.remember([account.get("password", "")])
        self.mask([account.get("password", "")])
        with self.lock:
            self.leases[lease["lease_id"]] = max(60, int(lease.get("lease_seconds") or 900))
        self._keep_alive()
        return lease

    def renew_account(self, lease_id):
        return self.call("POST", f"/accounts/leases/{lease_id}/renew", {}, retries=2)

    def return_account(self, lease_id):
        with self.lock:
            self.leases.pop(lease_id, None)
        return self.call("DELETE", f"/accounts/leases/{lease_id}", retries=2)

    def account_code(self, lease_id):
        """The lent account's current authenticator code ({"code", "valid_for", ...}); the key stays in Nova."""
        return self.call("POST", f"/accounts/leases/{lease_id}/code", {}, retries=2)

    def _keep_alive(self):
        """Renew held leases in the background, a third of the way through each lease, until none is held."""
        with self.lock:
            if self.keeper is not None:
                return

            def renew():
                while True:
                    with self.lock:
                        if not self.leases:
                            self.keeper = None
                            return
                        pause = max(20, min(self.leases.values()) / 3)
                    time.sleep(pause)
                    with self.lock:
                        held = list(self.leases)
                    for lease_id in held:
                        try:
                            self.renew_account(lease_id)
                        except NovaError as error:
                            if error.status in (404, 409, 410):  # ended in Nova: forget it
                                with self.lock:
                                    self.leases.pop(lease_id, None)

            self.keeper = threading.Thread(target=renew, name="nova-account-leases", daemon=True)
            self.keeper.start()

    def return_all(self):
        with self.lock:
            held = list(self.leases)
        for lease_id in held:
            try:
                self.return_account(lease_id)
            except NovaError:
                pass

    def next(self, count=5):
        """A queued run: claim the next tests for this shard ({"tests", "remaining", "done"})."""
        return self.call("POST", "/next", {"count": count})

    def reveal(self, item_ids):
        return self.call("POST", "/test-data", {"item_ids": list(item_ids)}).get("values", {})

    def put_value(self, key, value, sensitive=False, item_id=None, attempt=1):
        """Share a value with the tests after this one in the run (JSON, up to 64 KB; sensitive values never show in Nova)."""
        from urllib.parse import quote
        return self.call("PUT", "/values/" + quote(str(key), safe=""), {"value": value, "sensitive": bool(sensitive), "item_id": item_id, "attempt": attempt})

    def get_value(self, key, item_id=None, wait=0):
        """A value another test of the run shared; Nova waits up to `wait` seconds (at most 20) for it, then answers 404."""
        from urllib.parse import quote, urlencode
        query = urlencode({k: v for k, v in (("item_id", item_id), ("wait", int(wait))) if v})
        return self.call("GET", "/values/" + quote(str(key), safe="") + ("?" + query if query else ""), retries=1)

    def values(self):
        return self.call("GET", "/values").get("values", [])

    def control(self):
        return self.call("GET", "/control", retries=1)

    def event(self, kind, **fields):
        with self.lock:
            self.seq += 1
            self.pending.append({"seq": self.seq_base + self.seq, "kind": kind, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                 **{k: v for k, v in fields.items() if v is not None}})

    def flush(self):
        """Send what is waiting, 500 at a time; on failure keep it for the next try (events count once on the server)."""
        while True:
            with self.lock:
                batch = self.pending[:500]
            if not batch:
                return True
            try:
                self.call("POST", "/events", {"events": self.scrub(batch)}, retries=2)
            except NovaError:
                self.failures += 1
                return False
            with self.lock:
                self.pending = self.pending[len(batch):]

    def report(self, tests, final=True):
        out = {"recorded": 0, "duplicates": 0, "unmatched": [], "errors": []}
        chunks = [tests[i:i + 1000] for i in range(0, len(tests), 1000)] or [[]]
        for index, chunk in enumerate(chunks):
            answer = self.call("POST", "/report", {"tests": self.scrub(chunk), "final": final and index == len(chunks) - 1})
            for key in ("recorded", "duplicates"):
                out[key] += answer.get(key, 0)
            out["unmatched"] += answer.get("unmatched", [])
            out["errors"] += answer.get("errors", [])
            out["state"] = answer.get("state")
        return out

    def attach(self, item_id, path=None, content=None, filename=None, content_type="application/octet-stream", attempt=1, step_index=None):
        if path is not None:
            with open(path, "rb") as handle:
                content = handle.read()
            filename = filename or os.path.basename(path)
        if self.hidden and b"\x00" not in content[:8192]:  # text of any kind (logs, HAR, JSON): images and archives are left alone
            try:
                content = self.scrub(content.decode("utf-8")).encode("utf-8")
            except UnicodeDecodeError:
                pass
        filename = self.scrub(filename or "attachment")
        boundary = "nova" + uuid.uuid4().hex
        parts = []
        fields = {"item_id": item_id, "attempt": str(attempt), **({"step_index": str(step_index)} if step_index is not None else {})}
        for name, value in fields.items():
            parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode())
        safe = (filename or "attachment").replace('"', "")
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{safe}"\r\nContent-Type: {content_type}\r\n\r\n'.encode() + content + b"\r\n")
        parts.append(f"--{boundary}--\r\n".encode())
        return self.call("POST", "/attachments", raw=b"".join(parts), content_type=f"multipart/form-data; boundary={boundary}")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


# ---------------------------------------------------------------------- matching tests to the manifest
STATUS = {"passed": "passed", "failed": "failed", "skipped": "skipped", "error": "failed", "broken": "failed", "timedout": "failed",
          "timedOut": "failed", "interrupted": "blocked"}


class Manifest:
    """Which execution of the run a framework test is: by case code (and data row), else by automation ID."""
    def __init__(self, data):
        self.data = data or {}
        self.tests = self.data.get("tests", [])
        self.by_code, self.by_script = {}, {}
        self.by_item = {t["item_id"]: t for t in self.tests}
        self.on_failure = ((self.data.get("job") or {}).get("dependencies") or {}).get("on_failure", "block")
        for test in self.tests:
            self.by_code.setdefault(test["code"].lower(), []).append(test)
            for script in test.get("scripts") or ([test["automation_id"]] if test.get("automation_id") else []):
                self.by_script.setdefault(script, []).append(test)

    def rows(self, code):
        return sorted([t for t in self.by_code.get(code.lower(), []) if t.get("row")], key=lambda t: t["row"])

    def resolve(self, code=None, row=None, identity=None):
        options = []
        if code:
            options = self.by_code.get(code.lower(), [])
        elif identity:
            options = self.by_script.get(identity, [])
        if row is not None:
            options = [t for t in options if t.get("row") == row]
        return options[0] if len(options) == 1 else None
