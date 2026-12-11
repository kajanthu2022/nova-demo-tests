"""Nova automation runtime client: no dependencies beyond the standard library.

The pipeline receives NOVA, a JSON text {"url", "dispatch", "handoff", "shards"} (or NOVA_URL, NOVA_DISPATCH and
NOVA_HANDOFF). The client exchanges the handoff for a run token for its shard (NOVA_SHARD, default 0) — or, when
NOVA_TOKEN holds a project API token, uses that instead — then reads the manifest and posts events and results.

Events go out live: a background thread sends what is waiting a moment after it happens, in order, and keeps it
through network trouble (resending is safe: Nova counts each event once); the test that made an event never waits
for Nova. A result too large for one event goes at once as a report of its own, whole. Evidence follows the same
way, each file as soon as Nova holds the result it belongs to. Nova's answers are read: an event it did not take is
counted and said at the end. A server that does not list a capability in the manifest ("steps", "diagnostics") is
sent only what it understands.

The end of a shard goes in the order Nova needs (finish()): every result, then run.finished, then the final report,
then the evidence still waiting; so Nova judges the run with every result in.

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
VERSION = "1.1.1"
MASK = "***"
MIN_HIDDEN = 4  # shorter values would blank ordinary words
GATHER = 0.15  # seconds the live sender waits for events that come together, so a burst goes in one call
MAX_PENDING = 20_000  # events kept while Nova cannot be reached; beyond that the oldest step events go first
MAX_ATTACHMENT = 50 * 1024 * 1024  # Nova keeps files up to 50 MB
MAX_EVENT = 62_000  # Nova keeps an event of up to 64 KB, as event_size() measures it
MAX_CALL = 900_000  # bytes of events in one call (Nova takes up to 1 MB)
MAX_REPORT = 8_000_000  # bytes of results in one report (Nova takes up to 10 MB)
MAX_STEP_INDEX = 199  # Nova keeps the results of a case's first 200 steps
LIMITS = {"identity": 500, "case": 30, "title": 300, "file": 500, "status": 20, "error": 20000, "stack": 30000, "stdout": 20000}  # a result's longest texts
SENDABLE = {"image/png", "image/jpeg", "image/webp", "application/pdf", "text/plain", "text/csv", "application/json", "application/xml", "video/mp4",
            "video/webm", "application/zip", "text/html"}
BY_EXTENSION = {".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".webp": "image/webp", ".pdf": "application/pdf", ".txt": "text/plain",
                ".log": "text/plain", ".csv": "text/csv", ".json": "application/json", ".har": "application/json", ".xml": "application/xml",
                ".mp4": "video/mp4", ".webm": "video/webm", ".zip": "application/zip", ".html": "text/html", ".htm": "text/html"}


def sendable_type(path, given=""):
    """The type Nova keeps a file as, or "" for a file Nova does not keep (Playwright traces are zip files)."""
    kind = (given or "").split(";")[0].strip().lower()
    if kind in SENDABLE:
        return kind
    by_name = BY_EXTENSION.get(os.path.splitext(str(path))[1].lower(), "")
    if by_name:
        return by_name
    return "text/plain" if kind.startswith("text/") else ""


def millis(value):
    try:
        return min(604_800_000, max(0, int(round(float(value)))))
    except (TypeError, ValueError, OverflowError):
        return 0


def attempt_number(value):
    """An attempt as Nova takes it: 1 to 20."""
    try:
        return min(20, max(1, int(value)))
    except (TypeError, ValueError, OverflowError):
        return 1


def event_size(event):
    """What Nova keeps of an event, measured as Nova measures it (json.dumps), with room for the fields it fills in
    itself (a result's and its steps' defaults)."""
    kept = {k: v for k, v in event.items() if k not in ("seq", "kind", "at", "item_id")}
    steps = (kept.get("result") or {}).get("steps") or []
    return len(json.dumps(kept, default=str)) + 300 + 20 * len(steps)


def valid(report):
    """A result as Nova takes it: its texts within Nova's limits, its attempt from 1 to 20, at most 200 steps (each
    within Nova's limits) and 50 tests it was blocked by."""
    out = dict(report)
    for key, limit in LIMITS.items():
        if out.get(key) is not None:
            out[key] = str(out[key])[:limit]
    if "attempt" in out:
        out["attempt"] = attempt_number(out["attempt"])
    if "duration_ms" in out:
        out["duration_ms"] = millis(out["duration_ms"])
    if isinstance(out.get("blocked_by"), list):
        out["blocked_by"] = out["blocked_by"][:50]
    if isinstance(out.get("steps"), list):
        steps = []
        for step in out["steps"][:200]:
            kept = dict(step, title=str(step.get("title") or "")[:500], status=str(step.get("status") or "passed")[:20])
            if kept.get("duration_ms") is not None:
                kept["duration_ms"] = millis(kept["duration_ms"])
            if kept.get("error") is not None:
                kept["error"] = str(kept["error"])[:5000]
            index = kept.get("index")
            if index is not None and not (isinstance(index, int) and not isinstance(index, bool) and 0 <= index <= MAX_STEP_INDEX):
                kept.pop("index")
            steps.append(kept)
        out["steps"] = steps
    return out


def fitted(diagnostics):
    """Diagnostics one event can carry: the longest lists are cut short until they fit (their totals still count all)."""
    out = dict(diagnostics)
    for key in ("unselected", "errors", "missing"):
        while out.get(key) and event_size({"title": "x" * 200, "diagnostics": out}) > MAX_EVENT:
            out[key] = out[key][:len(out[key]) // 2]
    return out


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
        self.capabilities = set()  # what this Nova understands beyond the first protocol (from the manifest)
        self.acked = 0  # the highest sequence number Nova has answered for (taken, or refused and set aside)
        self.dropped = 0  # live updates Nova did not take (never results: those are in the report at the end too)
        self.last_error = ""
        self.stopped = ""  # set when Nova will take no more from this run (cancelled, token ended)
        self.recorded = set()  # "item:attempt" of each result Nova holds (from test.finished events it took, and reports)
        self.alone = []  # results too large for an event: each goes in a report of its own
        self.send_lock = threading.Lock()  # one sender at a time, so events go in order
        self.wake = threading.Event()
        self.closing = threading.Event()
        self.sender = None
        self.uploads = []  # evidence waiting for its result: {"item_id", "path", "content_type", "attempt", "step_index", ...}
        self.upload_lock = threading.Lock()
        self.upload_send_lock = threading.Lock()
        self.upload_wake = threading.Event()
        self.uploader = None
        self.uploaded = 0
        self.upload_problems = []  # files Nova did not take, and why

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
        headers = {"Accept": "application/json", "User-Agent": f"nova-reporter/{VERSION}"}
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
        found = self.call("GET", "/manifest")
        self.learn(found)
        return found

    def learn(self, manifest):
        """What this Nova understands, from its manifest (a worker reads the manifest its controller saved)."""
        self.capabilities = {str(c) for c in (manifest or {}).get("capabilities") or []}

    def supports(self, capability):
        return capability in self.capabilities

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

    # ------------------------------------------------------------------ live events
    def event(self, kind, **fields):
        """Queue an event and wake the live sender; returns its sequence number. Never waits for Nova."""
        now = time.time()
        if fields.get("attempt") is not None:
            fields["attempt"] = attempt_number(fields["attempt"])
        with self.lock:
            self.seq += 1
            seq = self.seq_base + self.seq
            self.pending.append({"seq": seq, "kind": kind, "at": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)) + f".{int(now % 1 * 1000):03d}Z",
                                 **{k: v for k, v in fields.items() if v is not None}})
            if len(self.pending) > MAX_PENDING:
                self._shed()
        self.start_live()
        self.wake.set()
        return seq

    def test_finished(self, report):
        """A test's result, live: a test.finished event or, when the result is too large for one, a report of its own
        sent at once, so nothing of it is cut. Returns the event's sequence number (None for a report of its own)."""
        result = valid(report)
        fields = {"item_id": result.get("item_id"), "status": result.get("status"), "duration_ms": result.get("duration_ms"),
                  "attempt": result.get("attempt"), "result": {k: v for k, v in result.items() if v not in (None, "")}}
        if event_size(fields) <= MAX_EVENT:
            return self.event("test.finished", **fields)
        with self.lock:
            self.alone.append(result)
        self.start_live()
        self.wake.set()
        return None

    def _shed(self):
        """Nova has been out of reach for long: give up the oldest step events (then test starts), never results."""
        for kinds in (("step.started", "step.finished"), ("test.started", "log")):
            extra = len(self.pending) - MAX_PENDING
            if extra <= 0:
                return
            keep, gone = [], 0
            for event in self.pending:
                if gone < extra and event["kind"] in kinds:
                    gone += 1
                    continue
                keep.append(event)
            self.pending, self.dropped = keep, self.dropped + gone

    def start_live(self):
        """Start the live sender (once per process, on the first event)."""
        with self.lock:
            if self.sender is not None or self.closing.is_set():
                return
            self.sender = threading.Thread(target=self._send_loop, name="nova-live-events", daemon=True)
            self.sender.start()

    def _send_loop(self):
        pause = 0
        while not self.closing.is_set():
            self.wake.wait(30)
            if self.closing.is_set():
                return
            self.wake.clear()
            time.sleep(GATHER)
            if self.flush(retries=1):
                pause = 0
                continue
            if self.stopped:
                return
            pause = min(30, max(1, pause * 2))  # Nova is out of reach: try again later, keeping every event
            if self.closing.wait(pause):
                return
            self.wake.set()

    def flush(self, retries=2):
        """Send what is waiting, in order: events (up to 500 and 1 MB a call), then results too large for an event. On
        failure they wait for the next try (Nova counts each event and result once, so a resend is safe); one Nova finds
        invalid is set aside, so it cannot hold up the rest."""
        with self.send_lock:
            while True:
                if self.stopped:
                    return False
                with self.lock:
                    batch = self._batch()
                if not batch:
                    break
                try:
                    self._took(batch, self.call("POST", "/events", {"events": self.scrub(batch)}, retries=retries))
                except NovaError as error:
                    self.last_error = str(error)
                    if error.status in (401, 409):  # the run ended or was cancelled: Nova takes no more
                        self.stopped = str(error)
                        return False
                    if error.status not in (413, 422) or not self._one_by_one(batch, retries):
                        self.failures += 1
                        return False
                with self.lock:  # sent (or set aside): no longer waiting
                    done = {id(e) for e in batch}
                    self.pending = [e for e in self.pending if id(e) not in done]
                if self.uploads:
                    self.upload_wake.set()  # evidence whose result Nova now has can go
            while True:
                if self.stopped:
                    return False
                with self.lock:
                    result = self.alone[0] if self.alone else None
                if result is None:
                    return True
                try:
                    self.report([result], final=False, retries=retries)
                except NovaError as error:
                    self.last_error = str(error)
                    if error.status in (401, 409):
                        self.stopped = str(error)
                        return False
                    if error.status not in (413, 422):
                        self.failures += 1
                        return False
                    self.dropped += 1  # the report at the end tries it again
                with self.lock:
                    self.alone.remove(result)

    def _batch(self):
        """The next events to send: up to 500, under 1 MB."""
        out, size = [], 20
        for event in self.pending:
            length = len(json.dumps(event, default=str)) + 2
            if out and (len(out) >= 500 or size + length > MAX_CALL):
                break
            out.append(event)
            size += length
        return out

    def _took(self, events, answer):
        """Nova's answer to events: the results it now holds, and each event it did not take, with why."""
        refused = {p.get("seq"): p.get("error", "") for p in (answer or {}).get("errors") or [] if isinstance(p, dict)}
        with self.lock:
            for event in events:
                self.acked = max(self.acked, event["seq"])
                if event["seq"] in refused:
                    self.dropped += 1
                    self.last_error = f"Nova did not take a {event['kind']} update: {refused[event['seq']]}"
                elif event["kind"] == "test.finished" and event.get("item_id"):
                    self.recorded.add(f"{event['item_id']}:{event.get('attempt') or 1}")

    def _one_by_one(self, batch, retries):
        """Nova refused a batch as a whole: send its events one at a time and set aside those it refuses."""
        for event in batch:
            try:
                self._took([event], self.call("POST", "/events", {"events": self.scrub([event])}, retries=retries))
            except NovaError as error:
                if error.status in (413, 422):
                    with self.lock:
                        self.acked = max(self.acked, event["seq"])
                    self.dropped += 1
                    self.last_error = f"Nova refused a {event.get('kind')} event: {error}"
                    continue
                if error.status in (401, 409):
                    self.stopped = str(error)
                return False
        return True

    def close(self, timeout=10.0):
        """Stop the live threads and send everything still waiting (the end of a session)."""
        self.closing.set()
        self.wake.set()
        self.upload_wake.set()
        for thread in (self.sender, self.uploader):
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout)
        return self.flush(retries=3)

    # ------------------------------------------------------------------ evidence
    def queue_attachment(self, item_id, path, content_type="", attempt=1, step_index=None, after=0, remove=False, name=None):
        """Send a file to Nova as soon as it holds the result of the test's attempt; what is left goes after the final
        report (send_uploads(final=True)). `after` is no longer needed: Nova's answers say which results it holds."""
        with self.upload_lock:
            self.uploads.append({"item_id": item_id, "path": path, "content_type": content_type, "attempt": attempt_number(attempt), "step_index": step_index,
                                 "remove": remove, "name": name, "later": False})
        self.start_uploads()
        self.upload_wake.set()

    def start_uploads(self):
        with self.upload_lock:
            if self.uploader is not None or self.closing.is_set():
                return
            self.uploader = threading.Thread(target=self._upload_loop, name="nova-evidence", daemon=True)
            self.uploader.start()

    def _upload_loop(self):
        while not self.closing.is_set():
            self.upload_wake.wait(2)
            self.upload_wake.clear()
            if not self.closing.is_set():
                self.send_uploads(final=False)

    def send_uploads(self, final=False):
        """Send the evidence whose result Nova holds, one file at a time; `final`: all that is left (after the final
        report), each tried once more. Until then a file Nova cannot take yet, or cannot be reached for, waits."""
        with self.upload_send_lock:
            tried = set()
            while True:
                with self.upload_lock, self.lock:
                    ready = next((u for u in self.uploads if id(u) not in tried and
                                  (final or (not u["later"] and f"{u['item_id']}:{u['attempt']}" in self.recorded))), None)
                if ready is None:
                    return self.uploaded
                tried.add(id(ready))
                keep = self._upload(ready, final)
                if not keep:
                    with self.upload_lock:
                        if ready in self.uploads:
                            self.uploads.remove(ready)
                elif not final and not ready["later"]:
                    return self.uploaded  # Nova is out of reach: the next wake tries again

    def _upload(self, upload, final):
        """One file. True when it waits for a later try (`later`: for the end, after the final report)."""
        path, label = upload["path"], upload.get("name") or os.path.basename(upload["path"])
        if not os.path.isfile(path):
            self.upload_problems.append(f"{label}: the file is gone")
            return False
        kind = sendable_type(path, upload["content_type"])
        if not kind:
            self.upload_problems.append(f"{label}: Nova keeps images, videos, PDFs, text, JSON, XML, HTML and zip files (traces), not this file")
            return False
        if os.path.getsize(path) > MAX_ATTACHMENT:
            self.upload_problems.append(f"{label}: larger than 50 MB")
            return False
        try:
            self.attach(upload["item_id"], path=path, filename=upload.get("name"), content_type=kind, attempt=upload["attempt"], step_index=upload["step_index"],
                        retries=3 if final else 1)
        except NovaError as error:
            if not final and error.status == 409:
                upload["later"] = True  # Nova does not hold its result yet: after the final report
                return True
            if not final and (error.status in (0, 429) or error.status >= 502):
                return True
            self.upload_problems.append(f"{label}: {error}")
            return False
        except OSError as error:
            self.upload_problems.append(f"{label}: {error}")
            return False
        self.uploaded += 1
        if upload["remove"]:
            with contextlib.suppress(OSError):
                os.remove(path)
        return False

    # ------------------------------------------------------------------ results
    def report(self, tests, final=True, retries=3):
        """Results into the run, in reports of up to 1000 tests and 8 MB; `final` ends this shard's part of the run."""
        out = {"recorded": 0, "duplicates": 0, "unmatched": [], "errors": []}
        chunks, size = [[]], 0
        for test in (valid(t) for t in tests):
            length = len(json.dumps(test, default=str)) + 2
            if chunks[-1] and (len(chunks[-1]) >= 1000 or size + length > MAX_REPORT):
                chunks.append([])
                size = 0
            chunks[-1].append(test)
            size += length
        for index, chunk in enumerate(chunks):
            answer = self.call("POST", "/report", {"tests": self.scrub(chunk), "final": final and index == len(chunks) - 1}, retries=retries)
            for key in ("recorded", "duplicates"):
                out[key] += answer.get(key, 0)
            out["unmatched"] += answer.get("unmatched", [])
            out["errors"] += answer.get("errors", [])
            out["state"] = answer.get("state")
            with self.lock:
                self.recorded.update(f"{t['item_id']}:{t.get('attempt') or 1}" for t in chunk if t.get("item_id"))
        if self.uploads:
            self.upload_wake.set()
        return out

    def finish(self, tests, finished=None):
        """End this shard's part of the run, in the order Nova needs: the live updates; every result (those that did
        not get through live are recorded now); run.finished with how the session ended (`finished`), so Nova judges
        the run with every result in; the final report (it also hands back tests claimed and not run); then the
        evidence still waiting. When the results cannot be sent the shard is left open ("unsent"): Nova closes the run
        when the pipeline ends, and a saved report sent before then still counts."""
        out = {"recorded": 0, "duplicates": 0, "unmatched": [], "errors": [], "live": self.close()}
        try:
            if tests:
                out.update(self.report(tests, final=False))
        except NovaError as error:
            out.update(error=error, unsent=True)
            self.send_uploads(final=True)
            return out
        self.event("run.finished", **(finished or {}))
        if not self.flush(retries=3):
            out["live"] = False
        try:
            out["state"] = self.report([], final=True).get("state")
        except NovaError as error:
            out["error"] = error
        self.send_uploads(final=True)
        return out

    def attach(self, item_id, path=None, content=None, filename=None, content_type="application/octet-stream", attempt=1, step_index=None, retries=3):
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
        fields = {"item_id": item_id, "attempt": str(attempt_number(attempt)),
                  **({"step_index": str(step_index)} if isinstance(step_index, int) and not isinstance(step_index, bool) and 0 <= step_index <= MAX_STEP_INDEX else {})}
        for name, value in fields.items():
            parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode())
        safe = (filename or "attachment").replace('"', "")
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{safe}"\r\nContent-Type: {content_type}\r\n\r\n'.encode() + content + b"\r\n")
        parts.append(f"--{boundary}--\r\n".encode())
        return self.call("POST", "/attachments", raw=b"".join(parts), content_type=f"multipart/form-data; boundary={boundary}", retries=retries)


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

    def options(self, code=None, row=None, identity=None):
        """The executions a test could be: one is a match, none or several are not."""
        options = []
        if code:
            options = self.by_code.get(code.lower(), [])
        elif identity:
            options = self.by_script.get(identity, [])
        if row is not None:
            options = [t for t in options if t.get("row") == row]
        return options

    def resolve(self, code=None, row=None, identity=None):
        options = self.options(code=code, row=row, identity=identity)
        return options[0] if len(options) == 1 else None
