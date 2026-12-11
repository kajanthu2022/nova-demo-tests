"""pytest hooks for Nova (registered through the pytest11 entry point, or `-p nova_pytest.plugin`).

Live: each step reaches Nova a moment after it starts and after it ends, sent from a background thread (a test never
waits for Nova). A test's result goes once its teardown is over (a failing teardown fails it), and its evidence right
after: files it attached, screenshots of its browser (--nova-screenshots) and pytest-playwright's own screenshots,
videos and traces (--nova-artifacts).

Whatever keeps tests from reporting is reported too, so a run never just goes quiet: tests that match no case of the
run and why, files pytest could not load, a session that ended early and why, and the reporter's own trouble. The same
problems become GitHub Actions and Azure Pipelines error annotations, which Nova reads when a pipeline fails before
the reporter could reach it."""
import json
import os
import signal
import sys
import tempfile
import threading
import time

import pytest

import nova_pytest as nova
from .runtime import VERSION, Manifest, NovaError, Runtime, fitted, valid

WORKER_SEQ = 100_000  # each pytest-xdist worker numbers its own events from (n + 1) * 100,000
SCREENSHOTS = ("off", "on-failure", "every-step")
ARTIFACTS = ("failed", "all", "off")
EXIT_REASONS = {2: "The session was interrupted", 3: "pytest hit an internal error", 4: "pytest was started with options it does not accept",
                5: "No test of this run was found in the checkout"}
MAX_UNSELECTED, MAX_ERRORS, MAX_MISSING, MAX_ARTIFACTS = 80, 10, 300, 20


def pytest_addoption(parser):
    group = parser.getgroup("nova")
    group.addoption("--nova-off", action="store_true", help="Do not connect to Nova even when NOVA is set")
    group.addoption("--nova-all", action="store_true", help="Run every collected test, not only the run's manifest; tests without a case are reported for Script mapping")
    group.addoption("--nova-batch", type=int, default=5, help="A queued run: how many tests this shard claims at a time (1 to 50, default 5)")
    group.addoption("--nova-screenshots", choices=SCREENSHOTS, default=None,
                    help="Screenshots of the test's browser (a Playwright page or Selenium driver) sent to Nova with the step they show: off, on-failure "
                         "(when a step or the test fails) or every-step. Default: the nova_screenshots ini option, else off")
    group.addoption("--nova-artifacts", choices=ARTIFACTS, default=None,
                    help="pytest-playwright's screenshots, videos and traces of a test, sent with its result: failed, all or off. "
                         "Default: the nova_artifacts ini option, else failed")
    parser.addini("nova_screenshots", "Default of --nova-screenshots: off, on-failure or every-step", default="off")
    parser.addini("nova_artifacts", "Default of --nova-artifacts: failed, all or off", default="failed")


def choice(config, name, allowed):
    value = str(config.getoption(name, None) or config.getini(name) or allowed[0]).strip().lower()
    if value not in allowed:
        raise pytest.UsageError(f"Nova: {name} is one of {', '.join(allowed)}, not {value}")
    return value


def annotation(message, environ=None):
    """An error annotation for the CI log (GitHub Actions, Azure Pipelines), or None elsewhere. Nova reads a failed
    job's annotations, so a problem the reporter could not send still reaches the run."""
    env = environ if environ is not None else os.environ
    text = " ".join(str(message).split())[:1000]
    if env.get("GITHUB_ACTIONS") == "true":
        return "::error title=Nova::" + text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    if env.get("TF_BUILD"):
        return "##vso[task.logissue type=error]" + text
    return None


def error_line(text):
    """The line of an error report that says what went wrong (pytest marks it with E)."""
    lines = [line.rstrip() for line in str(text or "").splitlines() if line.strip()]
    marked = [line.strip()[1:].strip() for line in lines if line.lstrip().startswith("E ")]
    return (marked[-1] if marked else lines[-1].strip() if lines else "")[:1000]


def pytest_configure(config):
    config.addinivalue_line("markers", "nova_case(code): the Nova test case this test runs")
    if config.getoption("nova_off", False):
        return
    runtime = Runtime.from_env()
    if runtime is None:
        return
    worker = os.environ.get("PYTEST_XDIST_WORKER", "")
    capture = config.pluginmanager.getplugin("capturemanager")
    if capture is not None:
        runtime.uncaptured = capture.global_and_fixture_disabled  # mask lines must reach the CI log, not pytest's capture
    if worker:
        runtime.mask_stream = sys.__stderr__  # a pytest-xdist worker's standard output carries its link to pytest
    try:
        if os.environ.get("NOVA_RUN_TOKEN") and os.environ.get("NOVA_MANIFEST_FILE"):  # a worker of a run that has started
            runtime.token = os.environ["NOVA_RUN_TOKEN"]
            with open(os.environ["NOVA_MANIFEST_FILE"], encoding="utf-8") as handle:
                manifest = json.load(handle)
            runtime.learn(manifest)
            names = [n for n in os.environ.get("NOVA_SECRET_NAMES", "").split(",") if n]
            runtime.remember(os.environ[n] for n in names if n in os.environ)
        else:
            runtime.start()
            manifest = runtime.manifest()
            secrets = runtime.secrets()
            runtime.mask()  # before any test can print one
            os.environ.update(secrets)
            os.environ["NOVA_SECRET_NAMES"] = ",".join(sorted(secrets))
            handle = tempfile.NamedTemporaryFile("w", suffix=".json", prefix="nova-manifest-", delete=False, encoding="utf-8")
            json.dump(manifest, handle)
            handle.close()
            os.environ["NOVA_RUN_TOKEN"], os.environ["NOVA_MANIFEST_FILE"] = runtime.token, handle.name
    except NovaError as error:
        note = annotation(f"Nova: the tests could not start: {error}")
        if note and not worker:
            with runtime.uncaptured():
                sys.stdout.write(note + "\n")
                sys.stdout.flush()
        raise pytest.UsageError(f"Nova: {error}")
    if worker.startswith("gw") and worker[2:].isdigit():
        runtime.seq_base = (int(worker[2:]) + 1) * WORKER_SEQ
    queued = (manifest.get("dispatch") or {}).get("distribution") == "queue"
    if queued and (worker or (getattr(config.option, "numprocesses", None) or 0)):
        raise pytest.UsageError("Nova: this job hands tests out from a queue, so run one pytest process per shard (raise the job's shards instead of -n)")
    nova.STATE.update(runtime=runtime, manifest=Manifest(manifest), worker=bool(worker), results={}, attempts={}, attachments=[], started=time.time(), queued=queued,
                      outcomes={}, blocked={}, screenshots=choice(config, "nova_screenshots", SCREENSHOTS), terminated=False)
    reporter = NovaReporter(config, runtime)
    config.pluginmanager.register(reporter, "nova-reporter")
    if not worker:
        reporter.stopping = graceful_stop()


def graceful_stop():
    """Let a pipeline's stop signal (SIGTERM, sent when a job is cancelled or runs out of time) end the session the
    way Ctrl+C does, so the reporter still tells Nova what happened. Left alone when something else handles it."""
    if not hasattr(signal, "SIGTERM") or threading.current_thread() is not threading.main_thread():
        return None
    try:
        if signal.getsignal(signal.SIGTERM) not in (signal.SIG_DFL, None):
            return None

        def stop(signum, frame):
            nova.STATE["terminated"] = True
            raise KeyboardInterrupt("stopped by SIGTERM")

        signal.signal(signal.SIGTERM, stop)
        return stop
    except (ValueError, OSError):
        return None


def plural(count, word):
    return f"{count} {word}{'' if count == 1 else 's'}"


def listed(tests):
    """Up to five tests by name and case, each once (the parameter sets of a test share its name)."""
    names = list(dict.fromkeys(f"{t['identity'].split('::')[-1]}" + (f" ({t['case']})" if t.get("case") else "") for t in tests))
    return ", ".join(names[:5]) + ("..." if len(names) > 5 else "")


def identity(item):
    return item.nodeid.split("[", 1)[0]


def match(item):
    """The execution of the run a collected test is, and when none, why: (test or None, reason, code, row). The
    reasons: `unmapped` (no @nova.case and no script mapping to this run), `not_in_manifest` (its case is not among
    what this shard runs) and `ambiguous` (it fits several executions, such as data rows)."""
    manifest = nova.STATE["manifest"]
    marker = item.get_closest_marker("nova_case")
    code = str(marker.args[0]) if marker and marker.args else ""
    row = None
    callspec = getattr(item, "callspec", None)
    if callspec is not None:
        for value in callspec.params.values():
            if isinstance(value, nova.Row):
                if value.item_id:
                    found = manifest.by_item.get(value.item_id)
                    return found, "" if found else "not_in_manifest", code or value.code, value.number
                row = value.number
    options = manifest.options(code=code or None, identity=None if code else identity(item), row=row)
    if len(options) == 1:
        return options[0], "", code, row
    return None, ("ambiguous" if options else "not_in_manifest" if code else "unmapped"), code, row


def resolve(item):
    return match(item)[0]


def playwright_folder(config, nodeid):
    """Where pytest-playwright keeps a test's screenshots, videos and traces, by its own rule; None without it."""
    try:
        from types import SimpleNamespace
        from pytest_playwright.pytest_playwright import _build_artifact_test_folder
        return _build_artifact_test_folder(config, SimpleNamespace(node=SimpleNamespace(nodeid=nodeid)), "")
    except Exception:  # not installed, or a version that keeps them elsewhere
        return None


class NovaReporter:
    def __init__(self, config, runtime):
        self.config, self.runtime = config, runtime
        self.stop = threading.Event()
        self.poller = None
        self.stopping = None  # our SIGTERM handler, put back at the end
        self.open = {}  # node id -> result keys of attempts whose end is not sent yet
        self.evidence = {}  # node id -> {attachment id: attachment} of the attempt running
        self.sent = set()  # result keys sent as test.finished
        self.collection = None  # what this process collected: counts, tests that match nothing and why, files that did not load
        self.load_errors = []
        self.problems = []  # the reporter's own trouble, for the end of the session
        self.exit_reason = ""
        self.artifacts = choice(config, "nova_artifacts", ARTIFACTS)

    # ------------------------------------------------------------------ selecting what runs
    def collects(self):
        """Whether this process collects tests (pytest-xdist's controller does not: its workers do)."""
        return not self.config.pluginmanager.has_plugin("dsession")

    def pytest_collectreport(self, report):
        if report.failed and self.collects():
            where = report.nodeid or str(getattr(report, "fspath", "") or "")
            self.load_errors.append({"where": where[:500], "message": error_line(report.longreprtext)})

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, session, config, items):
        keep, dropped, unselected, matched = [], [], [], set()
        for item in items:
            test, reason, code, row = match(item)
            if test is not None:
                item.user_properties.append(("nova_item", test["item_id"]))
                matched.add(test["item_id"])
                keep.append(item)
                continue
            unselected.append({"identity": identity(item)[:300], "case": code[:60], **({"row": row} if row else {}), "reason": reason})
            (keep if config.getoption("nova_all", False) else dropped).append(item)
        if dropped:
            config.hook.pytest_deselected(items=dropped)
            items[:] = keep
        self.order(config, items)
        self.collected(len(keep) + len(dropped), matched, unselected)

    def collected(self, count, matched, unselected):
        """Tell Nova what this checkout holds for the run, at once: so a run whose tests match nothing says so while
        it runs, not only when it ends."""
        tests = nova.STATE["manifest"].tests
        missing = [t["item_id"] for t in tests if t["item_id"] not in matched]
        declared = {}
        for test in unselected:
            if test["case"]:
                declared[test["case"]] = declared.get(test["case"], 0) + 1
        ranked = sorted(unselected, key=lambda t: (not t["case"], t["reason"] != "ambiguous", t["identity"]))
        self.collection = {"reporter": f"pytest-nova {VERSION}", "collected": count, "matched": len(matched), "expected": len(tests),
                           "missing": missing[:MAX_MISSING], "missing_total": len(missing), "unselected": ranked[:MAX_UNSELECTED],
                           "unselected_total": len(unselected), "declared": dict(sorted(declared.items())[:200]), "errors": self.load_errors[:MAX_ERRORS],
                           "errors_total": len(self.load_errors)}
        worker = os.environ.get("PYTEST_XDIST_WORKER", "")
        if worker and worker != "gw0":
            return  # every worker collects the same tests: one of them tells
        if worker and os.environ.get("NOVA_MANIFEST_FILE"):
            try:  # for the controller's summary at the end of the session
                with open(os.environ["NOVA_MANIFEST_FILE"] + ".collection.json", "w", encoding="utf-8") as handle:
                    json.dump(self.collection, handle)
            except OSError:
                pass
        if self.runtime.supports("diagnostics"):
            text = f"{count} collected · {len(matched)} of {len(tests)} in this run found" + (f" · {len(self.load_errors)} could not load" if self.load_errors else "")
            self.runtime.event("run.collected", title=text, status="failed" if missing or self.load_errors else "passed", diagnostics=fitted(self.collection))

    def collection_info(self):
        if self.collection is not None:
            return self.collection
        try:  # pytest-xdist: worker gw0 saved what it collected
            with open(os.environ.get("NOVA_MANIFEST_FILE", "") + ".collection.json", encoding="utf-8") as handle:
                return json.load(handle)
        except (OSError, ValueError):
            return None

    @staticmethod
    def order(config, items):
        """Each prerequisite before the tests that need it, as the manifest lists them; with pytest-xdist
        (--dist loadgroup) each chain of dependent tests stays on one worker."""
        manifest = nova.STATE["manifest"]
        if not any(t.get("depends_on") for t in manifest.tests):
            return
        position = {t["item_id"]: n for n, t in enumerate(manifest.tests)}
        of = lambda item: dict(item.user_properties).get("nova_item")  # noqa: E731
        slots = [n for n, item in enumerate(items) if of(item) in position]
        for slot, item in zip(slots, sorted((items[n] for n in slots), key=lambda i: position[of(i)])):
            items[slot] = item
        parent = {}

        def root(x):
            while parent.get(x, x) != x:
                x = parent[x]
            return x

        for test in manifest.tests:
            for before in test.get("depends_on") or []:
                a, b = root(test["item_id"]), root(before)
                if a != b:
                    parent[max(a, b)] = min(a, b)
        if config.pluginmanager.hasplugin("xdist"):
            for item in items:
                if of(item) in parent or of(item) in parent.values():
                    item.add_marker(pytest.mark.xdist_group(name="nova-chain-" + root(of(item))[:8]))

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_setup(self, item):
        """A test whose prerequisite failed in this run does not start: Nova records it as blocked by it."""
        item_id = dict(item.user_properties).get("nova_item")
        manifest = nova.STATE.get("manifest")
        test = manifest.by_item.get(item_id) if manifest is not None and item_id else None
        if not test or not test.get("depends_on") or manifest.on_failure != "block":
            return
        failed = [i for i in test["depends_on"] if nova.STATE["outcomes"].get(i) in ("failed", "blocked")]
        if failed:
            nova.STATE["blocked"][item_id] = failed
            codes = sorted({manifest.by_item.get(i, {}).get("code", "") for i in failed} - {""})
            pytest.skip(f"Blocked: prerequisite {', '.join(codes)} failed")

    # ------------------------------------------------------------------ a queued run: claim tests as the shard goes
    @pytest.hookimpl(tryfirst=True)
    def pytest_runtestloop(self, session):
        """Instead of running a split fixed ahead of time, the shard claims a few tests at a time from Nova, longest
        first, until the queue is empty: a fast shard takes more, and no shard waits for a slow one."""
        if not nova.STATE.get("queued") or session.config.option.collectonly:
            return None
        if session.testsfailed and not session.config.option.continue_on_collection_errors:
            raise session.Interrupted(f"{session.testsfailed} error{'s' if session.testsfailed != 1 else ''} during collection")
        by_item, others = {}, []
        for item in session.items:
            item_id = dict(item.user_properties).get("nova_item")
            (by_item.setdefault(item_id, []) if item_id else others).append(item)
        batch = max(1, min(50, int(self.config.getoption("nova_batch", 5) or 5)))
        ready, done = [], False

        def fill():
            nonlocal done
            while not done and len(ready) < 2:
                try:
                    answer = self.runtime.next(batch)
                except NovaError as error:
                    self.problem(f"could not claim more tests ({error}); this shard stops here")
                    done = True
                    return
                for test in answer.get("tests") or []:
                    ready.extend(by_item.pop(test["item_id"], []))  # a claimed test this checkout does not have is not reported
                done = bool(answer.get("done")) or not answer.get("tests")

        if self.runtime.shard == 0:
            others_last = others  # tests without a case (--nova-all) run once, on the first shard
        else:
            others_last = []
        fill()
        while ready or others_last:
            if not ready:
                ready.extend(others_last)
                others_last = []
            item = ready.pop(0)
            fill()
            nextitem = ready[0] if ready else (others_last[0] if others_last else None)
            item.config.hook.pytest_runtest_protocol(item=item, nextitem=nextitem)
            if session.shouldfail:
                raise session.Failed(session.shouldfail)
            if session.shouldstop:
                raise session.Interrupted(session.shouldstop)
        return True

    def pytest_sessionstart(self, session):
        if nova.STATE.get("worker"):
            return
        self.runtime.event("run.started", title=f"pytest-nova {VERSION} · Python {sys.version.split()[0]} · pytest {pytest.__version__}")
        self.poller = threading.Thread(target=self.watch, args=(session,), name="nova-control", daemon=True)
        self.poller.start()

    def watch(self, session):
        """Ask Nova now and then whether the run was cancelled (events go out on their own, as they happen)."""
        while not self.stop.wait(15):
            try:
                if self.runtime.control().get("cancel"):
                    session.shouldstop = "The run was cancelled in Nova"
                    return
            except NovaError:
                pass

    # ------------------------------------------------------------------ running a test (in the process that runs it)
    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_protocol(self, item, nextitem):
        item_id = dict(item.user_properties).get("nova_item")
        attempt = nova.STATE["attempts"].get(item.nodeid, 0) + 1
        nova._local.test = {"item_id": item_id, "steps": [], "attachments": [], "attempt": attempt, "nodeid": item.nodeid, "accounts": [], "item": item,
                            "step_stack": [], "step_count": 0, "failure_shot": False}
        if item_id:
            self.runtime.event("test.started", item_id=item_id, title=item.name[:500], attempt=attempt)
        yield
        for borrowed in (nova._local.test or {}).get("accounts", []):
            borrowed.release()  # accounts a test borrowed go back to their pool when it ends
        nova._local.test = None

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_makereport(self, item, call):
        outcome = yield
        report = outcome.get_result()
        current = getattr(nova._local, "test", None)
        if current is None:
            return
        if report.failed and report.when in ("setup", "call") and not current.get("failure_shot") and nova.STATE.get("screenshots", "off") != "off":
            current["failure_shot"] = bool(nova.screenshot("failure", step=None))  # before teardown closes the browser
        if report.when == "teardown" or report.failed or report.when == "call" or report.skipped:
            report.user_properties = list(report.user_properties) + [("nova_steps", list(current.get("steps", []))),
                                                                     ("nova_attachments", [dict(a) for a in current.get("attachments", [])])]
            blocked = nova.STATE.get("blocked", {}).get(dict(item.user_properties).get("nova_item"))
            if blocked and report.skipped:
                report.user_properties.append(("nova_blocked_by", list(blocked)))
        if report.when == "teardown":  # this attempt is over: a rerun of the test starts afresh
            current.update(steps=[], attachments=[], step_stack=[], step_count=0, failure_shot=False, attempt=current.get("attempt", 1) + 1)

    # ------------------------------------------------------------------ results (in the main process, also for xdist)
    def pytest_runtest_logreport(self, report):
        props = dict(report.user_properties)
        self.outcome(report, props)
        if nova.STATE.get("worker"):
            return
        key = report.nodeid
        bag = self.evidence.setdefault(key, {})
        for attachment in props.get("nova_attachments", []):
            bag.setdefault(attachment.get("id") or attachment.get("path"), attachment)
        item_id = props.get("nova_item")
        results = nova.STATE["results"]
        if report.when == "teardown":
            for result_key in self.open.get(key, []):
                entry = results.get(result_key)
                if report.failed and entry and entry["status"] == "passed":
                    entry["status"], entry["error"] = "failed", "Teardown failed: " + self.message(report)
                    entry["stack"] = report.longreprtext[:30000]
            return
        if report.when == "setup":
            if report.passed:
                return
            status = "skipped" if report.skipped else "failed"
        else:
            status = "failed" if report.failed else "skipped" if report.skipped else "passed"
            if getattr(report, "outcome", "") == "rerun":
                status = "failed"
        attempts = nova.STATE["attempts"]
        attempt = attempts.get(key, 0) + 1
        rerun = getattr(report, "outcome", "") == "rerun"  # pytest-rerunfailures: this attempt failed and runs again
        if rerun:
            attempts[key] = attempt
        else:
            attempts.pop(key, None)
        entry = {"item_id": item_id, "identity": report.nodeid.split("[", 1)[0], "title": report.nodeid.split("::")[-1][:300], "file": report.fspath,
                 "status": status, "duration_ms": int(report.duration * 1000), "error": self.message(report) if status == "failed" else "",
                 "stack": report.longreprtext[:30000] if status == "failed" else "", "attempt": attempt, "steps": props.get("nova_steps", [])[:200]}
        if status == "skipped" and report.longrepr:
            entry["error"] = str(report.longrepr[-1] if isinstance(report.longrepr, tuple) else report.longrepr)[:2000]
        if status == "skipped" and props.get("nova_blocked_by"):
            entry["status"], entry["blocked_by"] = "blocked", list(props["nova_blocked_by"])
        result_key = key + (f"#attempt{attempt}" if rerun else "")
        results[result_key] = entry
        self.open.setdefault(key, []).append(result_key)
        if rerun:  # pytest-rerunfailures logs no teardown for an attempt it runs again: this one is over
            self.finish(key)

    def pytest_runtest_logfinish(self, nodeid, location):
        if not nova.STATE.get("worker"):
            self.finish(nodeid)

    def finish(self, nodeid):
        """A test's attempt is over (teardown included): its result goes to Nova now, its evidence right after."""
        results = nova.STATE["results"]
        for result_key in self.open.pop(nodeid, []):
            entry = results.get(result_key)
            if entry is None or result_key in self.sent:
                continue
            self.sent.add(result_key)
            files = list(self.evidence.pop(nodeid, {}).values())
            item_id = entry.get("item_id")
            if not item_id:
                continue
            self.runtime.test_finished(entry)
            seen = {f.get("path") for f in files}
            for found in self.playwright_artifacts(nodeid, entry):
                if found not in seen:
                    files.append({"path": found, "content_type": "", "step_index": None, "made": False, "name": os.path.basename(found)})
            for attachment in files:
                if attachment.get("path"):
                    self.runtime.queue_attachment(item_id, attachment["path"], attachment.get("content_type", ""), attempt=entry["attempt"],
                                                  step_index=attachment.get("step_index"), remove=bool(attachment.get("made")), name=attachment.get("name"))

    def playwright_artifacts(self, nodeid, entry):
        """pytest-playwright's files for a test (its screenshots, videos and traces), when the run sends them."""
        if self.artifacts == "off" or (self.artifacts == "failed" and entry["status"] not in ("failed", "blocked")):
            return []
        folder = playwright_folder(self.config, nodeid)
        if not folder or not os.path.isdir(folder):
            return []
        found = []
        for root, _, names in os.walk(folder):
            found.extend(os.path.join(root, name) for name in sorted(names))
        return found[:MAX_ARTIFACTS]

    @staticmethod
    def outcome(report, props):
        """What each execution came to, in the process that runs the tests after it (its last attempt counts)."""
        item_id = props.get("nova_item")
        if not item_id or getattr(report, "outcome", "") == "rerun":
            return
        outcomes = nova.STATE.setdefault("outcomes", {})
        if report.when == "teardown":  # a test that passed but whose teardown failed has failed
            if report.failed and outcomes.get(item_id) == "passed":
                outcomes[item_id] = "failed"
            return
        if report.failed:
            outcomes[item_id] = "failed"
        elif report.skipped:
            outcomes[item_id] = "blocked" if props.get("nova_blocked_by") else "skipped"
        elif report.when == "call":
            outcomes[item_id] = "passed"

    @staticmethod
    def message(report):
        crash = getattr(report.longrepr, "reprcrash", None)
        if crash is not None:
            return str(crash.message)[:20000]
        return report.longreprtext.strip().splitlines()[-1][:20000] if report.longreprtext.strip() else "Failed"

    # ------------------------------------------------------------------ the session's end, and what went wrong
    def problem(self, text):
        """The reporter's own trouble: told to Nova at once (it may be the last thing this process does)."""
        self.problems.append(text)
        if self.runtime.supports("diagnostics"):
            self.runtime.event("run.error", title=text[:500], status="failed", diagnostics={"reporter": f"pytest-nova {VERSION}", "problem": text[:2000]})
            self.runtime.flush(retries=1)

    def pytest_internalerror(self, excrepr, excinfo):
        self.problem(f"pytest hit an internal error: {error_line(excrepr)}")

    def pytest_keyboard_interrupt(self, excinfo):
        message = str(getattr(excinfo, "value", "") or "").strip()
        if nova.STATE.get("terminated"):
            self.exit_reason = "The pipeline stopped the tests (SIGTERM): it was cancelled or ran out of time"
        elif "during collection" in message:
            self.exit_reason = f"pytest stopped before running the tests: {message}"
        else:
            self.exit_reason = "The session was interrupted" + (f": {message}" if message else "")

    def ending(self, session, exitstatus, info):
        """How the session ended: its exit status and, when it stopped early or ran nothing, why."""
        status = int(exitstatus)
        reason = self.exit_reason or str(session.shouldfail or session.shouldstop or "")
        if not reason and status == 5 and info and info.get("expected"):
            reason = f"None of the {info['expected']} tests of this run was found in the checkout"
        if not reason:
            reason = EXIT_REASONS.get(status, "")
        return {"reporter": f"pytest-nova {VERSION}", "exit_status": status, "exit_reason": reason[:500]}  # problems went as run.error

    @pytest.hookimpl(trylast=True)
    def pytest_sessionfinish(self, session, exitstatus):
        self.stop.set()
        self.runtime.return_all()  # accounts kept for the session (Nova also takes them back when the run ends)
        if nova.STATE.get("worker"):
            self.runtime.close()
            return
        for nodeid in list(self.open):  # tests whose end pytest never logged (a session that was stopped)
            self.finish(nodeid)
        tests = list(nova.STATE["results"].values())
        info = self.collection_info()
        ended = self.ending(session, exitstatus, info)
        detailed = self.runtime.supports("diagnostics")
        out = self.runtime.finish(tests, finished={"title": ended["exit_reason"] or "Finished", "diagnostics": ended} if detailed else {})
        self.ended(out, tests)
        self.explain(info, ended)

    def ended(self, out, tests):
        """The CI log's lines on how the end went: what reached Nova, or where the results were saved."""
        runtime = self.runtime
        if out.get("unsent"):
            try:
                path = self.spool(tests, str(out["error"]))
            except OSError as error:
                self.say(f"Nova: could not send the results ({out['error']}), nor save them ({error})", problem=True)
                return
            self.say(f"Nova: could not send the results ({out['error']}); they were saved to {path}. Send them with nova-cli report {path} before the pipeline ends",
                     problem=True)
            return
        if out.get("error"):
            self.say(f"Nova: could not finish this shard ({out['error']}); Nova finishes the run when the pipeline ends")
        sent = sum(1 for t in tests if t.get("item_id"))
        self.line(f"Nova: {plural(sent, 'test result')} sent" + (f", {plural(runtime.uploaded, 'file')} of evidence" if runtime.uploaded else "") +
                  ("" if out.get("live", True) else " (live updates were delayed)") +
                  (f"; {len(out['unmatched'])} test(s) have no case yet (see Script mapping)" if out.get("unmatched") else ""))
        if runtime.dropped:
            self.line(f"Nova: {plural(runtime.dropped, 'live update')} could not be sent ({runtime.last_error}); the results went with the report")
        for text in runtime.upload_problems[:5]:
            self.line(f"Nova: evidence not sent: {text}")
        if len(runtime.upload_problems) > 5:
            self.line(f"Nova: {len(runtime.upload_problems) - 5} more files of evidence not sent")

    def explain(self, info, ended):
        """Say in the CI log, and as annotations Nova reads, why tests of the run did not run here."""
        if info:
            missing = info.get("missing_total", 0)
            if missing:
                manifest = nova.STATE["manifest"]
                codes = sorted({t.get("code", "") for t in manifest.tests if t["item_id"] in set(info.get("missing") or [])} - {""})
                unselected = info.get("unselected") or []
                elsewhere = [t for t in unselected if t.get("case") and t.get("reason") != "ambiguous"]
                rowless = [dict(t, case=t.get("case") or next((x["code"] for x in manifest.by_script.get(t.get("identity"), []) if x.get("code")), ""))
                           for t in unselected if t.get("reason") == "ambiguous"]  # a test mapped in Script mapping names no case: its mapping does
                row_code = next((t["case"] for t in rowless if t["case"]), "CODE")
                text = (f"Nova: {missing} of the {info.get('expected', missing)} tests of this run {'is' if missing == 1 else 'are'} not in this checkout"
                        + (f" ({', '.join(codes[:10])}{'...' if len(codes) > 10 else ''})" if codes else "")
                        + (f". Tests here declare cases this run does not have: {listed(elsewhere)}" if elsewhere else "")
                        + (f". Tests here run a case with several data rows without saying which row: {listed(rowless)}; parametrize it with nova.rows(\"{row_code}\")"
                           if rowless else "")
                        + ("" if elsewhere or rowless else ". Link each test to its case with @nova.case(\"CODE\"), or map it in Nova's Script mapping"))
                self.say(text, problem=info.get("matched", 0) == 0 or bool(elsewhere or rowless))
            for error in (info.get("errors") or [])[:3]:
                self.say(f"Nova: pytest could not load {error['where']}: {error['message']}", problem=True)
        if ended.get("exit_status") == 2 and ended.get("exit_reason"):
            self.say(f"Nova: {ended['exit_reason']}", problem=False)

    def say(self, text, problem=False):
        self.line(text)
        note = annotation(text) if problem else None
        if note:
            self.line(note)

    def spool(self, tests, reason):
        """Save results Nova could not take, for nova-cli report (NOVA_SPOOL, else nova-report.json); returns the file."""
        path = os.environ.get("NOVA_SPOOL", "nova-report.json")
        with open(path, "w", encoding="utf-8") as handle:
            json.dump({"dispatch": self.runtime.dispatch, "reason": reason, "tests": self.runtime.scrub([valid(t) for t in tests])}, handle)
        return path

    def line(self, text):
        reporter = self.config.pluginmanager.get_plugin("terminalreporter")
        if reporter is not None:
            reporter.write_line(text)

    def pytest_unconfigure(self, config):
        if self.stopping is not None and hasattr(signal, "SIGTERM"):
            try:
                if signal.getsignal(signal.SIGTERM) is self.stopping:
                    signal.signal(signal.SIGTERM, signal.SIG_DFL)
            except (ValueError, OSError):
                pass
