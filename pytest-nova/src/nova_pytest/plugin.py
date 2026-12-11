"""pytest hooks for Nova (registered through the pytest11 entry point, or `-p nova_pytest.plugin`)."""
import json
import os
import sys
import tempfile
import threading
import time

import pytest

import nova_pytest as nova
from .runtime import Manifest, NovaError, Runtime

WORKER_SEQ = 100_000  # each pytest-xdist worker numbers its own events from (n + 1) * 100,000


def pytest_addoption(parser):
    group = parser.getgroup("nova")
    group.addoption("--nova-off", action="store_true", help="Do not connect to Nova even when NOVA is set")
    group.addoption("--nova-all", action="store_true", help="Run every collected test, not only the run's manifest; tests without a case are reported for Script mapping")
    group.addoption("--nova-batch", type=int, default=5, help="A queued run: how many tests this shard claims at a time (1 to 50, default 5)")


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
        raise pytest.UsageError(f"Nova: {error}")
    if worker.startswith("gw") and worker[2:].isdigit():
        runtime.seq_base = (int(worker[2:]) + 1) * WORKER_SEQ
    queued = (manifest.get("dispatch") or {}).get("distribution") == "queue"
    if queued and (worker or (getattr(config.option, "numprocesses", None) or 0)):
        raise pytest.UsageError("Nova: this job hands tests out from a queue, so run one pytest process per shard (raise the job's shards instead of -n)")
    nova.STATE.update(runtime=runtime, manifest=Manifest(manifest), worker=bool(worker), results={}, attempts={}, attachments=[], started=time.time(), queued=queued,
                      outcomes={}, blocked={})
    config.pluginmanager.register(NovaReporter(config, runtime), "nova-reporter")


def identity(item):
    return item.nodeid.split("[", 1)[0]


def resolve(item):
    manifest = nova.STATE["manifest"]
    marker = item.get_closest_marker("nova_case")
    row = None
    callspec = getattr(item, "callspec", None)
    if callspec is not None:
        for value in callspec.params.values():
            if isinstance(value, nova.Row):
                if value.item_id:
                    return next((t for t in manifest.tests if t["item_id"] == value.item_id), None)
                row = value.number
    if marker and marker.args:
        return manifest.resolve(code=str(marker.args[0]), row=row)
    return manifest.resolve(identity=identity(item), row=row)


class NovaReporter:
    def __init__(self, config, runtime):
        self.config, self.runtime = config, runtime
        self.stop = threading.Event()
        self.poller = None

    # ------------------------------------------------------------------ selecting what runs
    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, session, config, items):
        keep, dropped = [], []
        for item in items:
            test = resolve(item)
            if test is not None:
                item.user_properties.append(("nova_item", test["item_id"]))
                keep.append(item)
            elif config.getoption("nova_all", False):
                keep.append(item)
            else:
                dropped.append(item)
        if dropped:
            config.hook.pytest_deselected(items=dropped)
            items[:] = keep
        self.order(config, items)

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
                    self.line(f"Nova: could not claim more tests ({error}); this shard stops here")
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
        self.runtime.event("run.started")
        self.runtime.flush()
        self.poller = threading.Thread(target=self.watch, args=(session,), daemon=True)
        self.poller.start()

    def watch(self, session):
        while not self.stop.wait(15):
            try:
                if self.runtime.control().get("cancel"):
                    session.shouldstop = "The run was cancelled in Nova"
                    return
            except NovaError:
                pass
            self.runtime.flush()

    # ------------------------------------------------------------------ running a test (in the process that runs it)
    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_protocol(self, item, nextitem):
        item_id = dict(item.user_properties).get("nova_item")
        nova._local.test = {"item_id": item_id, "steps": [], "attachments": [], "attempt": nova.STATE["attempts"].get(item.nodeid, 0) + 1,
                            "nodeid": item.nodeid, "accounts": []}
        if item_id:
            self.runtime.event("test.started", item_id=item_id, title=item.name)
            self.runtime.flush()
        yield
        for borrowed in (nova._local.test or {}).get("accounts", []):
            borrowed.release()  # accounts a test borrowed go back to their pool when it ends
        nova._local.test = None
        if nova.STATE.get("worker"):
            self.runtime.flush()

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_makereport(self, item, call):
        outcome = yield
        report = outcome.get_result()
        current = getattr(nova._local, "test", None) or {}
        if report.when == "teardown" or report.failed or (report.when == "call") or report.skipped:
            report.user_properties = list(report.user_properties) + [("nova_steps", list(current.get("steps", []))),
                                                                     ("nova_attachments", [a for a in current.get("attachments", []) if a.get("path")])]
            blocked = nova.STATE.get("blocked", {}).get(dict(item.user_properties).get("nova_item"))
            if blocked and report.skipped:
                report.user_properties.append(("nova_blocked_by", list(blocked)))

    # ------------------------------------------------------------------ results (in the main process, also for xdist)
    def pytest_runtest_logreport(self, report):
        props = dict(report.user_properties)
        self.outcome(report, props)
        if nova.STATE.get("worker"):
            return
        item_id = props.get("nova_item")
        results = nova.STATE["results"]
        key = report.nodeid
        entry = results.get(key)
        if report.when == "setup":
            if report.passed:
                return
            status = "skipped" if report.skipped else "failed"
        elif report.when == "call":
            status = "failed" if report.failed else "skipped" if report.skipped else "passed"
            if getattr(report, "outcome", "") == "rerun":
                status = "failed"
        else:
            if report.failed and entry and entry["status"] == "passed":
                entry["status"], entry["error"] = "failed", "Teardown failed: " + self.message(report)
                entry["stack"] = report.longreprtext[:30000]
            return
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
        results[key + (f"#attempt{attempt}" if rerun else "")] = entry
        for attachment in props.get("nova_attachments", []):
            nova.STATE["attachments"].append({**attachment, "item_id": item_id, "attempt": attempt})
        if item_id:
            self.runtime.event("test.finished", item_id=item_id, status=status, duration_ms=entry["duration_ms"], attempt=attempt,
                               result={k: v for k, v in entry.items() if v not in (None, "")})

    @staticmethod
    def outcome(report, props):
        """What each execution came to, in the process that runs the tests after it (its last attempt counts)."""
        item_id = props.get("nova_item")
        if not item_id or report.when not in ("setup", "call") or getattr(report, "outcome", "") == "rerun":
            return
        outcomes = nova.STATE.setdefault("outcomes", {})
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

    @pytest.hookimpl(trylast=True)
    def pytest_sessionfinish(self, session, exitstatus):
        self.stop.set()
        self.runtime.return_all()  # accounts kept for the session (Nova also takes them back when the run ends)
        if nova.STATE.get("worker"):
            self.runtime.flush()
            return
        runtime = self.runtime
        tests = [r for r in nova.STATE["results"].values()]
        runtime.event("run.finished")
        sent = runtime.flush()
        out = None
        try:
            out = runtime.report(tests, final=True)
        except NovaError as error:
            self.spool(tests, str(error))
            self.line(f"Nova: could not send the report ({error}); it was saved for nova-cli report")
            return
        for attachment in nova.STATE["attachments"]:
            if not attachment.get("item_id") or not attachment.get("path") or not os.path.isfile(attachment["path"]):
                continue
            try:
                runtime.attach(attachment["item_id"], path=attachment["path"], content_type=attachment["content_type"], attempt=attachment["attempt"])
            except NovaError as error:
                self.line(f"Nova: attachment {os.path.basename(attachment['path'])} was not sent: {error}")
        mapped = sum(1 for t in tests if t.get("item_id"))
        self.line(f"Nova: {mapped} test result{'s' if mapped != 1 else ''} sent" + ("" if sent else " (live updates were delayed)") +
                  (f"; {len(out['unmatched'])} test(s) have no case yet (see Script mapping)" if out and out.get("unmatched") else ""))

    def spool(self, tests, reason):
        path = os.environ.get("NOVA_SPOOL", "nova-report.json")
        with open(path, "w", encoding="utf-8") as handle:
            json.dump({"dispatch": self.runtime.dispatch, "reason": reason, "tests": self.runtime.scrub(tests)}, handle)

    def line(self, text):
        reporter = self.config.pluginmanager.get_plugin("terminalreporter")
        if reporter is not None:
            reporter.write_line(text)
