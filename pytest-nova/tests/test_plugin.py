"""The pytest plugin against a fake Nova runtime: manifest filtering, rows, steps, secrets, retries, attachments,
cancel, and doing nothing without NOVA."""
import json
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "testing"))
sys.path.insert(0, str(ROOT / "pytest-nova" / "src"))
from fake_nova_runtime import FakeNova, manifest_test  # noqa: E402

pytest_plugins = ["pytester"]


@pytest.fixture(autouse=True)
def only_the_plugin_under_test(monkeypatch):
    """Each run loads this source's plugin with -p and nothing else: an installed pytest-nova (or a local build's
    egg-info) would register it a second time under its entry point."""
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")

SUITE = '''
import os
import pytest
import nova_pytest as nova

@nova.case("TC-1")
def test_checkout():
    with nova.step("Open the cart"):
        pass
    with nova.step("Pay", index=0):
        assert os.environ["SHOP_PASSWORD"] == "s3cret"

@nova.case("TC-2")
def test_refund():
    with nova.step("Refund the order"):
        assert 1 == 2, "refund total is wrong"

@nova.case("TC-3")
@pytest.mark.parametrize("nova_row", nova.rows("TC-3", default=[{"user": "local"}]))
def test_sign_in(nova_row):
    assert nova_row.values["user"] in ("ana", "ben")
    nova.attach(os.path.join(os.path.dirname(__file__), "evidence.txt"))

def test_search_by_identity():
    pass

def test_not_in_this_run():
    raise AssertionError("must not run")
'''


def manifest():
    return [manifest_test("i1", "TC-1", "Checkout", steps=["Pay"]), manifest_test("i2", "TC-2", "Refund"),
            manifest_test("i3", "TC-3", "Sign in", row=1, data={"user": "ana"}), manifest_test("i4", "TC-3", "Sign in", row=2, data={"user": "ben"}),
            manifest_test("i5", "TC-9", "Search", scripts=["test_suite.py::test_search_by_identity"])]


@pytest.fixture
def run(pytester, monkeypatch):
    def go(fake, *args, source=SUITE, env=None):
        pytester.makepyfile(test_suite=source)
        (pytester.path / "evidence.txt").write_text("evidence")
        for key in ("NOVA_RUN_TOKEN", "NOVA_MANIFEST_FILE", "SHOP_PASSWORD"):
            monkeypatch.delenv(key, raising=False)
        monkeypatch.setenv("NOVA", fake.nova_value())
        monkeypatch.setenv("PYTHONPATH", str(ROOT / "pytest-nova" / "src"))
        for key, value in (env or {}).items():
            monkeypatch.setenv(key, value)
        return pytester.runpytest_subprocess("-p", "nova_pytest.plugin", *args)
    return go


def test_runs_only_the_manifest_and_reports_live(run):
    with FakeNova(manifest(), secrets_env={"SHOP_PASSWORD": "s3cret"}) as fake:
        result = run(fake)
        result.assert_outcomes(passed=4, failed=1, deselected=1)
        assert fake.results() == {"TC-1": "passed", "TC-2": "failed", "TC-3#1": "passed", "TC-3#2": "passed", "TC-9": "passed"}
        kinds = fake.kinds()
        assert kinds[0] == "run.started" and kinds[-1] == "run.finished" and kinds.count("test.started") == 5 and kinds.count("step.finished") == 3
        pay = next(r for r in fake.recorded.values() if r.get("identity", "").endswith("test_checkout"))
        assert [s["title"] for s in pay["steps"]] == ["Open the cart", "Pay"] and pay["steps"][1]["index"] == 0
        refund = fake.recorded["i2:1"]
        assert "refund total is wrong" in refund["error"] and refund["steps"][0]["status"] == "failed"
        assert {a["item_id"] for a in fake.attachments} == {"i3", "i4"}
        ends_in_order(fake)
        assert len(fake.reports[-2]["tests"]) == 5  # every result once more, before run.finished
        result.stdout.fnmatch_lines(["*Nova: 5 test results sent, 2 files of evidence"])


def ends_in_order(fake):
    """Every result, then run.finished, then the final report: Nova judged the run with every result in (a result that
    came later fails the test when the fake's block ends)."""
    assert fake.reports[-1]["final"] is True and fake.reports[-1]["tests"] == []
    assert all(r.get("final") is False for r in fake.reports[:-1])
    assert fake.kinds().count("run.finished") == 1


def test_shards_take_their_own_tests(run, monkeypatch):
    with FakeNova(manifest(), secrets_env={"SHOP_PASSWORD": "s3cret"}, shards=2) as fake:
        monkeypatch.setenv("NOVA_SHARD", "1")
        result = run(fake)
        assert set(fake.results()) == {"TC-2", "TC-3#2"}
        result.assert_outcomes(passed=1, failed=1, deselected=3)  # nova.rows() gives only this shard's row


def test_all_mode_reports_tests_without_a_case(run):
    with FakeNova(manifest(), secrets_env={"SHOP_PASSWORD": "s3cret"}) as fake:
        result = run(fake, "--nova-all")
        result.assert_outcomes(passed=4, failed=2)
        assert any(t["identity"].endswith("test_not_in_this_run") and not t.get("item_id") for r in fake.reports for t in r["tests"])
        ends_in_order(fake)


def test_a_used_handoff_stops_the_session_with_a_clear_message(run):
    with FakeNova(manifest()) as fake:
        fake.used_shards.add(0)
        result = run(fake)
        result.stderr.fnmatch_lines(["*Nova: Nova answered HTTP 403: The handoff code is wrong or was already used*"])


def test_cancel_in_nova_stops_the_session(run, monkeypatch):
    slow = '''
import time
import nova_pytest as nova

@nova.case("TC-1")
def test_one():
    time.sleep(16)

@nova.case("TC-2")
def test_two():
    pass
'''
    with FakeNova(manifest(), cancel=True) as fake:
        result = run(fake, "-p", "no:randomly", source=slow)
        assert "cancelled in Nova" in result.stdout.str()
        assert "TC-2" not in fake.results()


def test_without_nova_the_plugin_stays_out_of_the_way(pytester, monkeypatch):
    monkeypatch.delenv("NOVA", raising=False)
    monkeypatch.setenv("PYTHONPATH", str(ROOT / "pytest-nova" / "src"))
    pytester.makepyfile(test_local='''
import pytest
import nova_pytest as nova

@nova.case("TC-3")
@pytest.mark.parametrize("nova_row", nova.rows("TC-3", default=[{"user": "ana"}, {"user": "ben"}]))
def test_rows(nova_row):
    with nova.step("works locally"):
        assert nova_row.values["user"]
''')
    result = pytester.runpytest_subprocess("-p", "nova_pytest.plugin")
    result.assert_outcomes(passed=2)


QUEUED = '''
import nova_pytest as nova

@nova.case("TC-1")
def test_one():
    pass

@nova.case("TC-2")
def test_two():
    assert False, "two broke"

@nova.case("TC-3")
def test_three():
    pass

def test_without_a_case():
    pass
'''


def test_a_queued_run_claims_tests_in_batches_until_the_queue_is_empty(run):
    tests = [manifest_test("q3", "TC-3", "Three"), manifest_test("q1", "TC-1", "One"), manifest_test("q2", "TC-2", "Two")]
    with FakeNova(tests, queue=True, shards=2) as fake:
        fake.claims["q1"] = 1  # another shard already took TC-1
        result = run(fake, "--nova-batch", "1", source=QUEUED)
        result.assert_outcomes(passed=1, failed=1, deselected=1)
        assert fake.claims == {"q1": 1, "q3": 0, "q2": 0}
        assert fake.results() == {"TC-3": "passed", "TC-2": "failed"}
        order = [e["item_id"] for e in sorted(fake.events, key=lambda e: e["seq"]) if e["kind"] == "test.started"]
        assert order == ["q3", "q2"]  # the order Nova handed them out, longest first
        assert len([p for _, p in fake.calls if p.endswith("/next")]) >= 3  # one test at a time, then the empty answer


def test_a_queued_run_refuses_xdist_workers(run):
    with FakeNova([manifest_test("q1", "TC-1", "One")], queue=True) as fake:
        result = run(fake, source=QUEUED, env={"PYTEST_XDIST_WORKER": "gw0"})
        assert "one pytest process per shard" in result.stderr.str() + result.stdout.str()


DEPENDENT = '''
import os
import nova_pytest as nova

@nova.case("TC-3")
def test_ship():
    assert os.environ.get("PAY_FAILS") != "1", "ship must not start after a failed payment"
    assert nova.need("order", timeout=5)["id"] == 7

@nova.case("TC-2")
def test_refund():
    assert nova.need("order", timeout=5) == {"id": 7}

@nova.case("TC-1")
def test_pay():
    assert os.environ.get("PAY_FAILS") != "1", "card declined"
    nova.publish("order", {"id": 7})
    nova.publish("card", "tok_1", sensitive=True)
'''


def chain_manifest():
    return [manifest_test("p1", "TC-1", "Pay"), manifest_test("p2", "TC-2", "Refund", depends_on=["p1"]),
            manifest_test("p3", "TC-3", "Ship", depends_on=["p1", "p2"])]


def test_dependent_tests_run_in_order_and_share_values(run):
    with FakeNova(chain_manifest()) as fake:
        result = run(fake, source=DEPENDENT)
        result.assert_outcomes(passed=3)
        order = [e["item_id"] for e in sorted(fake.events, key=lambda e: e["seq"]) if e["kind"] == "test.started"]
        assert order == ["p1", "p2", "p3"]  # the prerequisites first, though the file defines them last
        assert fake.values["order"]["value"] == {"id": 7} and fake.values["order"]["item_id"] == "p1"
        assert fake.values["order"]["consumers"] == ["p2", "p3"] and fake.values["card"]["sensitive"]


def test_a_failed_prerequisite_blocks_the_tests_after_it(run):
    with FakeNova(chain_manifest()) as fake:
        result = run(fake, source=DEPENDENT, env={"PAY_FAILS": "1"})
        result.assert_outcomes(failed=1, skipped=2)
        assert fake.results() == {"TC-1": "failed", "TC-2": "blocked", "TC-3": "blocked"}
        assert fake.recorded["p2:1"]["blocked_by"] == ["p1"] and fake.recorded["p3:1"]["blocked_by"] == ["p1", "p2"]
        assert "Blocked: prerequisite TC-1 failed" in fake.recorded["p2:1"]["error"]
    with FakeNova(chain_manifest(), on_failure="run") as fake:  # the job lets tests run after a failed prerequisite
        result = run(fake, source=DEPENDENT, env={"PAY_FAILS": "1"})
        result.assert_outcomes(failed=3)


def test_values_stay_in_the_process_without_nova(pytester, monkeypatch):
    monkeypatch.delenv("NOVA", raising=False)
    monkeypatch.setenv("PYTHONPATH", str(ROOT / "pytest-nova" / "src"))
    pytester.makepyfile(test_local='''
import nova_pytest as nova

def test_a():
    nova.publish("order", 7)

def test_b():
    assert nova.need("order") == 7 and nova.need("other", default=None) is None
''')
    pytester.runpytest_subprocess("-p", "nova_pytest.plugin").assert_outcomes(passed=2)


# ---------------------------------------------------------------------------------- test accounts, masking, scrubbing
from nova_pytest.runtime import Runtime, ci_mask, totp  # noqa: E402

KEY = "JBSWY3DPEHPK3PXP"
ACCOUNTS = {"MAKER": [{"name": "maker-1", "username": "maker.one", "password": "maker-pass-1", "totp": KEY}],
            "CHECKER": [{"name": "checker-1", "username": "checker.one", "password": "checker-pass-1"}]}

ACCOUNT_SUITE = '''
import os
import nova_pytest as nova
from nova_pytest.runtime import totp

@nova.case("TC-1")
def test_checkout():
    maker = nova.account("MAKER")
    assert (maker.username, maker.password) == ("maker.one", "maker-pass-1") and "maker-pass-1" not in repr(maker)
    import time
    assert maker.code() in {totp("JBSWY3DPEHPK3PXP", fresh=5), totp("JBSWY3DPEHPK3PXP", at=time.time() + 30)}  # Nova made it
    print("signed in with", maker.password, "and", os.environ["SHOP_PASSWORD"])
    with nova.step("Sign in as " + maker.password):
        log = os.path.join(os.path.dirname(__file__), "app.log")
        with open(log, "w") as handle:
            handle.write("password=" + maker.password)
        nova.attach(log)

@nova.case("TC-2")
def test_refund():
    maker = nova.account("MAKER")  # the same account: test_checkout gave it back when it ended
    with nova.account("CHECKER") as checker:
        assert checker.username == "checker.one"
        with __import__("pytest").raises(LookupError):
            checker.code()
    assert False, "refund failed for " + maker.password + " / " + os.environ["SHOP_PASSWORD"]
'''


def test_tests_borrow_accounts_and_give_them_back(run):
    with FakeNova(manifest(), secrets_env={"SHOP_PASSWORD": "s3cret"}, accounts=ACCOUNTS) as fake:
        result = run(fake, "-s", source=ACCOUNT_SUITE, env={"GITHUB_ACTIONS": "true"})
        result.assert_outcomes(passed=1, failed=1)
        leases = list(fake.leases.values())
        assert [(x["alias"], x["state"]) for x in leases] == [("MAKER", "released"), ("MAKER", "released"), ("CHECKER", "released")]
        assert leases[0]["item_id"] == "i1" and leases[1]["item_id"] == "i2" and "test_suite.py::test_checkout" in leases[0]["holder"]
        assert leases[0]["codes"] >= 1
        sent = json.dumps([fake.events, fake.reports, fake.recorded])
        assert "maker-pass-1" not in sent and "s3cret" not in sent  # hidden in everything the run reports
        assert "refund failed for *** / ***" in fake.recorded["i2:1"]["error"]
        assert any(s["title"] == "Sign in as ***" for s in fake.recorded["i1:1"]["steps"])
        log = next(a for a in fake.attachments if a["filename"] == "app.log")["body"]
        assert b"password=***" in log and b"maker-pass-1" not in log  # text attachments are scrubbed before they leave
        output = result.stdout.str()
        assert "::add-mask::s3cret" in output and "::add-mask::maker-pass-1" in output  # masked before a test could print them
        assert output.index("::add-mask::s3cret") < output.index("signed in with")


def test_a_worker_waits_for_a_busy_account_and_gives_up_after_the_longest_wait():
    import threading
    import time
    with FakeNova(manifest(), accounts=ACCOUNTS, max_wait=2) as fake:
        first = Runtime(fake.url, fake.dispatch, fake.handoff)
        first.start()
        second = Runtime(fake.url, fake.dispatch, token=first.token)
        held = first.lease_account("MAKER", holder="gw0")
        assert held["account"]["password"] == "maker-pass-1" and "maker-pass-1" in first.hidden
        started = time.monotonic()
        with pytest.raises(Exception) as refused:
            second.lease_account("MAKER", holder="gw1")
        assert getattr(refused.value, "status", 0) == 423 and "within 2 seconds" in str(refused.value) and time.monotonic() - started < 4
        threading.Timer(1.0, lambda: first.return_account(held["lease_id"])).start()
        lent = second.lease_account("MAKER", holder="gw1", max_wait=10)  # waits for the account to come back
        assert lent["lease_id"] != held["lease_id"] and fake.leases[held["lease_id"]]["state"] == "released"
        with pytest.raises(Exception) as unknown:
            second.lease_account("AUDITOR")
        assert getattr(unknown.value, "status", 0) == 422
        second.return_all()
        assert fake.leases[lent["lease_id"]]["state"] == "released" and not second.leases


def test_held_leases_are_renewed_in_the_background(monkeypatch):
    import time
    import nova_pytest.runtime as runtime_module
    real_sleep = time.sleep
    monkeypatch.setattr(runtime_module.time, "sleep", lambda seconds: real_sleep(0.05))
    with FakeNova(manifest(), accounts=ACCOUNTS) as fake:
        client = Runtime(fake.url, fake.dispatch, fake.handoff)
        client.start()
        lease = client.lease_account("MAKER")
        deadline = time.monotonic() + 5
        while fake.leases[lease["lease_id"]]["renewals"] < 2 and time.monotonic() < deadline:
            real_sleep(0.05)
        assert fake.leases[lease["lease_id"]]["renewals"] >= 2
        fake.leases[lease["lease_id"]]["state"] = "expired"  # Nova ended it: the client stops renewing and forgets it
        deadline = time.monotonic() + 5
        while client.leases and time.monotonic() < deadline:
            real_sleep(0.05)
        assert not client.leases
        client.keeper and client.keeper.join(2)
        assert client.keeper is None


def test_values_are_masked_for_github_and_azure_and_scrubbed():
    import io
    out = io.StringIO()
    assert ci_mask(["s3cret", "abc", "line-one\nline-two"], out, {"GITHUB_ACTIONS": "true", "TF_BUILD": "True"}) == 3
    lines = out.getvalue().splitlines()
    assert "::add-mask::s3cret" in lines and "##vso[task.setsecret]s3cret" in lines and "::add-mask::line-one" in lines
    assert not any(line.endswith("abc") for line in lines)  # too short to hide without blanking ordinary words
    assert ci_mask(["s3cret"], io.StringIO(), {}) == 0  # elsewhere: nothing printed
    client = Runtime("http://127.0.0.1:1", "d")
    client.remember(["s3cret", "line-one\nline-two", None, "ab"])
    assert client.scrub({"a": ["x s3cret y", {"b": "line-one\nline-two!"}], "n": 3}) == {"a": ["x *** y", {"b": "***!"}], "n": 3}
    assert client.scrub("only line-two here") == "only *** here" and client.scrub("ab") == "ab"


def test_authenticator_codes_follow_rfc_6238():
    seed = base64_key = __import__("base64").b32encode(b"12345678901234567890").decode()
    assert totp(seed, at=59, digits=8) == "94287082" and totp(base64_key, at=1111111109, digits=8) == "07081804"
    assert totp(f"otpauth://totp/Shop:ana?secret={seed}&digits=8&period=30", at=1234567890) == "89005924"
    assert totp(KEY, at=1000) == __import__("fake_nova_runtime").totp(KEY, at=1000)
    assert totp(KEY, at=29, fresh=5) == totp(KEY, at=30) and totp(KEY, at=20, fresh=5) == totp(KEY, at=20)


def test_accounts_come_from_local_variables_without_nova(pytester, monkeypatch):
    monkeypatch.delenv("NOVA", raising=False)
    monkeypatch.setenv("PYTHONPATH", str(ROOT / "pytest-nova" / "src"))
    monkeypatch.setenv("NOVA_ACCOUNT_MAKER_USERNAME", "local.maker")
    monkeypatch.setenv("NOVA_ACCOUNT_MAKER_PASSWORD", "local-pass")
    monkeypatch.setenv("NOVA_ACCOUNT_MAKER_TOTP", KEY)
    pytester.makepyfile(test_local='''
import pytest
import nova_pytest as nova
from nova_pytest.runtime import totp

def test_maker():
    with nova.account("MAKER") as maker:
        assert (maker.username, maker.password) == ("local.maker", "local-pass")
        import time
        assert maker.code() in {totp("JBSWY3DPEHPK3PXP", fresh=5), totp("JBSWY3DPEHPK3PXP", at=time.time() + 30)}

def test_checker_needs_its_variables():
    with pytest.raises(LookupError, match="NOVA_ACCOUNT_CHECKER_USERNAME"):
        nova.account("CHECKER")
''')
    pytester.runpytest_subprocess("-p", "nova_pytest.plugin").assert_outcomes(passed=2)


# ---------------------------------------------------------------------------------- live steps, evidence and diagnostics
LIVE = '''
import time
import pytest
import nova_pytest as nova

@pytest.fixture
def cleanup():
    yield
    nova.attach(content="written while cleaning up", name="teardown.log")

@pytest.fixture
def broken_cleanup():
    yield
    raise RuntimeError("could not delete the order")

@nova.case("TC-1")
def test_checkout(cleanup):
    with nova.step("Step 1: Open the cart"):
        nova.attach(content=b"cart contents", name="cart.txt")
    with nova.step("Pay"):
        time.sleep(2)  # the step must reach Nova while it runs
    with nova.step("Step 9: Not a step of the case", index=None):
        pytest.skip("the receipt page is not ready")

@nova.case("TC-2")
def test_refund(broken_cleanup):
    with nova.step("Refund the order", index=0):
        time.sleep(1.5)  # the evidence of test_checkout is in Nova before this test ends
'''


def by_kind(fake, kind, item_id=None):
    return [e for e in sorted(fake.events, key=lambda e: e["seq"]) if e["kind"] == kind and (item_id is None or e.get("item_id") == item_id)]


def test_steps_reach_nova_as_they_happen_with_their_case_step(run):
    with FakeNova([manifest_test("i1", "TC-1", "Checkout", steps=["Open the cart", "Pay"]), manifest_test("i2", "TC-2", "Refund", steps=["Refund"])]) as fake:
        result = run(fake, "-p", "no:randomly", source=LIVE)
        result.assert_outcomes(skipped=1, passed=1, errors=1)
        started = by_kind(fake, "step.started", "i1")
        assert [(e["title"], e.get("index"), e["number"]) for e in started] == [("Step 1: Open the cart", 0, 1), ("Pay", None, 2), ("Step 9: Not a step of the case", 8, 3)]
        finished = by_kind(fake, "test.finished", "i1")[0]
        assert finished["received"] - started[1]["received"] > 1.5  # "Pay" was in Nova while the test still ran
        steps = by_kind(fake, "step.finished", "i1")
        assert [s["status"] for s in steps] == ["passed", "passed", "skipped"] and "receipt page" in steps[2]["message"]
        assert fake.recorded["i1:1"]["status"] == "skipped" and fake.recorded["i1:1"]["steps"][0]["index"] == 0
        assert fake.recorded["i2:1"]["status"] == "failed" and "Teardown failed" in fake.recorded["i2:1"]["error"]  # a broken teardown fails a passed test
        assert "could not delete the order" in fake.recorded["i2:1"]["stack"]


def test_evidence_follows_its_test_at_once_and_goes_to_its_step(run):
    with FakeNova([manifest_test("i1", "TC-1", "Checkout", steps=["Open the cart", "Pay"]), manifest_test("i2", "TC-2", "Refund", steps=["Refund"])]) as fake:
        run(fake, "-p", "no:randomly", source=LIVE)
        files = {a["filename"]: a for a in fake.attachments}
        assert set(files) >= {"cart.txt", "teardown.log"}
        assert files["cart.txt"]["step_index"] == 0 and b"cart contents" in files["cart.txt"]["body"]  # bytes, to the step it was taken in
        assert files["teardown.log"]["step_index"] is None and files["teardown.log"]["content_type"] == "text/plain"  # from teardown, to the result
        refund_done = by_kind(fake, "test.finished", "i2")[0]["received"]
        assert files["cart.txt"]["received"] < refund_done  # sent once its own test ended, not at the end of the session


MISMATCHED = '''
import nova_pytest as nova

@nova.case("DEMO-T001")
def test_login():
    pass

@nova.case("TC-1")
@__import__("pytest").mark.parametrize("n", [1, 2])
def test_rows_without_nova_rows(n):
    pass

def test_without_a_case():
    pass
'''


def test_tests_that_run_no_case_of_the_run_are_reported_with_the_reason(run):
    tests = [manifest_test("r1", "TC-1", "Sign in", row=1), manifest_test("r2", "TC-1", "Sign in", row=2), manifest_test("p1", "PROJ-T001", "Login")]
    with FakeNova(tests) as fake:
        result = run(fake, source=MISMATCHED, env={"GITHUB_ACTIONS": "true"})
        assert result.ret == 5  # nothing ran
        collected = by_kind(fake, "run.collected")[0]["diagnostics"]
        assert (collected["collected"], collected["matched"], collected["expected"], collected["missing_total"]) == (4, 0, 3, 3)
        assert set(collected["missing"]) == {"r1", "r2", "p1"} and collected["declared"] == {"DEMO-T001": 1, "TC-1": 2}
        reasons = {t["identity"].split("::")[-1]: t["reason"] for t in collected["unselected"]}
        assert reasons == {"test_login": "not_in_manifest", "test_rows_without_nova_rows": "ambiguous", "test_without_a_case": "unmapped"}
        ended = by_kind(fake, "run.finished")[0]["diagnostics"]
        assert ended["exit_status"] == 5 and "None of the 3 tests of this run was found" in ended["exit_reason"]
        output = result.stdout.str()
        assert "Nova: 3 of the 3 tests of this run are not in this checkout (PROJ-T001, TC-1)" in output
        assert "Tests here declare cases this run does not have: test_login (DEMO-T001). " in output  # its case is not in the run
        assert ('Tests here run a case with several data rows without saying which row: test_rows_without_nova_rows (TC-1); '
                'parametrize it with nova.rows("TC-1")') in output  # its case is, with two rows
        assert "::error title=Nova::Nova: 3 of the 3 tests" in output  # an annotation Nova reads


def test_a_file_that_does_not_load_is_reported(run, pytester):
    pytester.makepyfile(test_broken="import not_a_module_anywhere\n")
    with FakeNova(manifest(), secrets_env={"SHOP_PASSWORD": "s3cret"}) as fake:
        result = run(fake)
        assert result.ret == 2
        collected = by_kind(fake, "run.collected")[0]["diagnostics"]
        assert collected["errors_total"] == 1 and "not_a_module_anywhere" in collected["errors"][0]["message"]
        assert collected["errors"][0]["where"].endswith("test_broken.py")
        ended = by_kind(fake, "run.finished")[0]["diagnostics"]
        assert ended["exit_status"] == 2 and "1 error during collection" in ended["exit_reason"]
        assert "Nova: pytest could not load test_broken.py" in result.stdout.str()


BROWSER = '''
import os
import pytest
import nova_pytest as nova

class Page:
    """Stands in for a Playwright page."""
    def goto(self, url):
        pass

    def screenshot(self, path=None, full_page=False):
        with open(path, "wb") as handle:
            handle.write(b"\\x89PNG fake")

@pytest.fixture
def page():
    return Page()

@nova.case("TC-1")
def test_checkout(page):
    with nova.step("Step 1: Open the cart"):
        pass
    with nova.step("Step 2: Pay"):
        assert False, "card declined"

@nova.case("TC-2")
def test_refund(page):
    assert False, "no refund button"
'''


def test_screenshots_of_the_browser_go_with_the_step_they_show(run):
    tests = [manifest_test("i1", "TC-1", "Checkout", steps=["Open the cart", "Pay"]), manifest_test("i2", "TC-2", "Refund")]
    with FakeNova(tests) as fake:
        run(fake, "--nova-screenshots", "on-failure", source=BROWSER).assert_outcomes(failed=2)
        shots = {(a["item_id"], a["filename"].split("-", 1)[1], a["step_index"], a["content_type"]) for a in fake.attachments}
        assert shots == {("i1", "step 2 failed.png", 1, "image/png"), ("i2", "failure.png", None, "image/png")}  # one per failure
    with FakeNova(tests) as fake:
        run(fake, "--nova-screenshots", "every-step", source=BROWSER)
        assert sorted((a["filename"].split("-", 1)[1], a["step_index"]) for a in fake.attachments if a["item_id"] == "i1") == [("step 1.png", 0), ("step 2 failed.png", 1)]


def test_an_older_nova_is_sent_only_what_it_understands(run):
    with FakeNova(manifest(), secrets_env={"SHOP_PASSWORD": "s3cret"}, capabilities=()) as fake:
        run(fake).assert_outcomes(passed=4, failed=1, deselected=1)
        assert fake.results()["TC-1"] == "passed"
        assert not {"run.collected", "run.error"} & set(fake.kinds())
        assert not any({"index", "number", "diagnostics"} & set(e) for e in fake.events)
        assert "step.started" in fake.kinds()  # a kind every Nova has accepted
        ends_in_order(fake)


# ---------------------------------------------------------------------------------- what does not fit, and what fails
LARGE = '''
import time
import nova_pytest as nova

@nova.case("TC-1")
def test_declines_the_card():
    nova.attach(content=b"declined", name="receipt.txt")
    raise AssertionError("Paiement refusé: " + "é" * 15000)

@nova.case("TC-2")
def test_takes_its_time():
    time.sleep(3)
'''


def test_a_result_too_large_for_an_event_goes_whole_in_a_report_of_its_own(run):
    with FakeNova([manifest_test("i1", "TC-1", "Pay"), manifest_test("i2", "TC-2", "Wait")]) as fake:
        result = run(fake, "-p", "no:randomly", source=LARGE, env={"PYTHONIOENCODING": "utf-8"})
        result.assert_outcomes(passed=1, failed=1)
        alone = [r for r in fake.reports if not r["final"] and [t["item_id"] for t in r["tests"]] == ["i1"]]
        assert len(alone) == 1 and "Paiement refusé: éé" in alone[0]["tests"][0]["error"]  # whole, not cut to fit an event
        assert fake.recorded["i1:1"]["error"] == alone[0]["tests"][0]["error"]  # the copy Nova keeps
        assert [e["item_id"] for e in by_kind(fake, "test.finished")] == ["i2"]
        receipt = next(a for a in fake.attachments if a["filename"] == "receipt.txt")
        assert receipt["received"] < by_kind(fake, "test.finished", "i2")[0]["received"]  # its evidence went while the run went on
        ends_in_order(fake)
        result.stdout.fnmatch_lines(["*Nova: 2 test results sent, 1 file of evidence"])


def test_results_that_cannot_be_sent_are_saved_and_the_shard_left_open(run, pytester):
    with FakeNova(manifest(), secrets_env={"SHOP_PASSWORD": "s3cret"}) as fake:
        fake.fail_reports = True
        spool = pytester.path / "results.json"
        result = run(fake, env={"NOVA_SPOOL": str(spool)})
        assert "run.finished" not in fake.kinds()  # Nova closes the run when the pipeline ends: a saved report still counts
        saved = json.loads(spool.read_text(encoding="utf-8"))
        assert saved["dispatch"] == fake.dispatch and len(saved["tests"]) == 5 and "s3cret" not in spool.read_text(encoding="utf-8")
        output = result.stdout.str()
        assert f"Nova: could not send the results (Nova answered HTTP 503: Nova is unavailable); they were saved to {spool}. " \
               f"Send them with nova-cli report {spool} before the pipeline ends" in output


def test_a_long_list_of_tests_without_a_case_fits_one_event(run):
    names = "\n".join(f"def test_{n}_{'é' * 280}():\n    pass\n" for n in range(120))  # 80 of them listed would take 136 KB
    with FakeNova(manifest()) as fake:  # the fake refuses an event over 64 KB, and the test fails when its block ends
        run(fake, source=names, env={"PYTHONIOENCODING": "utf-8"})
        collected = by_kind(fake, "run.collected")[0]["diagnostics"]
        assert collected["unselected_total"] == 120 and 0 < len(collected["unselected"]) < 80 and collected["missing_total"] == 5


def test_nova_answers_are_read_and_results_kept_within_novas_limits():
    from nova_pytest.runtime import MAX_EVENT, event_size, fitted, valid
    client = Runtime("http://127.0.0.1:1", "d")
    events = [{"seq": 1, "kind": "step.started", "item_id": "i1"}, {"seq": 2, "kind": "test.finished", "item_id": "i1", "attempt": 2},
              {"seq": 3, "kind": "test.finished", "item_id": "i2"}]
    client._took(events, {"accepted": 2, "errors": [{"seq": 3, "error": "The execution is not part of this run"}]})
    assert client.recorded == {"i1:2"} and client.acked == 3 and client.dropped == 1
    assert client.last_error == "Nova did not take a test.finished update: The execution is not part of this run"
    kept = valid({"item_id": "i1", "status": "failed", "attempt": 99, "duration_ms": -5, "identity": "a" * 600, "blocked_by": ["x"] * 60,
                  "steps": [{"title": "t" * 600, "index": 300, "error": "e" * 6000, "status": "passed"}] * 250})
    assert (kept["attempt"], kept["duration_ms"], len(kept["identity"]), len(kept["blocked_by"]), len(kept["steps"])) == (20, 0, 500, 50, 200)
    assert (len(kept["steps"][0]["title"]), len(kept["steps"][0]["error"]), "index" in kept["steps"][0]) == (500, 5000, False)
    assert event_size({"seq": 1, "kind": "log", "at": "now", "item_id": "i1", "title": "é"}) == len('{"title": "\\u00e9"}') + 300  # as Nova measures
    many = {"reporter": "pytest-nova", "unselected": [{"identity": "é" * 300, "case": "", "reason": "unmapped"}] * 200, "unselected_total": 200}
    assert event_size({"diagnostics": many}) > MAX_EVENT
    fit = fitted(many)
    assert event_size({"title": "x" * 200, "diagnostics": fit}) <= MAX_EVENT and fit["unselected_total"] == 200 and 0 < len(fit["unselected"]) < 200
