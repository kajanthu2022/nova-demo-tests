# pytest-nova

When Nova starts the pipeline (`NOVA` is set), pytest does the following:

- **Runs only the run's tests.** Tests that are not in the run are deselected.
- **Uses Nova's secrets.** It puts the job's secrets into the environment of the test session, asks GitHub Actions
  and Azure Pipelines to mask them in the job log, and removes them from everything it sends to Nova.
- **Lends test accounts.** `nova.account("MAKER")` borrows an account from the pool the job names, and gives it back.
- **Reports live.** Each step appears in Nova as it starts and as it ends, and each result as soon as its test ends.
  Sending never makes a test wait.
- **Sends evidence at once.** Files and screenshots go to the test's result, and to the case step they show, right
  after the test ends.
- **Says what went wrong.** Tests that match no case of the run, files that do not load, a session stopped early and
  the reporter's own trouble all reach Nova, which shows them on the run.

Without `NOVA`, nothing changes.

```sh
pip install ./integrations/pytest-nova      # registers itself as a pytest plugin
```

```python
import nova_pytest as nova

@nova.case("TC-12")
def test_pays_by_card(page):
    with nova.step("Step 1: open the cart"):     # "Step N" (or index=N-1) reports against the case's step N
        ...
        nova.screenshot("cart")                  # the test's Playwright page or Selenium driver, on step 1
    nova.attach("screens/paid.png")

@nova.case("TC-14")
@pytest.mark.parametrize("nova_row", nova.rows("TC-14", default=[{"user": "local"}]))
def test_signs_in(nova_row):
    login(nova_row.values["user"])               # nova.data(nova_row) reveals masked values when the job allows it
```

Tests without `@nova.case` are matched by their node ID (`tests/test_shop.py::test_search`) through Nova's Script
mapping.

| Option or variable | What it does |
| --- | --- |
| `NOVA_SHARD` | This job's shard, from 0. |
| `NOVA_TOKEN` | A project API token (automation scope) instead of the handoff code. |
| `--nova-all` / `NOVA_MODE=all` | Run every test, and report those without a case so Script mapping lists them. |
| `--nova-off` | Ignore Nova. |
| `--nova-screenshots off\|on-failure\|every-step` | Screenshots of the test's browser: when a step or the test fails, or after every step. Default `off`; the ini option `nova_screenshots` sets your own. |
| `--nova-artifacts failed\|all\|off` | pytest-playwright's traces, videos and screenshots: for failed tests, every test, or none. Default `failed`; also the ini option `nova_artifacts`. |
| `NOVA_EVIDENCE_DIR` | Where screenshots and attached text are saved before they are sent (default: the system's temporary folder). |
| `NOVA_SPOOL` | Where to save the results when Nova cannot take them at the end of the session (default `nova-report.json`). Send them with `nova-cli report` before the pipeline ends. |

The plugin works with:
- pytest-xdist: workers share the run;
- pytest-rerunfailures: each rerun is an attempt, with its own steps;
- pytest-playwright: its traces, videos and screenshots go with the test (`--nova-artifacts`);
- cancelling the run in Nova: the session stops.

See [AUTOMATION.md](../AUTOMATION.md) for the whole flow.

## Steps, live

Each `nova.step` is sent to Nova when it starts and again when it ends, with its outcome, time and error. A background
thread sends events a few at a time, so a test never waits for Nova. When Nova cannot be reached, the plugin keeps
the events and tries again.

- **Case steps.** A step titled "Step N…" (or given `index=N-1`) reports against step N of the case. While the test
  runs, Nova shows the step running now and how each case step went.
- **Nested steps** report inside the step around them. A step that raises fails, with the error as its message; a
  `pytest.skip` inside a step skips it.
- **Retries** (pytest-rerunfailures) report each attempt with its own steps.
- **Teardown.** A fixture whose teardown fails fails the test, with "Teardown failed: …" as the error.
- **Large results.** A result too large for one live update (a very long error or stack trace, for example) goes at
  once in a report of its own, so none of it is cut.
- **Nova's answers.** When Nova does not take a live update, the plugin counts it, and the job log says why at the
  end. The result still reaches Nova with the report at the end.

## Evidence and screenshots

```python
nova.attach("report.pdf")                                   # a file
nova.attach(content=response.text, name="response.json")   # bytes or text, saved and sent
nova.attach("cart.png", step=0)                             # to case step 1, whichever step runs now
nova.screenshot("after payment")                            # the browser, now
```

- **Which step.** A file goes to the case step running when it is attached. With `step` (0-based) it goes to that
  step, and with `step=None` to the result alone.
- **Screenshots.** `nova.screenshot()` finds the test's browser among its fixtures: a Playwright page (`page`) or a
  Selenium driver (`driver`, `selenium`, `browser`). It returns `None`, and the test goes on, when there is no
  browser or the page is closed. With the async Playwright API, take the screenshot yourself and attach it.
- **Automatic screenshots.** `--nova-screenshots on-failure` takes a screenshot when a step fails, or when the test
  fails outside a step, before fixtures close the browser. `every-step` takes one after each step.
- **pytest-playwright.** Its output folder for the test (traces, videos, screenshots) goes with the test too. By
  default only for failed tests (`--nova-artifacts`).
- **When.** Files go up as soon as Nova has the test's result, while later tests run.
- **What Nova keeps.** Files up to 50 MB, of these types: PNG, JPEG, WebP, PDF, text, CSV, JSON, XML, HTML, MP4,
  WebM and ZIP. `.log` is sent as text and `.har` as JSON. The job log names any file the plugin did not send, and
  says why.

## When tests do not report

The plugin tells Nova what it found, so the run says why a test has no result instead of only "not reported":

- **What it collected.** This covers:
  - how many tests pytest collected, and how many of the run's tests it found;
  - the run's tests it did not find;
  - the tests it did not select, and why: no case, a case outside this run, or several data rows;
  - the case codes those tests declare;
  - the files that did not load, such as an `ImportError` or a syntax error.
- **How the session ended.** Its exit status and, when it ended early, why: it was interrupted, the pipeline stopped
  it (`SIGTERM`, when a job is cancelled or times out), or it stopped before the tests ran.
- **Its own trouble**, such as a result Nova refused.

Nova shows these as soon as they arrive. A run whose tests match no case says so before it ends. When the run ends,
each test without a result gets its reason, for example:
- "No test in the checkout runs it: tests declare DEMO-T001 (test_login), which is not a case of this project";
- "Stopped during case step 2 of 5: “Pay”".

Nova also asks the CI system where a failed pipeline failed. This covers a pipeline that failed before any test ran.

At the end of the session the same problems go to the job log, with what to do about them. For example, a test that
runs a case with several data rows, without saying which row, is told to take its rows from `nova.rows("CODE")`. On
GitHub Actions and Azure Pipelines these lines are also error annotations (`::error title=Nova::…`). Nova reads a
failed job's annotations, so a problem the plugin could not send still reaches the run (when Nova itself was
unreachable, for example).

A newer plugin works with an older Nova. It sends only what that Nova's manifest says it understands.

## The end of the session

The plugin ends its part of the run in this order, so Nova judges the run with every result in:
1. the live updates still waiting;
2. every result again (Nova counts each once, and records now any that did not get through live);
3. how the session ended;
4. the final report, which closes this shard;
5. the evidence still waiting.

The job log then says what reached Nova, for example "Nova: 12 test results sent, 3 files of evidence". It also names
each file Nova did not take, and why.

When Nova cannot take the results, the plugin saves them to `NOVA_SPOOL` and leaves the shard open. Send them with
`nova-cli report` before the pipeline ends: Nova finishes the run when the pipeline ends.

## Dependent tests and shared values

When cases depend on one another in Nova (test 2 **depends on** test 1), the plugin:
- runs each prerequisite first, whatever the order in your files;
- does not start a test whose prerequisite failed, and reports it as blocked by that prerequisite;
- keeps each chain on one pytest-xdist worker with `--dist loadgroup`.

Tests share values through Nova:

```python
@nova.case("TC-20")
def test_create_order():
    nova.publish("order.id", create_order())          # sensitive=True keeps it out of Nova's screens

@nova.case("TC-21")
def test_refund_order():
    refund(nova.need("order.id", timeout=60))         # waits for it; LookupError when it never comes
```

Without Nova, values stay in the pytest process, so the same tests run locally.

## Queued runs

When the Nova job hands tests out from a queue, the plugin claims tests from Nova a few at a time (`--nova-batch N`,
default 5), longest first, and runs them until the queue is empty. Run one pytest process per shard: raise the job's
shards instead of using `pytest -n`.

## Test accounts

A job names the accounts its tests need by alias, such as MAKER for the bank application's maker role. Nova lends each
worker its own account from the matching pool, so parallel tests never sign in as the same user.

```python
@nova.case("TC-30")
def test_payment_needs_a_second_person():
    maker = nova.account("MAKER")                     # given back when the test ends
    sign_in(maker.username, maker.password, otp=maker.code())
    with nova.account("CHECKER") as checker:          # given back when the block ends
        approve(checker.username, checker.password)
```

- **Waiting.** While every account of the pool is lent, the test waits for one, up to the pool's longest wait
  (`nova.account("MAKER", wait=30)` sets your own). It then fails with the reason.
- **Keeping one.** `keep=True` keeps the account for the whole session. The plugin renews held accounts in the
  background and gives them all back at the end; Nova takes back anything left when the run ends.
- **Authenticator codes.** `account.code()` asks Nova for the current code. The authenticator key never leaves Nova,
  and a code about to expire is skipped for the next one.
- **Hidden passwords.** A lent password is masked in the CI log and replaced by `***` in step titles, errors, logs and
  text attachments; `repr(account)` never shows it.
- **Locally.** Without Nova, the account comes from `NOVA_ACCOUNT_<ALIAS>_USERNAME`, `NOVA_ACCOUNT_<ALIAS>_PASSWORD`
  and `NOVA_ACCOUNT_<ALIAS>_TOTP` (a base32 key or an `otpauth://` address).
