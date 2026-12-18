# sdkharness contract

This directory exposes version-matched quality checks to the centralized
[`sdkharness`](https://github.com/backblaze-labs/demand-side-ai/tree/main/sdkharness).
The repository owns the executable assertions; sdkharness owns the canonical
scenario, simulator, invocation, evidence, fleet report, and notification.

`tests.tsv` is the machine-readable entry point. Schema 1 has four
tab-separated columns: `test_level`, `scenario`, `target`, and `executable`.
Executables print one five-field, tab-separated result:

```text
SDKHARNESS_RESULT	health	golden-path	PASS	-
```

The customer-health, conformance, and resilience executables accept only a
literal IPv4 loopback HTTP simulator URL (`http://127.0.0.1:<port>`; `localhost`,
`::1` and DNS names are refused). They invoke the latest stable CLI module from
this checkout and never use a production B2 endpoint or real credentials: the
only credential they accept is the simulator's fixed `test-key-id` / `test-key`
pair (anything else is refused before the CLI runs), and the CLI child process
inherits no ambient `B2_*` values.

## Run one check locally

Nothing here touches B2. You need Python 3.10+ and Node 22+ (for the simulator).

```bash
# 1. This checkout in a virtualenv (the checks run the CLI and b2sdk from here)
python -m venv .venv && . .venv/bin/activate && pip install -e .

# 2. A local simulator (any one of these; it needs access to backblaze-labs/b2-simulator)
git clone https://github.com/backblaze-labs/b2-simulator /tmp/b2-simulator
node /tmp/b2-simulator/bin/simulator/serve.mjs --control \
  --recommended-part-size 5000000 > /tmp/sim.out 2>&1 &    # prints the URLs
SIM_PID=$!
# ...or use the simulator embedded in the harness: sdkharness/bin/simulator/serve.mjs

# 3. Wait until it has printed all three listener lines (http, https, control), then read them
for _ in $(seq 100); do
  [ "$(grep -c '^SIMULATOR-' /tmp/sim.out)" -ge 3 ] && break
  kill -0 "$SIM_PID" 2>/dev/null || { echo 'simulator exited:'; cat /tmp/sim.out; break; }
  sleep 0.1
done
export SDKHARNESS_SIMULATOR_URL=$(sed -n 's/^SIMULATOR-LISTENING \(http:.*\)/\1/p' /tmp/sim.out)
export SDKHARNESS_SIMULATOR_CONTROL_URL=$(sed -n 's/^SIMULATOR-CONTROL \(.*\)/\1/p' /tmp/sim.out)

# 4. A bucket for the conformance and health checks (resilience makes its own)
python - <<'PY'
import os
from b2sdk.v3 import B2Api, InMemoryAccountInfo
api = B2Api(InMemoryAccountInfo())
api.authorize_account('test-key-id', 'test-key', realm=os.environ['SDKHARNESS_SIMULATOR_URL'])
api.create_bucket('sdkharness-conformance', 'allPrivate')
PY
```

The multipart fixtures use a 16 MiB payload. Start their simulator with
`--recommended-part-size 5000000`, as above, so the SDK planner selects multipart.
The CLI's `--min-part-size` sets a lower bound; it does not override the account's
recommended part size. With the default 100,000,000-byte recommendation, this
payload uses a small upload and the multipart metadata assertion fails.

Apply the same fixture setting when another runner starts the simulator.
Keep the existing multipart digest and download assertions. The setting changes
the local test fixture; it does not change the CLI or B2's protocol requirements.

The standalone simulator also exports the same values as `B2SIM_URL`,
`B2SIM_HTTPS_URL`, `B2SIM_CONTROL_URL` and `B2SIM_CA` (its `bin/lib/simulator.sh`
helper); the checks read the `SDKHARNESS_SIMULATOR_*` names above.

Each scenario is run by the executable in `tests.tsv` (column 4):

```bash
# conformance (executable: conformance-file-lifecycle.py or conformance-files-upload.py)
SDKHARNESS_TEST_LEVEL=conformance SDKHARNESS_SCENARIO=files.hide \
  B2_TEST_APPLICATION_KEY_ID=test-key-id B2_TEST_APPLICATION_KEY=test-key \
  B2_BUCKET_NAME=sdkharness-conformance .sdkharness/tests/conformance-file-lifecycle.py

# resilience (one injected fault; needs the control URL, i.e. serve.mjs --control)
SDKHARNESS_TEST_LEVEL=resilience SDKHARNESS_SCENARIO=api.backoff_503 \
  .sdkharness/tests/resilience-upload.py

# customer health
HEALTHCHECK_REALM_URL=$SDKHARNESS_SIMULATOR_URL B2_TEST_APPLICATION_KEY_ID=test-key-id \
  B2_TEST_APPLICATION_KEY=test-key B2_BUCKET_NAME=sdkharness-conformance \
  .sdkharness/tests/health-golden-path.py
```

When you are done, stop the simulator with `kill "$SIM_PID"`.

Each prints one `SDKHARNESS_RESULT` line and refuses any simulator URL that is not
`http://127.0.0.1:<port>`. The CLI child never inherits proxy variables (`HTTP_PROXY`,
`HTTPS_PROXY`, `ALL_PROXY`, `FTP_PROXY`, `GRPC_PROXY` and `NO_PROXY`, in either case);
loopback is exempted explicitly.

`large.concurrent_parts` and `large.parallel_download` observe concurrency on the wire.
They point the CLI at a small loopback proxy (`tests/lib/observing_proxy.py`) in front of
the simulator, hold each part upload / download stream for half a second so overlap is
visible, and require two or more in flight with `--threads 4` and exactly one with
`--threads 1`. The count covers the intentional hold and upstream response reads;
downstream delivery and connection cleanup after the upstream operation finishes
are excluded, so a completed serial transfer cannot inflate the next transfer's peak.
`large.parallel_download` uses a file of just over 200 MiB because b2sdk
starts one ranged stream per 100 MiB of content and the CLI has no option to lower that.

The guards are covered by `test/unit/test_sdkharness_guards.py` (run with the unit tests).

Use a fresh simulator per resilience scenario: an unconsumed injected fault from a failing
scenario (for example `upload.retry_408`) carries over to the next one. `api.retry_after_503` and `upload.retry_408` are known
SDK findings, not setup problems.
