# 006H Signal verification

Use a clean 006H checkout with the 006G qualification objects, Node 22,
PostgreSQL 18.7, OpenSSL, a child process reaper and local Chromium on
Linux. Allow loopback only. Clear credentials and database settings.
Install the lockfile with npm ci --offline --ignore-scripts.

```bash
git rev-parse HEAD 'HEAD^{tree}'
export PUPPETEER_EXECUTABLE_PATH=/usr/bin/chromium
for n in {1..10}; do
  TMPDIR=$(mktemp -d) node --test --test-reporter=tap test/signalDashboardBrowser.test.js || break
done
for n in 1 2; do
  TMPDIR=$(mktemp -d) timeout 30m bash -ec 'npm run test:signal-v1 && node --test test/signalV1Startup.test.js'
done
bash scripts/qualification006g/run.sh
```

Run the remaining local jobs per scripts/qualification006g/README.md with
006H as the clean target. Include the tablet step. Keep startup separate
from the main Signal inventory. Retain each outcome and duration.

The old click could span a stream render replacing its button. Holding a
stream response, acquiring the button and releasing the response before
clicking the handle reproduces detachment. The new gates label three real
renders and hold history across the middle render. A separate shutdown
risk was observed on 006G after the final portfolio screenshot. The server
had no listener while the browser continued polling its established socket.
The original 006G timeout has no definitive trace.

For a separate negative probe, run this in the same isolated environment.
Expect nonzero exit for the injected error with one pending history request
at teardown, zero remaining requests and sockets, and browser exit. This
does not edit files or register an extra test in the suite.

```bash
TMPDIR=$(mktemp -d) node <<'JS'
const path = require('node:path'), fs = require('node:fs');
const file = path.resolve('test/helpers/zoneJourney.cjs');
const entry = require.cache[file] = new module.constructor(file);
entry.filename = file;
const text = fs.readFileSync(file,'utf8');
entry._compile(text.replace("stage = 'history response';",
  "throw Error('probe: pending history');"),file);
require('./test/signalDashboardBrowser.test.js');
JS
```
