'use strict';

// Do not import server.js (which starts listeners and schedulers) before the
// exact pool shared by the application has passed the read-only preflight.
require('../../utils/runtimeSchema').prepareRuntime(require('../../db')).then(
  () => require('../../server'),
  () => {
    console.error('[startup] database runtime policy failed');
    process.exit(1);
  }
);
