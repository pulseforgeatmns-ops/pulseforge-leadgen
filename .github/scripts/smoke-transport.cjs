'use strict';
// Two HTTP route tests use real fetch against an ephemeral loopback listener.
// Keep the existing provider guard for every other file and transport.
const path = require('node:path');
const fetchLocal = globalThis.fetch;
require('../../test/helpers/denyExternalProviders.cjs');
const denied = globalThis.fetch;
if (['maxAttentionAuthorization.test.js','walkthroughRoutes.test.js'].includes(path.basename(process.argv[1] || ''))) {
  globalThis.fetch = (input, options) => {
    const url = new URL(input);
    if (url.protocol !== 'http:' || url.hostname !== '127.0.0.1' || !url.port) return denied();
    return fetchLocal(url, {...options,redirect:'error'});
  };
}
