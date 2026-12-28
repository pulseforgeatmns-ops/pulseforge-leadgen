'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const deny = require('./helpers/denyExternalProviders.cjs');
const pause = require('../utils/anchorResearchProviderPause');

test('search-only Hunter helper handles refusal, provider error and recovery without persistence', async () => {
  // Isolate the server-local helper. No listener, worker or database is loaded.
  const source = fs.readFileSync(require.resolve('../server.js'), 'utf8');
  const start = source.indexOf('async function enrichWithHunter(');
  const end = source.indexOf('\n}',start);
  assert.ok(start >= 0 && end > start);
  let calls = 0;
  const axios = { async get() {
    if (++calls === 1) throw Error('synthetic provider unavailable');
    return {data:{data:{emails:[{value:'person@fixture.example',position:'owner'}]}}};
  }};
  const load = HUNTER_KEY => vm.runInNewContext('('+source.slice(start,end+2)+')',
    {HUNTER_KEY,axios,assertResearchProviderAllowed:pause.assertResearchProviderAllowed,
      rethrowResearchProviderControl:pause.rethrowResearchProviderControl});
  assert.equal(await load(null)('fixture.example','owner'),null);
  assert.equal(calls,0);
  const search = load('synthetic');
  assert.equal(await search('fixture.example','owner'),null);
  assert.equal((await search('fixture.example','owner')).email,'person@fixture.example');
  assert.equal(calls,2);
  assert.equal(deny.attempts(),0);
});
