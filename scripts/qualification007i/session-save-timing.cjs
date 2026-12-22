'use strict';

// A controlled clock diagnostic for the duplicate session upsert observed
// during the unchanged supplemental driver. The application is never
// started here. Keep the actual browser evidence and its strict verdict.
const assert = require('node:assert/strict');
const path = require('node:path');
const { createRequire } = require('node:module');

async function probe(root, tick) {
  const load = createRequire(path.join(root,'server.js'));
  const { Cookie, Session } = load('express-session');
  const lifecycle = load('./utils/sessionLifecycle');
  const writes = [];
  const req = {
    sessionID: 'fictional-session',
    sessionStore: {set(_id,session,callback) {
      writes.push(JSON.parse(JSON.stringify(session)));
      callback();
    }},
  };
  const epoch = 1797915405000;
  const originalNow = Date.now;
  try {
    Date.now = () => epoch;
    const session = new Session(req);
    session.cookie = new Cookie();
    session.user = {id:73};
    session.authenticated = true;
    session.active_client_id = 10;
    req.session = session;
    lifecycle.applyLoginPersistence(req, null, false);
    lifecycle.skipRepeatSave(session);
    const save = () => new Promise((resolve,reject) =>
      session.save(error => error ? reject(error) : resolve()));
    await save();
    const times = [epoch+7,epoch+7+tick];
    Date.now = () => times.length ? times.shift() : epoch+7+tick;
    session.touch();
    assert.equal(times.length,0);
    Date.now = () => epoch+7+tick;
    await save();
    assert.equal(writes.length,tick ? 2 : 1);
    if (tick) {
      const [{cookie:old,...before},{cookie:afterCookie,...after}] = writes;
      assert.deepEqual(after,before);
      assert.equal(afterCookie.originalMaxAge,old.originalMaxAge-1);
    }
    return {tick,writes:writes.length,identityChanged:false};
  } finally {
    Date.now = originalNow;
  }
}

(async () => {
  for (const root of process.argv.slice(2)) {
    const still = await probe(root,0);
    const tick = await probe(root,1);
    console.log(JSON.stringify({root,still,tick}));
  }
})().catch(error => { console.error(error); process.exitCode=1; });
