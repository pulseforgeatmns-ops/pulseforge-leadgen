'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { randomBytes, createHmac } = require('node:crypto');
const express = require('express');
const network = require('./helpers/denyExternalProviders.cjs');

test('both production Brevo routes require exactly one valid credential', async t => {
  const token = randomBytes(32).toString('hex');
  const secret = randomBytes(32).toString('hex');
  process.env.BREVO_WEBHOOK_TOKEN = token;
  process.env.BREVO_WEBHOOK_SECRET = secret;
  const body = '{ "event": "delivered", "id": 17 }';
  const mac = encoding => createHmac('sha256', secret).update(body).digest(encoding);
  const received = [];
  t.mock.method(require('../utils/miraSchema'), 'ensureMiraSchema', async () => {});
  t.mock.method(require('../utils/brevoEvents'), 'persistBrevoWebhook', async payload => {
    received.push(payload);
    if (payload.fault) throw Error(token);
    return { duplicate: true };
  });
  const app = express();
  app.use(express.json({ verify(req, res, data) { req.rawBody = data; } }));
  app.use(require('../routes/webhooks'));
  const server = await new Promise(resolve => {
    const instance = app.listen(0,'127.0.0.1', () => resolve(instance));
  });
  t.after(() => new Promise(resolve => server.close(resolve)));
  const post = (path, headers, data = body) => new Promise((resolve,reject) => {
    const req = http.request({ hostname:'127.0.0.1', port:server.address().port,
      method:'POST', path, headers:{ 'content-type':'application/json', ...headers } }, res => {
      let text = '';
      res.on('data', chunk => { text += chunk; });
      res.once('end', () => resolve({code:res.statusCode, text}));
    });
    req.on('error',reject);
    req.end(data);
  });
  const bearer = { authorization:'Bearer ' + token };
  const signed = { 'x-brevo-signature':'sha256=' + mac('hex') };
  for (const path of ['/webhooks/brevo','/api/webhooks/brevo']) {
    await t.test(path, async () => {
      const start = received.length;
      for (const headers of [{}, { authorization:'Basic ' + token }, {authorization:token},
        {authorization:'Bearer '}, { authorization:'Bearer wrong' }, {authorization:'Bearer ' + secret},
        {authorization:'Bearer ' + token + ',extra'}, {authorization:[bearer.authorization,bearer.authorization]},
        {...bearer,...signed}, { 'x-brevo-signature':'0'.repeat(64) },
        { 'x-brevo-signature':'garbage=' + mac('hex') }, { ...signed,'x-sib-signature':mac('hex') }]) {
        const response = await post(path,headers);
        assert.equal(response.code,401);
        assert.equal(response.text, '{"error":"Unauthorized"}');
      }
      assert.equal((await post(path,signed,body+' ')).code,401);
      assert.equal((await post(path,{'x-pulseforge-webhook-check':'1'},'{}')).code,401);
      process.env.BREVO_WEBHOOK_TOKEN = secret;
      assert.equal((await post(path,{authorization:'Bearer '+secret})).code,401);
      delete process.env.BREVO_WEBHOOK_TOKEN;
      delete process.env.BREVO_WEBHOOK_SECRET;
      assert.equal((await post(path,bearer)).code,401);
      assert.equal((await post(path,signed)).code,401);
      process.env.BREVO_WEBHOOK_TOKEN = token;
      assert.equal((await post(path,{...bearer,'x-pulseforge-webhook-check':'1'},'{}')).code,204);
      assert.equal(received.length,start);
      assert.equal((await post(path,bearer)).code,200);
      process.env.BREVO_WEBHOOK_SECRET = secret;
      for (const headers of [signed,{'x-sib-signature':mac('base64')},
        {'x-mailin-signature':mac('hex')},{'x-sendinblue-signature':mac('hex')}]) {
        assert.equal((await post(path,headers)).code,200);
      }
      assert.equal(received.length,start+5);
      assert.deepEqual(received.at(-1),JSON.parse(body));
      const failures = [];
      const logger = t.mock.method(console,'error',(...args) => failures.push(args.join(' ')));
      const response = await post(path,bearer,'{"fault":true}');
      logger.mock.restore();
      assert.equal(response.code,503);
      assert.ok(![...failures,response.text].some(x => x.includes(token) || x.includes(secret)));
    });
  }
  assert.equal(network.attempts(),0);
});
