'use strict';
const assert = require('node:assert/strict');
const { once } = require('node:events');

function zoneJourney(t, zone) {
  const requests = [];
  const markers = [];
  const pending = new Set();
  const sockets = new Set();
  const history = Promise.withResolvers();
  const controls = new AbortController();
  const signal = AbortSignal.any([controls.signal, t.signal]);
  let active = false;
  let gate;
  let browser;
  let page;

  let stage = 'starting';
  let streams = 0;
  const errors = [];

  function release() {
    active = false;
    gate?.resolve();
    history.resolve();
    controls.abort();
  }

  function track(app) {
    app.use((req, res, next) => {
      pending.add(req);
      res.once('close', () => pending.delete(req));
      next();
    });
    app.get('/api/v1/signal/positions/:ca/zones/:zoneId', async (req, res) => {
      requests.push(req.params.zoneId);
      await history.promise;
      if (!res.destroyed) res.json({ events: [zone], mode: 'PAPER_OBSERVATION' });
    });
  }

  // Each permit labels one successful response. renderZones displays
  // stateReason on the actual card without changing its history revision.
  async function stream(payload) {
    streams++;
    if (!active) return;
    const marker = await gate.promise;
    if (!marker) return;
    gate = Promise.withResolvers();
    const item = payload.researchZones.zones.find((z) => z.id === zone.id);
    item.stateReason = marker;
  }

  async function exercise() {
    const selector = '[data-zone-card="' + zone.id + '"] details.technical-details';
    const wait = async (predicate, ...args) => {
      const result = await page.waitForFunction(predicate, { signal, timeout: 10000 }, ...args);
      await result.dispose();
    };
    const render = async (label) => {
      stage = label;
      gate.resolve(label);
      await wait(
        (css, text) =>
          document.querySelector(css)?.closest('[data-zone-card]')?.textContent.includes(text),
        selector,
        label,
      );
      markers.push(label);
    };
    const read = async () =>
      page.$eval(selector, (details) => ({
        open: details.open,
        payload: JSON.parse(details.querySelector('pre').textContent),
      }));

    active = true;
    gate = Promise.withResolvers();
    const original = await page.waitForSelector(selector, { signal, visible: true });
    await render('poll before history');
    assert.equal(await original.evaluate((node) => node.isConnected), false);
    await original.dispose();
    await page.$eval(selector, (details) => {
      details.open = true;
    });
    const button = await page.waitForSelector(selector + ' button:enabled', {
      signal,
      visible: true,
    });
    stage = 'click history';
    await button.click();
    await button.dispose();
    await wait((css) => document.querySelector(css + ' button')?.disabled, selector);
    await render('poll during history');
    await wait(
      (css) => document.querySelector(css + ' button:disabled')?.textContent.includes('Loading'),
      selector,
    );
    assert.deepEqual(requests, [zone.id]);
    assert.equal(await page.$eval(selector, (d) => d.open), true);
    stage = 'history response';
    history.resolve();
    await (
      await page.waitForFunction(
        (css) => document.querySelector(css + ' pre')?.textContent.includes('PAPER_OBSERVATION'),
        { signal, timeout: 15000 },
        selector,
      )
    ).dispose();
    const evidence = await read();
    assert.deepEqual(evidence, {
      open: true,
      payload: JSON.parse(JSON.stringify({ events: [zone], mode: 'PAPER_OBSERVATION' })),
    });
    await render('poll after history');
    assert.deepEqual(await read(), evidence);
    assert.deepEqual(requests, [zone.id]);
    active = false;
    gate.resolve();
    stage = 'remaining journey';
  }

  function setup(server) {
    server.on('connection', (socket) => {
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
    });
    // A live tab can poll forever on a keep-alive connection even after
    // server.close stops accepting new connections. Close the client first.
    async function close() {
      const atClose = {
        stage,
        streams,
        markers,
        requests,
        pending: [...pending].map((req) => req.path),
        errors,
      };
      release();
      try {
        try {
          if (page && !page.isClosed()) await page.close();
        } finally {
          if (browser) await browser.close();
        }
      } finally {
        const drained = [...sockets].map(
          (socket) => new Promise((resolve) => socket.once('close', resolve)),
        );
        if (server.listening) {
          const stopped = once(server, 'close');
          server.close();
          server.closeAllConnections();
          await stopped;
        }
        await Promise.all(drained);
        const child = browser?.process();
        const exited = !child || child.exitCode !== null || child.signalCode !== null;
        t.diagnostic(
          JSON.stringify({ ...atClose, exited, sockets: sockets.size, remaining: pending.size }),
        );
        assert.ok(exited);
        assert.equal(sockets.size, 0);
        assert.equal(pending.size, 0);
      }
    }
    t.after(close);
    t.signal.addEventListener('abort', release, { once: true });
  }
  return {
    track,
    stream,
    exercise,
    setup,
    errors,
    async launch(puppeteer, options) {
      browser = await puppeteer.launch(options);
      page = await browser.newPage();
      stage = 'mobile';
      return page;
    },
    complete() {
      stage = 'desktop portfolio complete';
    },
  };
}

module.exports = { zoneJourney };
