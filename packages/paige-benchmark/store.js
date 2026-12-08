'use strict';

/**
 * Local, append-only evidence store. Deliberately plain files: the benchmark
 * has no database or shared-ledger dependency (tests/isolation.test.js).
 */
const fs = require('node:fs');
const path = require('node:path');

function createRunStore(dir) {
  fs.mkdirSync(dir, { recursive: true });
  const records = path.join(dir, 'records.jsonl');
  const meterLog = path.join(dir, 'meter.jsonl');
  return {
    dir,
    append(rec) { fs.appendFileSync(records, JSON.stringify(rec) + '\n'); },
    meterSink(ev) { fs.appendFileSync(meterLog, JSON.stringify({ at: new Date().toISOString(), ...ev }) + '\n'); },
    // One Stage 1 execution per directory: O_EXCL makes a second run fail, not overwrite.
    claimStage(name) { fs.writeFileSync(path.join(dir, `${name}.lock`), new Date().toISOString(), { flag: 'wx' }); },
    readAll() { return fs.existsSync(records) ? fs.readFileSync(records, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l)) : []; },
    writeJson(name, value) { fs.writeFileSync(path.join(dir, name), JSON.stringify(value, null, 2) + '\n'); },
  };
}

function createMemoryStore() {
  const rows = []; const meter = []; const claimed = new Set(); const files = {};
  return { dir: ':memory:', append: (r) => rows.push(r), meterSink: (e) => meter.push(e),
    claimStage(n) { if (claimed.has(n)) throw Object.assign(new Error('stage_already_claimed'), { code: 'EEXIST' }); claimed.add(n); },
    readAll: () => rows.slice(), writeJson: (n, v) => { files[n] = v; }, _meter: meter, _files: files };
}

module.exports = { createRunStore, createMemoryStore };
