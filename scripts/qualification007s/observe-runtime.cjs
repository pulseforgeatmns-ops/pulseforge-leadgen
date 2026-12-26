'use strict';
const fs = require('node:fs');
const path = require('node:path');
const { createHash } = require('node:crypto');
if (process.env.NODE_ENV !== 'test' || !process.env.PF_007S_EVIDENCE) throw new Error('007S observer requires test evidence');
const { Client } = require('pg');
const query = Client.prototype.query;
Client.prototype.query = function (sql, ...args) {
  const text = typeof sql === 'string' ? sql : sql?.text;
  if (typeof text === 'string') {
    fs.appendFileSync(path.join(process.env.PF_007S_EVIDENCE, 'runtime-queries.jsonl'), JSON.stringify({
      digest: createHash('sha256').update(text).digest('hex'),
      ddl: /(?:^|;)\s*(?:CREATE|ALTER|DROP|TRUNCATE|GRANT|REVOKE)\b/i.test(text),
      verb: text.trim().split(/\s/, 1)[0].toUpperCase(),
    }) + '\n');
  }
  return query.call(this, sql, ...args);
};
