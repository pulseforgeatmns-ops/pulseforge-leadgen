#!/usr/bin/env node
'use strict';

const fs = require('node:fs');
const crypto = require('node:crypto');
const { replayCaptured } = require('../packages/scout/research/eval/replayCaptured');

const input = process.argv[2];
if (!input || process.argv.length !== 3) {
  console.error('usage: node scripts/scoutEvidenceReaderReplay.js <captured-live-evaluation.json>');
  process.exit(2);
}
const bytes = fs.readFileSync(input);
const digest = crypto.createHash('sha256').update(bytes).digest('hex');
const result = replayCaptured(JSON.parse(bytes.toString('utf8')));
console.log(JSON.stringify({ baselineSha256: digest, ...result }, null, 2));
