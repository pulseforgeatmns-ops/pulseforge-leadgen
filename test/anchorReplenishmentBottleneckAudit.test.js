'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {
  formatAuditFatalError,
  AUDIT_SECTION_RUNNERS,
} = require('../scripts/anchorReplenishmentBottleneckAuditQueries');

const queriesSource = fs.readFileSync(
  path.join(__dirname, '../scripts/anchorReplenishmentBottleneckAuditQueries.js'),
  'utf8',
);

describe('anchor replenishment bottleneck audit', () => {
  it('bouncerUsage reads api_usage_events.usage not metadata', () => {
    const bouncerSection = queriesSource.slice(
      queriesSource.indexOf('async function auditBouncerUsage'),
      queriesSource.indexOf('async function auditVerifierUnknownHistory'),
    );
    assert.match(bouncerSection, /FROM api_usage_events/);
    assert.match(bouncerSection, /usage->>'email'/);
    assert.doesNotMatch(bouncerSection, /metadata/);
  });

  it('verifierUnknownHistory uses verifier_call_log.called_at', () => {
    const verifierSection = queriesSource.slice(
      queriesSource.indexOf('async function auditVerifierUnknownHistory'),
      queriesSource.indexOf('async function auditNewVsLegacyQueue'),
    );
    assert.match(verifierSection, /max\(called_at\)/);
    assert.doesNotMatch(verifierSection, /\bcreated_at\b/);
  });

  it('registers a labeled section for every audit query', () => {
    assert.ok(AUDIT_SECTION_RUNNERS.length >= 10);
    const labels = new Set(AUDIT_SECTION_RUNNERS.map(s => s.label));
    assert.ok(labels.has('bouncerUsage'));
    assert.ok(labels.has('controls'));
  });

  it('formatAuditFatalError surfaces section, code, and message without connection strings', () => {
    const err = new Error('column "metadata" does not exist');
    err.code = '42703';
    err.auditSection = 'bouncerUsage';
    const text = formatAuditFatalError(err);
    assert.match(text, /section: bouncerUsage/);
    assert.match(text, /code: 42703/);
    assert.match(text, /metadata/);
    assert.doesNotMatch(text, /postgres:\/\//i);
  });
});