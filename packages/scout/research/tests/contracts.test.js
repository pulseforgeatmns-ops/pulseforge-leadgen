'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { validateReading, READING_OUTPUT_SCHEMA, ReadingContractError, READER_CATEGORIES } = require('../contracts');
const { CASES } = require('../eval/corpusIndex');
const { clone } = require('../eval/readingBuilder');

const g02 = () => clone(CASES.find((c) => c.id === 'g02_dateline_multi_paragraph').honest);

test('every authored honest and faulty reading is contract-valid (schema is not what stops them)', () => {
  for (const c of CASES) {
    assert.doesNotThrow(() => validateReading(clone(c.honest)), c.id);
    for (const f of c.faulty || []) assert.doesNotThrow(() => validateReading(clone(f.reading)), `${c.id}:${f.name}`);
  }
});

test('contract is closed: unknown fields, bad enums, missing quotes and verdict mismatches fail whole', () => {
  const codeOf = (mutate) => { const r = g02(); mutate(r); try { validateReading(r); return null; } catch (e) { assert.ok(e instanceof ReadingContractError); return e.code; } };
  assert.equal(codeOf((r) => { r.extra = 1; }), 'reading_unknown_field');
  assert.equal(codeOf((r) => { r.events[0].extra = 1; }), 'reading_unknown_field');
  assert.equal(codeOf((r) => { r.events[0].category = 'active_purchasing_or_renewal'; }), 'reading_bad_enum');
  assert.equal(codeOf((r) => { r.events[0].actor.quotes = []; }), 'reading_quotes_required');
  assert.equal(codeOf((r) => { r.events[0].actor.role = 'ceo'; }), 'reading_bad_enum');
  assert.equal(codeOf((r) => { r.verdict = 'no_event'; }), 'reading_events_without_verdict');
  assert.equal(codeOf((r) => { r.events = []; }), 'reading_verdict_without_events');
  assert.equal(codeOf((r) => { r.events[0].eventDate.value = '2026-02-30'; }), 'reading_bad_date');
  assert.equal(codeOf((r) => { r.events[0].confidence = 1.5; }), 'reading_bad_confidence');
  assert.equal(codeOf((r) => { r.version = 'v0'; }), 'reading_bad_version');
  assert.equal(codeOf((r) => { r.events[0].actor.quotes = ['x'.repeat(700)]; }), 'reading_string_too_long');
  assert.equal(codeOf((r) => { r.events[0].observedFacts = [{ id: 'a', statement: 's', quotes: ['one two three'] }, { id: 'a', statement: 's', quotes: ['one two three'] }]; }), 'reading_duplicate_fact_id');
  assert.equal(codeOf((r) => { r.publicationDate = { value: '2026-12-01', quotes: [] }; }), 'reading_quotes_required');
});

test('the reader can never be asked for purchasing events (procurement has its own authoritative lane)', () => {
  assert.ok(!READER_CATEGORIES.includes('active_purchasing_or_renewal'));
  const enumValues = READING_OUTPUT_SCHEMA.properties.events.items.properties.category.enum;
  assert.deepEqual(enumValues, [...READER_CATEGORIES]);
});

test('output schema and validator agree on the event field set', () => {
  const schemaKeys = Object.keys(READING_OUTPUT_SCHEMA.properties.events.items.properties).sort();
  assert.deepEqual(schemaKeys, Object.keys(g02().events[0]).sort());
  assert.deepEqual(READING_OUTPUT_SCHEMA.required.slice().sort(), Object.keys(g02()).sort());
});
