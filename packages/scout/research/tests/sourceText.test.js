'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { buildSourceText, locateQuote } = require('../SourceText');

const page = 'Alpha Corp “opened” a new warehouse — on Monday.\nSecond paragraph about the Beta Corp expansion plans.\nthe same sentence appears twice here\nthe same sentence appears twice here';
const src = buildSourceText(page);

test('verbatim quotes are located by the verifier itself, tolerant only of typography and case', () => {
  const hit = locateQuote(src, 'alpha corp "opened" a new warehouse - on monday.');
  assert.equal(hit.found, true);
  assert.equal(hit.paragraph, 0);
  assert.equal(locateQuote(src, 'Beta Corp expansion plans').paragraph, 1);
});

test('paraphrase, splicing, short fragments and markers are not quotes', () => {
  assert.equal(locateQuote(src, 'Alpha Corp opened a brand new warehouse on Monday').problem, 'quote_not_in_source');
  assert.equal(locateQuote(src, 'Alpha Corp … new warehouse').problem, 'quote_spliced');
  assert.equal(locateQuote(src, 'Alpha Corp...warehouse here').problem, 'quote_spliced');
  assert.equal(locateQuote(src, 'Alpha Corp').problem, 'quote_too_short');
  assert.equal(locateQuote(src, '[P1] Alpha Corp opened a new warehouse').problem, 'quote_contains_marker');
});

test('a quote cannot span paragraphs, and repeated text reports its occurrences', () => {
  assert.equal(locateQuote(src, 'on Monday. Second paragraph about the Beta').found, false);
  const twice = locateQuote(src, 'the same sentence appears twice here');
  assert.equal(twice.found, true);
  assert.equal(twice.occurrences, 2);
});
