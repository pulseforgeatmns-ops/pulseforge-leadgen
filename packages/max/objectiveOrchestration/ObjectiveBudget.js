'use strict';

/**
 * MAX-P0-005 Package B -- exact budget arithmetic shared by ObjectivePlan and
 * SpecialistSelection (pure, no dependencies). Budgets are decimal numbers with
 * at most six fractional digits and a magnitude of at most 1e9 units, converted
 * through the shortest round-trip decimal text (never `value * 1e6`) into BigInt
 * micro-units, so sums and comparisons never round. Anything that cannot be
 * represented exactly is refused. Magnitude <= 1e9 keeps every value within 15
 * significant digits, so micro-units round-trip exactly.
 */

const MAX_BUDGET_MICRO = 10n ** 15n;

class BudgetValueError extends Error {
  constructor(message) { super(message); this.name = 'BudgetValueError'; }
}

/** Returns BigInt micro-units, or throws BudgetValueError whose message completes "<name> <message>". */
function toMicro(value) {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) throw new BudgetValueError('must be a finite non-negative number');
  const text = String(value); // shortest decimal that round-trips this exact double
  if (/e/i.test(text)) throw new BudgetValueError(value >= 1 ? 'exceeds the supported magnitude' : 'has more than 6 decimal places');
  const [whole, frac = ''] = text.split('.');
  if (frac.length > 6) throw new BudgetValueError('has more than 6 decimal places');
  const micro = BigInt(whole) * 1_000_000n + BigInt(frac.padEnd(6, '0'));
  if (micro > MAX_BUDGET_MICRO) throw new BudgetValueError('exceeds the supported magnitude (1e9 units)');
  return micro;
}

module.exports = { MAX_BUDGET_MICRO, BudgetValueError, toMicro };
