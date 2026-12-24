'use strict';

// Preserve the historical migration verbatim for ordinary callers. An owner
// preparation transaction may only reuse a file with exactly one outer pair.
function inOwnerTransaction(sql) {
  const begin = /^BEGIN;\s*$/gm;
  const commit = /^COMMIT;\s*$/gm;
  const begins = [...sql.matchAll(begin)];
  const commits = [...sql.matchAll(commit)];
  if (begins.length !== 1 || commits.length !== 1
      || begins[0].index >= commits[0].index
      || sql.slice(0, begins[0].index).trim().replace(/--[^\n]*/g, '').trim()
      || sql.slice(commits[0].index + commits[0][0].length).trim()) {
    throw new Error('owner_migration_transaction_boundary_unrecognized');
  }
  return sql.slice(begins[0].index + begins[0][0].length, commits[0].index);
}

module.exports = { inOwnerTransaction };
