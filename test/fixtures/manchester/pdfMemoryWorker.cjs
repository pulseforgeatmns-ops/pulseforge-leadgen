'use strict';
// TEST ONLY: a worker that allocates without bound (stands in for a decompression bomb).
const hog = [];
// eslint-disable-next-line no-constant-condition
while (true) hog.push(new Array(1e6).fill('x'.repeat(64)));
