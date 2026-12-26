'use strict';
const path = require('node:path');
const fs = require('node:fs');
const root = fs.realpathSync(process.env.PF_007S_TARGET);
const helper = require(path.join(root, 'test/helpers/workspaceSpatial007r.cjs'));
helper.create = require('./restricted-fixture.cjs').create;
// Reuse the exact published browser assertions, against the restricted fixture.
require(path.join(root, 'test/workspaceSpatial007rBrowser.test.js'));
