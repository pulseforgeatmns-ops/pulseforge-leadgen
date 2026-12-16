'use strict';
const M = require('node:module'),
  fs = require('fs'),
  p = require('path'),
  file = p.resolve('test/scoutRestricted005x.test.js'),
  m = new M(file);
m.filename = file;
m.paths = M._nodeModulePaths(p.dirname(file));
m._compile(fs.readFileSync(__dirname + '/X/test/scoutRestricted005x.test.js', 'utf8'), file);
