'use strict';
const M = require('node:module'),
  fs = require('fs'),
  p = require('path'),
  file = p.resolve('test/hunterSpendPostgres005m.test.js'),
  m = new M(file);
m.filename = file;
m.paths = M._nodeModulePaths(p.dirname(file));
m._compile(fs.readFileSync(__dirname + '/X/test/hunterSpendPostgres005m.test.js', 'utf8'), file);
