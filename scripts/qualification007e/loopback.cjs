'use strict';

require(require('node:path').join(process.cwd(), 'test/helpers/denyExternalProviders.cjs'));

const { Server } = require('node:net');
const listen = Server.prototype.listen;
Server.prototype.listen = function (port, host, ...args) {
  if (host === '0.0.0.0') host = '127.0.0.1';
  return listen.call(this, port, host, ...args);
};
