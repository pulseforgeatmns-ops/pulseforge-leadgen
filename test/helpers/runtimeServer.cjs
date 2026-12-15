// Exercise the real entrypoint without binding a public interface or using a fixed port.
require('./denyExternalProviders.cjs');
const { Server } = require('node:net');
const listen = Server.prototype.listen;
Server.prototype.listen = function (port, host, cb) {
  if (host !== '0.0.0.0') throw Error('Unexpected listener');
  this.once('listening', () => process.send(this.address().port));
  return listen.call(this, 0, '127.0.0.1', cb);
};
