// Exercise the real entrypoint without binding a public interface or using a fixed port.
require('./denyExternalProviders.cjs');
const { Server } = require('node:net');
// A listening socket can precede the end of the asynchronous client repairs.
// Wait for the real startup pipeline before letting the parent kill the server.
const startup = require('../../utils/clientsStartup');
const run = startup.runClientsStartup;
let completed;
startup.runClientsStartup = (...args) => (completed = run(...args));
const listen = Server.prototype.listen;
Server.prototype.listen = function (port, host, cb) {
  if (host !== '0.0.0.0') throw Error('Unexpected listener');
  this.once('listening', async () => {
    if (!await completed) throw Error('Client startup failed');
    process.send(this.address().port);
  });
  return listen.call(this, 0, '127.0.0.1', cb);
};
