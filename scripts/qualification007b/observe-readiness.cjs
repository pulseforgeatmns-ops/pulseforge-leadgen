'use strict';

// Preserve the real startup result while binding the fixture on loopback.
// Unlike runtimeServer.cjs, this observer does not fail the child after a
// rejected phase, allowing the existing process behavior to be measured.
const path = require('node:path');
require(path.join(process.cwd(),'test/helpers/denyExternalProviders.cjs'));
const startup = require(path.join(process.cwd(),'utils/clientsStartup'));
const run = startup.runClientsStartup;
startup.runClientsStartup = (...args) => {
  const result = run(...args);
  result.then(completed => process.send({completed}));
  return result;
};
const { Server } = require('node:net');
const listen=Server.prototype.listen;
Server.prototype.listen=function(port,host,callback) {
  if(host!=='0.0.0.0') throw Error('Unexpected listener');
  this.once('listening',()=>process.send({port:this.address().port}));
  return listen.call(this,0,'127.0.0.1',callback);
};
