// Offline affected selection guard. The gateway fixture resolves its synthetic
// name with a per-socket lookup. Check the resolved address before connecting.
const socket = require('net').Socket.prototype,
  connect = socket.connect;
socket.connect = function (...args) {
  const p = Array.isArray(args[0]) ? args[0][0] : args[0],
    h = typeof p === 'object' ? p.host : args[1];
  if (h === 'gateway-ne5j' && typeof p.lookup === 'function') {
    const orig = p.lookup;
    p.lookup = (host, opts, cb) =>
      orig(host, opts, (err, a, f) => {
        if (err) return cb(err);
        if (!(Array.isArray(a) ? a.every((x) => x.address === '127.0.0.1') : a === '127.0.0.1'))
          throw Error('external denied');
        cb(null, a, f);
      });
  } else if (h && !['127.0.0.1', '::1', 'localhost', '[::1]'].includes(h) && typeof h === 'string')
    throw Error('non-loopback denied');
  return connect.apply(this, args);
};
