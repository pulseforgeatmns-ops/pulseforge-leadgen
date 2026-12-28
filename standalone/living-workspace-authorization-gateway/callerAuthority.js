'use strict';

// The HTTPS listener supplies a TLS socket; request headers are never caller
// identity. A proof is local to this process and valid for one gateway call.
function createCallerAuthority({ fingerprints } = {}) {
  const allowed = new Set((fingerprints || []).filter(value =>
    typeof value === 'string' && /^([A-F0-9]{2}:){31}[A-F0-9]{2}$/i.test(value))
    .map(value => value.toUpperCase()));
  if (!allowed.size) throw new Error('caller_fingerprints_required');
  const issued = new WeakSet();
  function authenticate(socket) {
    if (socket?.authorized !== true || typeof socket.getPeerCertificate !== 'function')
      return null;
    const fingerprint = socket.getPeerCertificate()?.fingerprint256?.toUpperCase();
    if (!allowed.has(fingerprint)) return null;
    const proof = Object.freeze({ type: 'verified_gateway_caller' });
    issued.add(proof);
    return proof;
  }
  function consume(proof) {
    if (!proof || !issued.has(proof)) return false;
    issued.delete(proof);
    return true;
  }
  return Object.freeze({ authenticate, consume });
}

module.exports = Object.freeze({ createCallerAuthority });
