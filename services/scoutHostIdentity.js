'use strict';

// Read-only history key. Never substitute it for a provider ID, raw
// membership, authorized network destination or signed source URL.
function hostKey(value) {
  const raw=String(value || '').trim();
  if(!raw) return null;
  let host;
  try {
    host=new URL(raw.includes('://') ? raw : 'https://'+raw).hostname.toLowerCase();
  } catch {return null}
  host=host.replace(/\.$/,'');
  if(host.split('.').some(label=>!label)) return null;
  // Retain the existing www alias without successively folding nested
  // subdomains when a projected record is checked again under the lock.
  return host.replace(/^www\.(?!www\.)/,'');
}

// Past irreversible receipts may have been computed before folding the
// DNS root label. Probe both spellings only as exclusion evidence.
function historicalHosts(value) {
  const host=hostKey(value);
  return host ? [host,host+'.'] : [];
}
module.exports={hostKey,historicalHosts};
