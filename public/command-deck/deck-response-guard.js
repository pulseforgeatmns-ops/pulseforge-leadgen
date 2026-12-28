'use strict';

// Pure check used by the existing Command Deck request lifecycle. No tenant
// selection or state is owned here.
(function (root) {
  function accepts({ generation, currentGeneration, requestTenant, activeTenant,
    modelTenant, projectionTenant = null }) {
    if (generation !== currentGeneration || requestTenant !== activeTenant) return false;
    if (activeTenant != null && String(modelTenant) !== String(activeTenant)) return false;
    if (projectionTenant != null && String(projectionTenant) !== String(modelTenant)) return false;
    return true;
  }
  const api = Object.freeze({ accepts });
  if (typeof module !== 'undefined' && module.exports) module.exports = api;
  else root.PulseforgeDeckResponseGuard = api;
})(typeof window === 'undefined' ? globalThis : window);
