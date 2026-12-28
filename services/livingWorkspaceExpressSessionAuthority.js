'use strict';

// Inactive adapter for the existing express-session identity. It creates no
// session store or login. Issuance uses the existing store; the gateway uses a
// migration-owned locked snapshot through its own transaction.
const { createHash } = require('node:crypto');
const { credentialTag } = require('../utils/sessionLifecycle');
const { assertAuthorizedClientSwitch } = require('../utils/tenantAuthorization');

const positive = value => /^[1-9]\d*$/.test(String(value ?? ''))
  && Number.isSafeInteger(Number(value));
const sessionHash = sid => createHash('sha256')
  .update('pulseforge.living_workspace.session.v1\n').update(sid).digest('hex');
const deny = () => Object.assign(new Error('session_authority_denied'),
  { code: 'session_authority_denied' });
const storeGet = (store, sid) => new Promise((resolve, reject) =>
  store.get(sid, (error, value) => error ? reject(error) : resolve(value)));

function createExpressSessionAuthority({ sessionStore, identityPool,
  clock = Date.now } = {}) {
  if (!sessionStore?.get || !identityPool?.query || typeof clock !== 'function')
    throw new Error('session_authority_dependencies_required');
  const handles = new WeakMap();

  function bindRequest(req) {
    const sid = req?.sessionID;
    if (!req?.session || req.sessionStore !== sessionStore
      || typeof sid !== 'string' || !sid || !req.user?.id
      || req.session.user?.id !== req.user.id
      || req.authenticatedUser?.id !== req.user.id)
      throw deny();
    const handle = Object.freeze({ kind: 'server_session_handle' });
    handles.set(handle, { sid, actorId: String(req.user.id),
      tenantId: String(req.session.active_client_id), role: req.user.role,
      credentialTag: req.session.credentialTag });
    return handle;
  }
  function sessionRefFor(handle) {
    const bound = handles.get(handle);
    if (!bound) throw deny();
    return bound.sid;
  }
  async function current(sid, db, gateway = false) {
    if (typeof sid !== 'string' || !sid || sid.length > 512) throw deny();
    const sess = gateway
      ? (await db.query(`SELECT living_workspace_gateway_session_snapshot($1) AS snapshot`,
        [sid])).rows[0]?.snapshot
      : await storeGet(sessionStore, sid);
    if (!sess || sess.authenticated !== true || !positive(sess.user?.id)
      || !positive(sess.active_client_id) || sess.impersonation
      || !['admin','manager'].includes(sess.user.role)
      || sess.user.password_change_required === true
      || sess.user.email_verified === false
      || typeof sess.credentialTag !== 'string' || !/^[a-f0-9]{32}$/.test(sess.credentialTag)
      || (sess.cookie?.expires && new Date(sess.cookie.expires).getTime() <= clock())
      || (sess.remembered && Number(sess.remembered.expiresAt) <= clock())) throw deny();
    const reader = gateway ? db : identityPool;
    const user = (await reader.query(`SELECT id,client_id,role,active,email_verified,
      password_change_required,password_hash FROM users WHERE id=$1`,
    [Number(sess.user.id)])).rows[0];
    const tenant = (await reader.query(`SELECT id FROM clients WHERE id=$1 AND active=true
      AND COALESCE(operator_switchable,true)=true`,
    [Number(sess.active_client_id)])).rows[0];
    if (!user || !tenant || user.active !== true || user.email_verified === false
      || user.password_change_required === true || user.role !== sess.user.role
      || String(user.client_id ?? '') !== String(sess.user.client_id ?? '')
      || credentialTag(user.id,user.password_hash) !== sess.credentialTag
      || !assertAuthorizedClientSwitch(user, sess.active_client_id).ok
      || (user.role === 'manager' && String(user.client_id) !== String(sess.active_client_id)))
      throw deny();
    return Object.freeze({ source:'authenticated_server_session', authenticated:true,
      sessionActive:true, actorActive:true, tenantActive:true, impersonating:false,
      sessionHash:sessionHash(sid), actorId:String(user.id),
      tenantId:String(tenant.id), actorTenantId:user.client_id == null
        ? null : String(user.client_id), role:user.role });
  }
  async function loadIdentity(handle) {
    const bound = handles.get(handle);
    if (!bound) throw deny();
    const value = await current(bound.sid, null, false);
    if (value.actorId !== bound.actorId || value.tenantId !== bound.tenantId
      || value.role !== bound.role) throw deny();
    return Object.freeze({ ...value, sessionHandle:handle });
  }
  async function resolve({ claim, sessionRef, db }) {
    if (sessionHash(sessionRef || '') !== claim.sessionHash) throw deny();
    const value = await current(sessionRef, db, true);
    return { ...value, requestId:claim.requestId,
      humanEventValid:claim.operation === 'submitContentReview'
        && typeof claim.humanEventId === 'string',
      humanEventId:claim.humanEventId };
  }
  return Object.freeze({ bindRequest, sessionRefFor, loadIdentity, resolve });
}
module.exports = Object.freeze({ createExpressSessionAuthority, sessionHash });
