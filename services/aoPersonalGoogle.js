'use strict';

// SPEC-AO-MAILBOX-002. Personal Google grants never enter shared sender selection.
const { createHash, createHmac, randomBytes, randomUUID, createCipheriv, createDecipheriv } = require('node:crypto');
const { GOOGLE_MAIL_IMAP_SCOPE, getGoogleMailboxAccessToken } = require('../utils/googleMailboxOAuth');
const { decide } = require('../utils/tenantPilotPolicy');
const ADDRESS = 'tony@goanchorcleaning.com';
const SENDER = 'ao-personal-10-24';
const CALLBACK = '/ao/api/workspace/mailbox/callback';
const GMAIL = 'https://gmail.googleapis.com/gmail/v1/users/me/';
const digest = value => createHash('sha256').update(value).digest('base64url');
const fail = () => { throw new Error('Personal mailbox unavailable'); };

function personal(scope) {
  return scope?.clientId === 10 && scope.aoUserId === 24;
}

function config(scope, env = process.env) {
  if (!personal(scope) || scope.acting !== false || env.PF_AO_WORKSPACE !== '1' ||
      env.PF_AO_GOOGLE_MAILBOX !== '10/24' || !decide(10, 'outbound').allowed) return null;
  const { PF_AO_GOOGLE_ORIGIN: origin, PF_AO_GOOGLE_CLIENT_ID: clientId,
    PF_AO_GOOGLE_CLIENT_SECRET: secret, PF_AO_MAILBOX_KEY: key } = env;
  if (!clientId || !secret || !/^[a-f0-9]{64}$/i.test(key || '') || !origin?.startsWith('https://')) return null;
  try { if (new URL(origin).origin !== origin) return null; } catch { return null; }
  return { origin, clientId, secret, key:Buffer.from(key,'hex'), redirect:origin + CALLBACK };
}

// Bind the encrypted credential to this client, user, mailbox and connection generation.
const aad = (cfg, id) => Buffer.from(JSON.stringify([SENDER, ADDRESS, cfg.clientId, cfg.origin, id]));
function seal(cfg, id, token) {
  const iv = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', cfg.key, iv);
  cipher.setAAD(aad(cfg,id));
  return Buffer.concat([iv,cipher.update(token,'utf8'),cipher.final(),cipher.getAuthTag()]).toString('base64');
}
function unseal(cfg, row) {
  if (!row?.encrypted_grant || !row.connection_id) fail();
  const bytes = Buffer.from(row.encrypted_grant,'base64');
  const cipher = createDecipheriv('aes-256-gcm',cfg.key,bytes.subarray(0,12));
  cipher.setAAD(aad(cfg,row.connection_id));
  cipher.setAuthTag(bytes.subarray(-16));
  return Buffer.concat([cipher.update(bytes.subarray(12,-16)),cipher.final()]).toString('utf8');
}

const ownerSql = `FROM ao_communication_identities a
  JOIN users u ON u.id=a.ao_id AND u.client_id=a.tenant_id
  WHERE a.tenant_id=10 AND a.ao_id=24 AND lower(a.email_address)=$1
    AND lower(a.reply_to_address)=$1 AND a.sender_enabled IS FALSE
    AND a.mailbox_status IN ('configured','ready') AND a.mailbox_integration_id IS NULL
    AND u.active AND u.role='ao' AND COALESCE(u.ao_operational_status,'active')='active'
    AND NOT EXISTS (SELECT 1 FROM tenant_sending_identities s
      WHERE s.tenant_id='10' AND lower(s.sender_email)=$1 AND s.status='active')
    AND NOT EXISTS (SELECT 1 FROM tenant_mailbox_integrations m
      WHERE m.tenant_id='10' AND lower(m.mailbox_address)=$1 AND m.status='active')`;

async function connection(db, scope, lock = false) {
  const cfg = config(scope);
  if (!cfg) return null;
  // Lock before the ownership read so a concurrent change is checked after
  // waiting. Only the fixed-row function can lock the read-only identity.
  if (lock && (await db.query('SELECT public.ao_lock_identity_10_24() AS locked')).rows[0]?.locked !== true) return null;
  const { rows } = await db.query(`SELECT a.ao_id ${ownerSql} ${lock ? 'FOR SHARE OF u' : ''}`,[ADDRESS]);
  if (rows.length !== 1) return null;
  const result = await db.query(`SELECT connection_id,encrypted_grant FROM ao_personal_mailboxes
    WHERE tenant_id=10 AND ao_id=24 AND address=$1 ${lock ? 'FOR SHARE' : ''}`,[ADDRESS]);
  const row = result.rows[0];
  return row?.connection_id ? { id:row.connection_id, cfg, refresh:()=>unseal(cfg,row) } : { id:null, cfg };
}

async function status(db, scope) {
  try {
    const grant = await connection(db,scope);
    if (!grant) return null;
    if (grant.id) grant.refresh(); // Detect an unreadable grant without returning it.
    return { address:ADDRESS, connected:Boolean(grant.id) };
  } catch { return null; }
}

function sessionProof(cfg, sessionId, state, purpose) {
  if (!sessionId || typeof sessionId !== 'string' || !/^[\w-]{43}$/.test(state)) fail();
  return createHmac('sha256',cfg.secret).update(JSON.stringify([purpose,sessionId,state,cfg.redirect,SENDER])).digest('base64url');
}
async function start(db, scope, sessionId) {
  const cfg = config(scope);
  if (!cfg) fail();
  const state = randomBytes(32).toString('base64url');
  const proof = sessionProof(cfg,sessionId,state,'callback');
  const result = await db.query(`INSERT INTO ao_personal_mailboxes
    (tenant_id,ao_id,address,challenge_hash,challenge_expires,generation)
    SELECT 10,24,$1,$2,now()+interval '5 minutes',$3 ${ownerSql}
    ON CONFLICT (tenant_id,ao_id) DO UPDATE SET challenge_hash=EXCLUDED.challenge_hash,
      challenge_expires=EXCLUDED.challenge_expires,generation=EXCLUDED.generation
    WHERE ao_personal_mailboxes.address=EXCLUDED.address RETURNING ao_id`,[ADDRESS,proof,randomUUID()]);
  if (result.rows.length !== 1) fail();
  const params = new URLSearchParams({
    client_id:cfg.clientId,redirect_uri:cfg.redirect,response_type:'code',access_type:'offline',
    scope:GOOGLE_MAIL_IMAP_SCOPE,prompt:'consent',login_hint:ADDRESS,state,
    code_challenge:digest(sessionProof(cfg,sessionId,state,'pkce')),code_challenge_method:'S256',
  });
  return 'https://accounts.google.com/o/oauth2/v2/auth?' + params;
}

async function json(url, options) {
  const response = await fetch(url,{...options,redirect:'error',signal:AbortSignal.timeout(12000)});
  if (!response.ok) fail();
  return response.json();
}
async function gmail(access, path) {
  if (!access) fail();
  return json(GMAIL + path, {headers:{Authorization:'Bearer ' + access}});
}
async function complete(db, scope, sessionId, query) {
  const cfg = config(scope);
  const {state,code} = query;
  if (!cfg || typeof state !== 'string') fail();
  const proof = sessionProof(cfg,sessionId,state,'callback');
  // Consume even a declined attempt. A new connection attempt fences an older exchange.
  const result = await db.query(`UPDATE ao_personal_mailboxes SET challenge_hash=NULL,challenge_expires=NULL
    WHERE tenant_id=10 AND ao_id=24 AND address=$1 AND challenge_hash=$2 AND challenge_expires>now()
    AND EXISTS (SELECT 1 ${ownerSql}) RETURNING generation`,[ADDRESS,proof]);
  const generation = result.rows[0]?.generation;
  if (!generation || query.error || typeof code !== 'string' || !code || code.length>4096) fail();
  const tokens = await json('https://oauth2.googleapis.com/token',{
    method:'POST',body:new URLSearchParams({client_id:cfg.clientId,client_secret:cfg.secret,
      code,code_verifier:sessionProof(cfg,sessionId,state,'pkce'),redirect_uri:cfg.redirect,grant_type:'authorization_code'}),
  });
  if (!tokens.refresh_token || !tokens.access_token || !tokens.scope?.split(' ').includes(GOOGLE_MAIL_IMAP_SCOPE)) fail();
  const profile = await gmail(tokens.access_token,'profile');
  if (profile.emailAddress?.toLowerCase() !== ADDRESS) fail();
  const saved = await db.query(`UPDATE ao_personal_mailboxes SET encrypted_grant=$3,
    connected_at=now(),connection_id=generation
    WHERE tenant_id=10 AND ao_id=24 AND address=$1 AND generation=$2 AND challenge_hash IS NULL
    AND EXISTS (SELECT 1 ${ownerSql}) RETURNING ao_id`,[ADDRESS,generation,seal(cfg,generation,tokens.refresh_token)]);
  if (saved.rows.length !== 1) fail();
}

function clientEnv(cfg) {
  return { GOOGLE_CLIENT_ID:cfg.clientId,GOOGLE_CLIENT_SECRET:cfg.secret };
}
async function reader(grant) {
  const access = await getGoogleMailboxAccessToken({refreshToken:grant.refresh(),env:clientEnv(grant.cfg)});
  return path => gmail(access,path);
}

// Only the confirmed, human request gets this store. No persistent shared sender
// exists for a worker or generic scheduler to look up. Inherit the production
// ledger, suppressions, recovery barrier, threading and SMTP implementation.
function transport(pool, grant) {
  const { PostgresTenantMailboxStore } = require('./tenantMailbox');
  const integration = {id:SENDER,tenantId:'10',mailboxAddress:ADDRESS,status:'active',
    providerType:'GOOGLE_WORKSPACE',smtpHost:'smtp.gmail.com',smtpPort:465,smtpTlsMode:'SSL_TLS',
    imapAuthMode:'GOOGLE_OAUTH2',oauthRefreshSecretRef:SENDER};
  const identity = {id:SENDER,tenantId:'10',senderEmail:ADDRESS,replyToAddress:ADDRESS,
    mailboxIntegrationId:SENDER,status:'active'};
  class PersonalStore extends PostgresTenantMailboxStore {
    async getIdentity(tenant,id) { return tenant==='10' && id===SENDER ? identity : null; }
    async getIntegration(tenant,id) { return tenant==='10' && id===SENDER ? integration : null; }
  }
  return {pool,store:new PersonalStore(pool),env:clientEnv(grant.cfg),
    secretResolver:ref=>ref===SENDER ? grant.refresh() : null};
}

// Explicit, recipient-free verification. No message, draft, send grant or
// campaign integration is created. Verify the same transport used by Send.
async function verify(db,scope,mailer=require('./tenantMailbox')) {
  const grant=await connection(db,scope);
  if (!grant?.id) fail();
  const options=transport(db,grant);
  const integration=await options.store.getIntegration('10',SENDER);
  const auth=await mailer.resolveSmtpAuth(integration,{...options,forceRefreshOAuth:true});
  const profile=await gmail(auth.auth.accessToken,'profile');
  if (profile.emailAddress?.toLowerCase()!==ADDRESS) fail();
  const smtp=mailer.createSmtpTransport(integration,auth);
  try { if (!await smtp.verify()) fail(); }
  finally { smtp.close?.(); }
  if ((await connection(db,scope))?.id!==grant.id) fail();
  return {verified:true};
}

module.exports={ ADDRESS, SENDER, CALLBACK, personal, config, status, start, complete, connection, reader, transport, verify };
