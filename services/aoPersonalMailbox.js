'use strict';

const google = require('./aoPersonalGoogle');
const {aoWorkingEligibilitySql} = require('../utils/aoWorkingEligibility');
const {accountIsActive} = require('../utils/aoCrmTypes');
const {isTransferredReviewAccount} = require('../utils/aoRosterOperational');
const validEmail = value => typeof value === 'string' && value.length <= 254 &&
  /^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$/i.test(value) &&
  require('../utils/emailGuard').isValidOutreachEmail(value);

async function account(db,scope,lock=false) {
  const {rows} = await db.query(`SELECT p.email,p.company_id::text AS company_id,
      p.ao_current_status,p.advisory_stage,p.ao_review_bucket,p.ao_paused,p.help_requested
    FROM prospects p WHERE p.client_id=10 AND p.assigned_ao_id=24 AND p.id=$1
      AND NOT COALESCE(p.is_synthetic,false) AND ${aoWorkingEligibilitySql('p')}
      ${lock ? 'FOR SHARE OF p' : ''}`,[scope.prospectId]);
  const row=rows[0];
  return row && validEmail(row.email) && accountIsActive(row) && !isTransferredReviewAccount(row) ? row : null;
}

// The campaign still owns its sender, inbox and all admitted work. Unknown
// program shapes, holds and overlaps fail closed, including a company sibling.
async function separateWork(db,scope,row) {
  if (!row.company_id || row.help_requested) return false;
  const programs = await db.query(`SELECT x.mode,lower(x.policy->>'senderEmail') AS sender,
      lower(m.mailbox_address) AS inbox
    FROM acquisition_outbound_programs x LEFT JOIN tenant_mailbox_integrations m
      ON m.tenant_id=x.tenant_id AND m.id=x.policy->>'inboxIntegrationId'
      AND m.status='active' AND m.disabled_at IS NULL AND m.revoked_at IS NULL
    WHERE x.tenant_id='10' AND x.mode IS DISTINCT FROM 'revoked' FOR SHARE OF x`);
  const jacob='jacob@goanchorcleaning.com';
  if (programs.rows.some(p=>p.mode!=='active' || p.sender!==jacob || p.inbox!==jacob)) return false;
  const conflict = await db.query(`SELECT 1 WHERE EXISTS (
      SELECT 1 FROM acquisition_outbound_items WHERE tenant_id='10'
        AND (prospect_id::text=$1 OR company_id::text=$2 OR lower(email)=$3))
    OR EXISTS (SELECT 1 FROM acquisition_outbound_lifecycle WHERE tenant_id='10'
        AND (prospect_id::text=$1 OR company_id::text=$2 OR lower(email)=$3))
    OR EXISTS (SELECT 1 FROM acquisition_mission_outbound_executions WHERE tenant_id='10'
        AND (prospect_id::text=$1 OR lower(payload->>'email')=$3))
    OR EXISTS (SELECT 1 FROM tenant_outreach_suppressions WHERE tenant_id='10'
        AND lower(email)=$3 AND revoked_at IS NULL)
    OR EXISTS (SELECT 1 FROM prospects p WHERE p.client_id=10 AND lower(p.email)=$3
        AND (p.id::text<>$1 OR lower(to_jsonb(p)->>'operational_status') IN ('do_not_email','bounced')))`,
    [scope.prospectId,row.company_id,row.email.toLowerCase()]);
  if (conflict.rows.length) return false;
  await require('./anchorEmailQuarantine').assertNotQuarantined(db,{
    tenantId:'10',prospectId:scope.prospectId,companyId:row.company_id,email:row.email,
  });
  return true;
}

// Called under the existing review/confirm transaction, after policy and recovery checks.
async function manualSender(db,scope,input) {
  if (process.env.PF_AO_MANUAL_SEND !== '10/24') return null;
  const grant=await google.connection(db,scope,true);
  if (!grant?.id) return null;
  const row=await account(db,scope,true);
  if (!row || row.email!==input.contactEmail || !await separateWork(db,scope,row)) return null;
  grant.refresh();
  return {id:google.SENDER,sender:google.ADDRESS,recipient:row.email,grant};
}

function header(msg, name) {
  const matches=msg.payload?.headers?.filter(h=>h.name.toLowerCase()===name) || [];
  return matches.length===1 ? matches[0].value.trim() : '';
}
function mailbox(value) {
  const single=/^(?:[^<>;,\r\n]*<([^<>]+)>|([^<>]+))$/.exec(value);
  return (single?.[1] || single?.[2] || '').toLowerCase();
}
function match(msg,ids,email) {
  if (!msg.labelIds?.includes('INBOX') || msg.labelIds.some(v=>['SENT','SPAM','TRASH','DRAFT'].includes(v))) return false;
  if (mailbox(header(msg,'from'))!==email.toLowerCase() || mailbox(header(msg,'to'))!==google.ADDRESS) return false;
  const parent=header(msg,'in-reply-to');
  return parent ? ids.has(parent) : header(msg,'references').split(/\s+/).some(id=>ids.has(id));
}
function plain(part,depth=0) {
  if (!part || part.filename || depth>6) return '';
  if (part.mimeType==='text/plain' && part.body?.data) {
    return Buffer.from(part.body.data.slice(0,24000),'base64url').toString('utf8').trim().slice(0,12000);
  }
  if (part.mimeType?.startsWith('multipart/')) {
    for (const child of part.parts || []) {
      const body=plain(child,depth+1);
      if (body) return body;
    }
  }
  return '';
}

// Read on demand. No mailbox-wide import, subject fallback, read-state change,
// agent context, or call to governed reply ingestion. Fetch bodies only after
// matching the actual message IDs from this account's acknowledged sends.
async function replies(db,scope) {
  const grant=await google.connection(db,scope);
  if (!grant?.id) throw new Error('Mailbox unavailable');
  const row=await account(db,scope);
  if (!row) throw new Error('Account unavailable');
  const messages=await db.query(`SELECT rfc_message_id FROM tenant_outreach_messages
    WHERE tenant_id='10' AND prospect_id=$1 AND direction='OUTBOUND' AND status='sent'
      AND sending_identity_id=$2 AND metadata->>'source'='ao_workspace' AND metadata->>'aoUserId'='24'
      AND lower(sender->>'email')=$3 AND jsonb_array_length(recipients)=1
      AND lower(recipients->>0)=lower($4) AND rfc_message_id IS NOT NULL
    ORDER BY sent_at DESC LIMIT 100`,[scope.prospectId,google.SENDER,google.ADDRESS,row.email]);
  const ids=new Set(messages.rows.map(m=>m.rfc_message_id).filter(Boolean));
  if (!ids.size) return [];
  const read=await google.reader(grant);
  const query=new URLSearchParams({q:'from:'+row.email+' to:'+google.ADDRESS,labelIds:'INBOX',maxResults:'12'});
  const list=await read('messages?'+query);
  const found=[];
  for (const {id} of list.messages || []) {
    if (!/^[a-z0-9_-]+$/i.test(id)) continue;
    const path='messages/'+id;
    const metadata=await read(path+'?format=metadata&metadataHeaders=From&metadataHeaders=To&metadataHeaders=In-Reply-To&metadataHeaders=References');
    if (!match(metadata,ids,row.email)) continue;
    const msg=await read(path+'?format=full');
    if (!match(msg,ids,row.email)) continue;
    found.push({subject:header(msg,'subject').slice(0,240),message:plain(msg.payload) || msg.snippet || 'Open Gmail to read this reply.',
      receivedAt:new Date(Number(msg.internalDate)).toISOString()});
    if (found.length===5) break;
  }
  if ((await google.connection(db,scope))?.id!==grant.id || (await account(db,scope))?.email!==row.email) {
    throw new Error('Account changed');
  }
  return found;
}

module.exports={manualSender,replies};
