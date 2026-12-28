process.on('uncaughtException', err => { console.error('UNCAUGHT:', err); process.exit(1); });
process.on('unhandledRejection', reason => { console.error('UNHANDLED:', reason); process.exit(1); });

/**
 * Pulseforge Lead Engine — Express Server
 * =========================================
 * Bridges the dashboard UI with the lead gen logic.
 * Run: node server.js
 * Then open: http://localhost:3000
 */

require('dotenv').config();

process.on('uncaughtException', (err) => {
  console.error('Uncaught:', err);
});
process.on('unhandledRejection', (err) => {
  console.error('Unhandled:', err);
});

const express  = require('express');
const axios    = require('axios');
const cors     = require('cors');
const path     = require('path');
const fs       = require('fs');
const session  = require('express-session');
const pgSession = require('connect-pg-simple')(session);
const pool     = require('./db');
if (process.env.PF_DB_RUNTIME_ROLE) require('./utils/runtimeSchema').assertReady(pool);
const { createObjectCsvWriter } = require('csv-writer');
const { bcrypt, getUserCount, initAuth, requireAuth, requireRole } = require('./middleware/auth');
const sessionLifecycle = require('./utils/sessionLifecycle');
const { ensureClientArchitecture } = require('./utils/clientContext');
const { resolveCieClientId } = require('./utils/cieAuth');
const { armed, withResearchProviderScope, assertResearchProviderAllowed,
  rethrowResearchProviderControl } = require('./utils/anchorResearchProviderPause');
const { enforceMiraClientState } = require('./utils/miraClientState');
const { ensureCloserSchema } = require('./utils/closerSchema');
const { ensureScoutExpansionTables } = require('./scoutExpansion');
const { ensureIcpScoreHistoryTable } = require('./utils/icpScoring');
const { ensureEmailPerformanceTable } = require('./utils/emailPerformance');
const { ensureEmailVerificationColumns } = require('./utils/emailVerificationSchema');
const { ensureScoutUnenrichedTable } = require('./utils/scoutUnenrichedSchema');
const { ensureScoutLockTable } = require('./utils/scoutLock');
const { ensureCallDispositionSchema } = require('./calBatchAgent');
const { ensureMiraSchema } = require('./utils/miraSchema');
const { ensureLifecycleSchema } = require('./utils/lifecycleSchema');
const { ensureAoFieldSchema } = require('./utils/aoFieldSchema');
const { ensureAoProspectRoutingSchema } = require('./utils/aoProspectRoutingSchema');
const { ensureAoCrmSchema } = require('./utils/aoCrmSchema');
const { startMiraTranscriptionWorker } = require('./miraTranscriptionAgent');
const { startMiraClassifierWorker } = require('./miraClassifierAgent');
const { startMiraRouterWorker } = require('./miraRouterAgent');
const { startMiraDigestScheduler } = require('./miraDigestAgent');
const { startWarmRoutingScheduler } = require('./warmRoutingAgent');
const { startAnchorUnenrichedEnrichmentScheduler } = require('./scoutUnenrichedEnrichmentAgent');
const { ensureEmmettAutosendSchema } = require('./utils/emmettAutosend');
const { ensurePlacesAttributionSchema } = require('./utils/placesCostAttribution');
const { ensureAnchorPortalSchema } = require('./utils/anchorPortalSchema');
const {
  applyLaEndeavorsWorkspaceCorrection,
} = require('./utils/laEndeavorsWorkspaceCorrection');
const { startLeviScoutWeeklyClock } = require('./services/leviScoutSchedule');
const stripeWebhookRouter = require('./routes/stripeWebhook');
const { ensureSignalSchema } = require('./packages/signal-v1');

const app  = express();
const PORT = process.env.PORT || 3000;
let clientsStartupReady = false;

// Render readiness endpoint for the real API, independent of session and portal middleware.
app.get('/healthz', async (_req, res) => {
  if (!clientsStartupReady) return res.status(503).send('startup unavailable');
  try {
    await pool.query('SELECT 1');
    res.status(200).send('ok');
  } catch (_error) {
    res.status(503).send('database unavailable');
  }
});

const { createAnchorPortalReadiness } = require('./utils/anchorPortalReadiness');
const anchorPortalReadiness = createAnchorPortalReadiness({
  initAuth,
  ensureSchema: () => ensureAnchorPortalSchema(),
  onError: err => console.error('[anchorPortal] startup blocked:', err.message),
});
// Mount before session, body parsing, static assets and all portal route handlers.
app.use(anchorPortalReadiness.middleware);
const { runClientsStartup } = require('./utils/clientsStartup');
Promise.resolve(runClientsStartup({
  ensureClientArchitecture,
  ensureEmmettAutosendSchema,
  enforceMiraClientState,
  ensureAoFieldSchema,
  ensureAoProspectRoutingSchema,
  ensureAoCrmSchema,
})).then(result => {
  clientsStartupReady = result === true;
}, () => {
  // The process stays unready if startup rejects. Ordinary phase failures
  // are already logged by runClientsStartup with sanitized SQLSTATEs.
});
ensureCloserSchema().catch(err => console.error('[closer] init error:', err.message));
ensureScoutExpansionTables().catch(err => console.error('[scoutExpansion] init error:', err.message));
ensureIcpScoreHistoryTable().catch(err => console.error('[icpScoring] init error:', err.message));
ensureEmailPerformanceTable().catch(err => console.error('[emailPerformance] init error:', err.message));
ensureEmailVerificationColumns().catch(err => console.error('[emailVerification] init error:', err.message));
ensureScoutUnenrichedTable().catch(err => console.error('[scoutUnenriched] init error:', err.message));
ensureScoutLockTable().catch(err => console.error('[scoutLock] init error:', err.message));
ensureCallDispositionSchema().catch(err => console.error('[callDisposition] init error:', err.message));
ensureMiraSchema().catch(err => console.error('[mira] init error:', err.message));
ensureLifecycleSchema(pool).catch(err => console.error('[lifecycle] init error:', err.message));
ensurePlacesAttributionSchema().catch(err => console.error('[placesAttribution] init error:', err.message));
require('./utils/apiSpendControl').ensureApiUsageSchema().catch(() => console.warn('[api-usage] Ledger initialization unavailable; paid calls require a working ledger.'));
ensureSignalSchema(pool).catch(err => console.error('[signal-v1] schema init error:', err.message));
if (process.env.PF_DISABLE_BACKGROUND_WORKERS === '1') {
  console.log('[startup] background workers disabled for Render API cutover');
  const scoutAutonomousEnabled = process.env.SCOUT_P0_AUTONOMOUS_ENABLED === 'true';
  const scoutFixedQueueEnabled = process.env.SCOUT_P0_QUEUE_ENABLED === 'true';
  if (scoutAutonomousEnabled !== scoutFixedQueueEnabled) {
    startAnchorUnenrichedEnrichmentScheduler(scoutAutonomousEnabled ? { autonomous: true } : { queueOnly: true });
  }
} else {
  require('./services/signalV1ShadowScheduler').startSignalV1ShadowScheduler();
  require('./services/signalOperator/optionalController').startOptionalPilotController();
  require('./services/signalOperator').startSignalOperator();
  startMiraTranscriptionWorker();
  startMiraClassifierWorker();
  startMiraRouterWorker();
  startMiraDigestScheduler();
  startWarmRoutingScheduler();
  startAnchorUnenrichedEnrichmentScheduler();
  require('./services/anchorGovernedScheduler').startAnchorGovernedScheduler({ pool });
  // Anchor keeps its legacy poll -> tick -> Max owner. Configured mailbox tenants
  // need an independent execution clock; their Max control runs separately.
  const mailboxGovernedTenantIds = require('./services/governedOutboundTenant')
    .parseGovernedOutboundTenantIds().filter(tenantId => tenantId !== '10');
  if (mailboxGovernedTenantIds.length) {
    require('./services/governedOutboundExecutionClock').startGovernedOutboundExecutionClock({
      pool,
      tenantIds: mailboxGovernedTenantIds,
      maxControlEnabled: false,
      mailboxOnly: false,
    });
  }

}

app.use(session({
  store: new pgSession({ pool, tableName: 'session' }),
  secret: process.env.SESSION_SECRET || 'pulseforge-secret-key',
  resave: false,
  saveUninitialized: false,
  // Trust Railway's X-Forwarded-Proto for the Secure flag only (not req.ip).
  proxy: true,
  // Unremembered sessions keep the 24h policy; "Remember me" extends the same
  // server-side session (utils/sessionLifecycle.js). Never readable by scripts.
  cookie: { maxAge: sessionLifecycle.DEFAULT_MAX_AGE_MS, httpOnly: true, sameSite: 'lax', secure: 'auto' }
}));
// Every account-backed session is revalidated against users (active, role, password).
app.use(sessionLifecycle.createSessionAccountGuard({ pool }));

// Own the bounded form parser before global parsers and legacy session normalization.
app.use('/', require('./routes/identityTenantSelection').createIdentityTenantSelectionRouter({ Router: express.Router, pool }));
// Detached, display-only approval shell owns its requests before session normalization/static handling.
app.use(require('./routes/anchorPreparationApprovalPage').createAnchorPreparationApprovalPageRouter({ pool }));
// Scout research approval page + password step-up (display-only; the
// tenant-outreach research endpoints remain the sole authority).
app.use(require('./routes/scoutResearchApproval').createScoutResearchApprovalRouter({ pool }));

// Stripe signature verification needs the untouched request Buffer. This is
// deliberately mounted before express.json() (raw-body Pattern A).
app.use('/api/stripe/webhook', express.raw({ type: 'application/json' }), stripeWebhookRouter);

function captureBrevoRawBody(req, _res, buf) {
  const requestPath = String(req.originalUrl || '').split('?')[0];
  if (requestPath === '/api/webhooks/brevo' || requestPath === '/webhooks/brevo') {
    req.rawBody = Buffer.from(buf);
  }
}

// This public form owns its body limit, CORS, and native-form responses.
app.use('/', require('./routes/substralAssessment'));
app.use('/', require('./routes/studioSubstralOperator'));
// Portal photos use bounded raster data URLs. Keep this limit scoped to portal APIs.
app.use('/api/anchor-portal', express.json({ limit: '8mb' }));
app.use(express.json({ verify: captureBrevoRawBody }));
app.use(express.urlencoded({ extended: true, verify: captureBrevoRawBody }));
app.use(cors());
app.use((req, _res, next) => {
  if (req.session && req.session.authenticated && !req.session.active_client_id) {
    req.session.active_client_id = 1;
  }
  next();
});
app.use((req, res, next) => {
  if (req.path === '/public/dashboard.html' || req.path === '/dashboard.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('admin', 'manager', 'viewer', 'client')(req, res, next);
    });
  }
  if (req.path === '/public/setter-dashboard.html' || req.path === '/setter-dashboard.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('admin', 'manager', 'setter', 'sales')(req, res, next);
    });
  }
  if (req.path === '/public/closer-dashboard.html' || req.path === '/closer-dashboard.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('admin', 'manager', 'closer', 'sales')(req, res, next);
    });
  }
  if (req.path === '/public/sales-dashboard.html' || req.path === '/sales-dashboard.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('sales')(req, res, next);
    });
  }
  if (req.path === '/public/ao-dashboard.html' || req.path === '/ao-dashboard.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('admin', 'manager', 'ao')(req, res, next);
    });
  }
  if (req.path === '/public/admin-field-visits.html' || req.path === '/admin-field-visits.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('admin', 'manager')(req, res, next);
    });
  }
  if (req.path === '/public/pricing-calculator.html' || req.path === '/pricing-calculator.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('admin', 'manager', 'sales', 'closer')(req, res, next);
    });
  }
  if (req.path === '/public/anchor-portal.html' || req.path === '/anchor-portal.html') {
    return requireAuth(req, res, err => {
      if (err) return next(err);
      return requireRole('admin', 'manager', 'cleaner', 'facility_client')(req, res, next);
    });
  }
  return next();
});
// Phase A2 shared frontend foundation (tokens, shell, workspace modules)
// loaded by both dashboard.html and setter-dashboard.html.
app.use('/shared', express.static(path.join(__dirname, 'public', 'shared')));
// Browser tab icon — served unauthenticated so login/redirect pages get it too.
app.get('/favicon.ico', (_req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'favicon.ico'), { maxAge: '7d' });
});
app.use(express.static(__dirname));

// Recover from malformed JSON bodies so cron routes can still read req.query.secret
app.use((err, req, res, next) => {
  if (err.status === 400 && err.type === 'entity.parse.failed') {
    req.body = {};
    return next();
  }
  next(err);
});

// ── CONFIG ────────────────────────────────────────────────────────────
const SERPAPI_KEY = process.env.SERPAPI_KEY;
const HUNTER_KEY  = process.env.HUNTER_API_KEY;
const SHEET_ID    = process.env.GOOGLE_SHEET_ID || '';

const SKIP_DOMAINS = [
  'facebook.com','instagram.com','twitter.com','linkedin.com',
  'youtube.com','tiktok.com','nextdoor.com','reddit.com',
  'ziprecruiter.com','indeed.com','glassdoor.com','monster.com',
  'careerbuilder.com','simplyhired.com','snagajob.com',
  'yelp.com','yellowpages.com','bbb.org','angieslist.com',
  'thumbtack.com','homeadvisor.com','houzz.com','bark.com',
  'bizbuysell.com','loopnet.com','businessbroker.net',
  'bizquest.com','franchisegator.com',
  'businessinsider.com','forbes.com','inc.com','entrepreneur.com',
  'quora.com','medium.com','nhbr.com',
  'sba.gov','census.gov','us.bold.pro','housekeeper.com',
  'remotebooksonline.com',
  'steemer.com','townplanner.com','bizbuysell.com','unionleader.com',
  'sniffspot.com','woofies.com','brixrecruiting.com','procore.com',
  'promatcher.com','afoodieaffair.com','dizscafe.com','redarrowdiner.com',
  'bostonvoyager.com','christopherduffley.com','shoppersmht.com',
  'opensecrets.org','latimes.com','businesswest.com','macaronikid.com',
  'crestmontcapital.com','thebedfordmom.com','mhl.org','usmodernist.org',
  'rackcdn.com','amazonaws.com','whs1959.com','spaindex.com',
  'sentextsolutions.com','londonderrynh.org'
];

// ── ROUTES ────────────────────────────────────────────────────────────

// Mount route files
app.use('/', require('./routes/webhooks'));
app.use('/', require('./routes/cron'));
app.use('/', require('./routes/api'));
app.use('/', require('./routes/commandDeck'));
app.use('/', require('./routes/maxAoBriefing'));
app.use('/', require('./routes/intelligence'));
app.use('/', require('./routes/liveIntelligence'));
app.use('/', require('./routes/operatorIntelligence'));
app.use('/', require('./routes/outcomeIntelligence'));
app.use('/', require('./routes/contentOutcomeIntelligence'));
app.use('/', require('./routes/contentLearning'));
app.use('/', require('./routes/knowledgeAdmin'));
app.use('/', require('./routes/acquisitionKnowledge'));
app.use('/', require('./routes/marketIntelligence'));
app.use('/', require('./routes/relationshipIntelligence'));
app.use('/', require('./routes/clientIntelligence'));
app.use('/', require('./routes/prospectOperatingBrief'));
app.use('/', require('./routes/serviceModeOperatorLoop'));
app.use('/', require('./routes/intelligenceSeedLibraries'));
app.use('/', require('./routes/acquisitionIntelligenceModel'));
app.use('/', require('./routes/acquisitionIntelligenceCompiler'));
app.use('/', require('./routes/operatorScorecard'));
app.use('/', require('./routes/emmettOutbound'));
app.use('/', require('./routes/tenantOutreach'));
app.use('/', require('./routes/acquisitionMissions'));
app.use('/', require('./routes/operatorJudgments'));
app.use('/', require('./routes/tenantWorkspace'));
app.use('/', require('./routes/registration'));
app.use('/', require('./routes/pilotOnboarding'));
app.use('/', require('./routes/workspace'));
app.use('/', require('./routes/apiUsage'));
app.use('/', require('./routes/maxChat'));
app.use('/', require('./routes/maxWorkspace'));
app.use('/', require('./routes/maxStateIngestion'));
app.use('/', require('./routes/maxDecisionExecution'));
app.use('/', require('./routes/maxAttention'));
app.use('/', require('./routes/maxOperationalReadiness'));
app.use('/', require('./routes/operatorContext'));
app.use('/', require('./routes/missions'));
app.use('/', require('./routes/reviewOnlyProspectImport'));
app.use('/', require('./routes/approvals'));
app.use('/', require('./routes/users'));
app.use('/', require('./routes/pricingCalculator'));
app.use('/clients', require('./routes/revenue'));
app.use('/', require('./routes/operatorOutcomes'));
app.use('/client', require('./routes/client'));
app.use('/setter', require('./routes/setter'));
app.use('/api/setter', require('./routes/setter'));
app.use('/closer', require('./routes/closer'));
app.use('/api/closer', require('./routes/closer'));
app.use('/sales', require('./routes/sales'));
app.use('/', require('./routes/aoImpersonation'));
app.use('/ao', require('./routes/ao'));
app.use('/', require('./routes/aoProspectRouting'));
app.use('/admin/field-visits', require('./routes/aoAdmin'));
// Public marketing funnel — no session auth (see routes/scorecard.js)
app.use('/', require('./routes/scorecard'));
app.use('/', require('./routes/walkthrough'));
app.use('/', require('./routes/anchorPortal'));
app.use('/', require('./routes/leadQualificationReviews'));
app.use('/', require('./routes/signalV1'));
app.use('/', require('./routes/signalDistributionReference').createDistributionReferenceRouter({
  Router:express.Router,requireAuth,requireRole,
  getStore:()=>require('./services/signalDistribution').getStore(),
  enabled:()=>process.env.SIGNAL_DISTRIBUTION_ENABLED==='1',
}));
app.use('/', require('./routes/signalDistribution').createDistributionRouter({
  Router:express.Router,requireAuth,requireRole,
  getStore:()=>require('./services/signalDistribution').getStore(),
  getDeliveryStore:()=>require('./services/signalDistribution').getDeliveryStore(),
  enabled:()=>process.env.SIGNAL_DISTRIBUTION_ENABLED==='1',
}));

// TEMP: one-shot GBP account/location lookup. CRON_SECRET-gated so it can be
// curled without a session cookie. REMOVE AFTER MSHI IDs ARE CAPTURED.
app.get('/admin/_gbp-lookup', async (req, res) => {
  if (!process.env.CRON_SECRET || req.query.secret !== process.env.CRON_SECRET) {
    return res.status(401).json({ error: 'Unauthorized' });
  }
  try {
    const tokenRes = await axios.post('https://oauth2.googleapis.com/token', {
      client_id:     process.env.GOOGLE_CLIENT_ID,
      client_secret: process.env.GOOGLE_CLIENT_SECRET,
      refresh_token: process.env.GOOGLE_REFRESH_TOKEN,
      grant_type:    'refresh_token',
    });
    const token = tokenRes.data.access_token;
    const acctRes = await axios.get('https://mybusinessaccountmanagement.googleapis.com/v1/accounts', {
      headers: { Authorization: `Bearer ${token}` },
    });
    const accounts = acctRes.data.accounts || [];
    const out = [];
    for (const account of accounts) {
      const accountId = account.name.split('/')[1];
      let locations = [];
      try {
        const locRes = await axios.get(`https://mybusinessbusinessinformation.googleapis.com/v1/accounts/${accountId}/locations`, {
          headers: { Authorization: `Bearer ${token}` },
          params: { readMask: 'name,title,storefrontAddress' },
        });
        locations = (locRes.data.locations || []).map(loc => ({
          location_id: loc.name.split('/')[1],
          title: loc.title || null,
          city: loc.storefrontAddress?.locality || null,
          state: loc.storefrontAddress?.administrativeArea || null,
        }));
      } catch (err) {
        locations = [{ error: err.response?.data?.error?.message || err.message }];
      }
      out.push({
        account_id: accountId,
        account_name: account.accountName || null,
        locations,
      });
    }
    res.json({ accounts: out });
  } catch (err) {
    res.status(500).json({ error: err.response?.data || err.message });
  }
});

app.get('/', (req, res) => res.redirect('/login'));

// Login page
app.get('/login', (req, res) => {
  // Explicit, fixed identity-only landing. Never accept an arbitrary return URL.
  const identityCheck = req.query.workflow === 'identity-check';
  if (identityCheck) res.set('Cache-Control', 'no-store');
  res.send(`<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Pulseforge — Login</title>
<link rel="icon" href="/favicon.ico">
<link href="https://fonts.googleapis.com/css2?family=Bebas+Neue&family=JetBrains+Mono:wght@400;500&family=DM+Sans:wght@400;500&display=swap" rel="stylesheet">
<style>
* { margin:0; padding:0; box-sizing:border-box; }
body { background:#040810; color:#e8f0fe; font-family:'DM Sans',sans-serif; min-height:100vh; display:flex; align-items:center; justify-content:center; }
body::before { content:''; position:fixed; inset:0; background:repeating-linear-gradient(0deg,transparent,transparent 3px,rgba(0,0,0,0.015) 3px,rgba(0,0,0,0.015) 4px); pointer-events:none; }
.login-box { width:380px; background:#070d1a; border:1px solid rgba(96,48,177,0.25); border-radius:16px; padding:2.5rem; position:relative; overflow:hidden; }
.login-box::before { content:''; position:absolute; top:0; left:0; right:0; height:2px; background:linear-gradient(90deg,transparent,#8b5cf6,#00d4b4,transparent); }
.logo { font-family:'Bebas Neue',sans-serif; font-size:1.8rem; letter-spacing:4px; margin-bottom:0.25rem; display:flex; align-items:center; gap:10px; }
.logo-dot { width:10px; height:10px; background:#8b5cf6; border-radius:50%; box-shadow:0 0 12px #8b5cf6; }
.subtitle { font-family:'JetBrains Mono',monospace; font-size:0.62rem; color:#6b7fa0; letter-spacing:2px; text-transform:uppercase; margin-bottom:2rem; }
.error { background:rgba(255,59,92,0.1); border:1px solid rgba(255,59,92,0.2); color:#ff3b5c; font-family:'JetBrains Mono',monospace; font-size:0.7rem; padding:0.6rem 0.75rem; border-radius:6px; margin-bottom:1rem; letter-spacing:1px; }
label { font-family:'JetBrains Mono',monospace; font-size:0.6rem; letter-spacing:2px; text-transform:uppercase; color:#6b7fa0; display:block; margin-bottom:0.4rem; }
input { width:100%; background:rgba(255,255,255,0.04); border:1px solid rgba(255,255,255,0.08); border-radius:6px; padding:0.8rem 1rem; color:#e8f0fe; font-family:'DM Sans',sans-serif; font-size:0.9rem; outline:none; transition:border-color 0.2s; margin-bottom:1.25rem; }
input:focus { border-color:#8b5cf6; background:rgba(139,92,246,0.05); }
.password-field { position:relative; margin-bottom:1.25rem; }
.password-field input { padding-right:4.7rem; margin-bottom:0; }
.toggle-password { position:absolute; right:0.45rem; top:50%; transform:translateY(-50%); width:auto; background:transparent; border:1px solid rgba(255,255,255,0.08); border-radius:5px; padding:0.35rem 0.55rem; color:#6b7fa0; font-size:0.58rem; letter-spacing:1px; }
.toggle-password:hover { color:#e8f0fe; border-color:#8b5cf6; background:rgba(139,92,246,0.08); box-shadow:none; }
button { width:100%; background:#8b5cf6; border:none; border-radius:6px; padding:0.85rem; color:#040810; font-family:'JetBrains Mono',monospace; font-size:0.75rem; font-weight:500; letter-spacing:2px; text-transform:uppercase; cursor:pointer; transition:all 0.2s; }
button:hover { background:#7c3aed; box-shadow:0 0 20px rgba(139,92,246,0.4); }
.version { font-family:'JetBrains Mono',monospace; font-size:0.55rem; color:#3a4a6a; text-align:center; margin-top:1.5rem; letter-spacing:1px; }
.ok { background:rgba(0,230,118,0.08); border:1px solid rgba(0,230,118,0.25); color:#00e676; font-family:'JetBrains Mono',monospace; font-size:0.7rem; padding:0.6rem 0.75rem; border-radius:6px; margin-bottom:1rem; letter-spacing:1px; }
.signup-link { display:block; text-align:center; margin-top:1.1rem; color:#8b5cf6; font-family:'JetBrains Mono',monospace; font-size:0.62rem; letter-spacing:1px; text-decoration:none; text-transform:uppercase; }
.signup-link:hover { color:#c4b5fd; }
.remember { display:flex; align-items:center; gap:0.6rem; margin:-0.25rem 0 1.25rem; min-height:44px; cursor:pointer; font-family:'DM Sans',sans-serif; font-size:0.85rem; letter-spacing:0; text-transform:none; color:#c8d3ea; }
.remember input { width:20px; height:20px; min-width:20px; margin:0; accent-color:#8b5cf6; }
.remember-hint { display:block; font-size:0.7rem; color:#6b7fa0; }
@media (max-width:440px) { .login-box { width:calc(100vw - 32px); padding:1.75rem; } }
</style>
</head>
<body>
<div class="login-box">
  <div class="logo"><div class="logo-dot"></div>PULSEFORGE</div>
  <div class="subtitle">Command Center · Restricted Access</div>
  ${req.query.verified ? '<div class="ok">Email verified — sign in to open your workspace</div>' : ''}
  ${req.query.error === 'unverified' ? '<div class="error">Verify your email before signing in</div>' : ''}
  ${req.query.error === 'no_workspace' ? '<div class="error">No workspace provisioned</div>' : ''}
  ${req.query.error === 'verify' ? '<div class="error">Verification link is invalid or expired</div>' : ''}
  ${req.query.error === 'password' ? '<div class="error">Password must be updated before continuing</div>' : ''}
  ${req.query.error && !['unverified','no_workspace','verify','password'].includes(String(req.query.error)) ? '<div class="error">Invalid credentials — try again</div>' : ''}
  ${identityCheck ? '<div class="ok">Identity check only — the dashboard will not open</div>' : ''}
  <form method="POST" action="/login">
    ${identityCheck ? '<input type="hidden" name="workflow" value="identity-check">' : ''}
    <label for="login-email">Email</label>
    <input id="login-email" type="email" name="email" placeholder="you@pulseforge.com" autocomplete="username" autocapitalize="none" spellcheck="false" inputmode="email" autofocus>
    <label for="login-password">Password</label>
    <div class="password-field">
      <input id="login-password" type="password" name="password" placeholder="Enter password" autocomplete="current-password" required>
      <button class="toggle-password" type="button" data-toggle-password="login-password" aria-label="Show password">Show</button>
    </div>
    ${identityCheck ? '' : `<label class="remember" for="login-remember"><input id="login-remember" type="checkbox" name="remember" value="on"><span>Remember me for 30 days<span class="remember-hint">Only on a private device. Sign out to forget it.</span></span></label>`}
    <button type="submit">Access System →</button>
  </form>
  <div class="version">Pulseforge v0.6.0 · Phase 6</div>
</div>
<script>
document.addEventListener('click', function(e) {
  const button = e.target.closest('[data-toggle-password]');
  if (!button) return;
  const input = document.getElementById(button.dataset.togglePassword);
  if (!input) return;
  const show = input.type === 'password';
  input.type = show ? 'text' : 'password';
  button.textContent = show ? 'Hide' : 'Show';
  button.setAttribute('aria-label', show ? 'Hide password' : 'Show password');
});
</script>
</body>
</html>`);
});

app.post('/login', async (req, res) => {
  const { email, password } = req.body;
  const identityCheck = req.body.workflow === 'identity-check';
  if (identityCheck) res.set('Cache-Control', 'no-store');
  const failedLogin = error => res.redirect(
    `/login?error=${error}${identityCheck ? '&workflow=identity-check' : ''}`
  );
  // Session-fixation defence: authenticate only a brand-new session ID. The
  // pre-login row (and anything in it) is deleted; nothing is carried over.
  const rotateLoginSession = async () => {
    try { await sessionLifecycle.rotateSession(req); return true; }
    catch {
      req.session = null;
      res.set('Cache-Control', 'no-store');
      res.status(503).send('Sign-in is temporarily unavailable. Please try again.');
      return false;
    }
  };
  const persistLoginSession = async () => {
    try {
      // express-session can emit redirect headers before its implicit save
      // completes. Persist identity first so the next request cannot outrun it.
      await new Promise((resolve, reject) => req.session.save(error => error ? reject(error) : resolve()));
      return true;
    } catch {
      // A failed save acknowledgement is not authentication success. Detach
      // to prevent an implicit retry or cookie emission while ending the reply.
      req.session = null;
      res.set('Cache-Control', 'no-store');
      res.status(503).send('Sign-in is temporarily unavailable. Please try again.');
      return false;
    }
  };
  await initAuth();
  const userCount = await getUserCount();

  if (userCount > 0) {
    const { rows } = await pool.query(`
      SELECT id, name, email, password_hash, role, active, client_id, email_verified, password_change_required
      FROM users
      WHERE LOWER(email) = LOWER($1)
      LIMIT 1
    `, [email || '']);
    const user = rows[0];
    const ok = user && user.active && await bcrypt.compare(password || '', user.password_hash);
    if (!ok) return failedLogin('1');
    if (user.email_verified === false) return failedLogin('unverified');
    if (user.role === 'client' && !user.client_id) return failedLogin('no_workspace');

    if (!await rotateLoginSession()) return;
    req.session.user = {
      id: user.id,
      name: user.name,
      email: user.email,
      role: user.role,
      client_id: user.client_id || null,
      email_verified: user.email_verified !== false,
      password_change_required: Boolean(user.password_change_required),
    };
    req.session.authenticated = true;
    // Opt-in only, never for the identity check; otherwise the 24h policy stands.
    sessionLifecycle.applyLoginPersistence(req, user, !identityCheck && sessionLifecycle.wantsRemember(req.body));
    // Client-role users are locked to their workspace. Never default them to Pulseforge.
    req.session.active_client_id = user.role === 'client'
      ? Number(user.client_id)
      : (user.client_id || 1);
    await pool.query('UPDATE users SET last_login_at = NOW() WHERE id = $1', [user.id]);
    if (!await persistLoginSession()) return;
    if (user.password_change_required) return res.redirect('/change-password');
    if (identityCheck) return res.redirect('/api/me');
    if (user.role === 'setter') return res.redirect('/setter');
    if (user.role === 'closer') return res.redirect('/closer');
    if (user.role === 'sales') return res.redirect('/sales');
    if (user.role === 'ao') return res.redirect('/ao');
    if (user.role === 'cleaner' || user.role === 'facility_client') return res.redirect('/portal/anchor');
    return res.redirect('/command-deck');
  }

  // The identity check requires an existing account, never the legacy fallback.
  if (identityCheck) return failedLogin('1');

  // Never match an unset fallback password (undefined === undefined).
  if (typeof process.env.DASHBOARD_PASSWORD === 'string' && process.env.DASHBOARD_PASSWORD
    && typeof password === 'string' && password === process.env.DASHBOARD_PASSWORD) {
    if (!await rotateLoginSession()) return;
    req.session.user = { id: null, name: 'Legacy Admin', email: email || 'legacy@pulseforge.local', role: 'admin' };
    req.session.authenticated = true;
    req.session.active_client_id = 1;
    // The env-password fallback has no account to revalidate: never remembered.
    sessionLifecycle.applyLoginPersistence(req, null, false);
    if (!await persistLoginSession()) return;
    return res.redirect('/command-deck');
  }

  res.redirect('/login?error=1');
});

app.get('/logout', async (req, res) => {
  // Deleting the store row ends remembered and ordinary sessions alike.
  const done = () => { res.clearCookie('connect.sid', { path: '/', httpOnly: true, sameSite: 'lax' }); res.redirect('/login'); };
  if (!req.session) return done();
  try {
    await sessionLifecycle.invalidateReviewChallengesForSession(req, 'invalidated_session');
  } catch { /* Destroying the session still makes its challenges unusable. */ }
  req.session.destroy(() => done());
});

// Health / API status check
app.get('/api/status', (req, res) => {
  res.json({
    serpapi: !!SERPAPI_KEY,
    hunter:  !!HUNTER_KEY,
    sheets:  !!SHEET_ID,
  });
});

// Main search endpoint — SSE stream for real-time log updates
app.get('/api/search', requireAuth, requireRole('admin', 'manager'), async (req, res) => {
  const { industry = 'cleaning', location = 'Manchester NH', title = 'owner', max = 25, minscore = 40 } = req.query;

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');

  const send = (type, data) => {
    res.write(`data: ${JSON.stringify({ type, ...data })}\n\n`);
  };

  const log = (level, msg) => send('log', { level, msg });

  try {
    const actor = req.user || req.session?.user;
    const selectedTenant = actor?.client_id != null && String(actor.client_id).trim() !== ''
      ? actor.client_id : req.session?.active_client_id;
    // Keep raw identity as well as resolver validation: legacy ID normalization
    // accepts malformed strings, which are not valid research authority.
    const tenants = [selectedTenant, ...[req.query.client_id, req.query.clientId]
      .filter(value => value != null)];
    const run = tenants.reduceRight((next, tenant) => () => withResearchProviderScope(tenant, next), async () => {
      if (armed()) resolveCieClientId(req, req.query.client_id ?? req.query.clientId);
      log('info', `Starting search: "${industry}" in ${location}`);

      log('info', 'Querying SerpAPI...');
      let leads = await searchSerpAPI(`"${industry}" business "${location}" "${title}"`, parseInt(max), log);
      log('ok', `Found ${leads.length} raw results`);

      leads = leads.filter(l => !SKIP_DOMAINS.some(s => l.url.includes(s)));
      log('ok', `${leads.length} results after filtering directories/social`);

      leads = deduplicate(leads);
      log('ok', `${leads.length} unique domains`);

      send('progress', { pct: 30, label: 'Enriching with Hunter...' });

      for (let i = 0; i < leads.length; i++) {
        const lead = leads[i];
        log('info', `[${i+1}/${leads.length}] Enriching ${lead.url}...`);
        const enriched = await enrichWithHunter(lead.url, title);
        if (enriched) {
          Object.assign(lead, enriched);
          lead.source = [...(lead.source || []), 'hunter'];
          log('ok', `✓ ${lead.url} → ${enriched.email}`);
        }
        send('progress', { pct: 30 + Math.round((i+1)/leads.length * 50), label: `Enriching ${i+1}/${leads.length}...` });
        await delay(1200);
      }

      send('progress', { pct: 85, label: 'Scoring & deduplicating...' });

      leads = leads.map(l => ({
        id:      Math.random().toString(36).slice(2,8),
        company: l.company || 'Unknown',
        url:     l.url || '',
        contact: l.contact || '—',
        email:   l.email || '—',
        title:   l.title || '—',
        type:    detectType(l),
        source:  l.source || ['google'],
        score:   scoreLead(l),
      }));

      const before = leads.length;
      leads = leads.filter(l => l.score >= parseInt(minscore));
      leads.sort((a, b) => b.score - a.score);

      send('progress', { pct: 100, label: 'Done' });
      log('ok', `Complete — ${leads.length} leads loaded, ${before - leads.length} filtered below ${minscore}% threshold`);

      send('results', { leads });
    });
    await run();
  } catch (err) {
    log('err', `Fatal error: ${err.message}`);
  }

  res.end();
});

// CSV export
app.post('/api/export/csv', requireAuth, requireRole('admin', 'manager'), async (req, res) => {
  const { leads } = req.body;
  if (!leads?.length) return res.status(400).json({ error: 'No leads' });

  const timestamp = new Date().toISOString().replace(/[:.]/g,'-').slice(0,19);
  const filename  = `leads-${timestamp}.csv`;
  const filepath  = path.join(__dirname, filename);

  const writer = createObjectCsvWriter({
    path: filepath,
    header: [
      { id: 'company', title: 'Company'  },
      { id: 'url',     title: 'Website'  },
      { id: 'contact', title: 'Contact'  },
      { id: 'email',   title: 'Email'    },
      { id: 'title',   title: 'Title'    },
      { id: 'type',    title: 'Type'     },
      { id: 'source',  title: 'Sources'  },
      { id: 'score',   title: 'Score'    },
    ]
  });

  await writer.writeRecords(leads.map(l => ({
    ...l,
    source: Array.isArray(l.source) ? l.source.join('+') : l.source,
  })));

  res.download(filepath, filename, () => fs.unlinkSync(filepath));
});

// LinkedIn comment posting endpoint — called by n8n on approval
app.post('/api/post-comment', requireAuth, requireRole('admin', 'manager'), async (req, res) => {
  const { postUrl, comment: rawComment, authorName } = req.body;

  if (!postUrl || !rawComment) {
    return res.status(400).json({ error: 'Missing postUrl or comment' });
  }

  let mainComment = rawComment;
  let firstCommentUrl = null;
  if (rawComment.startsWith('POST: ')) {
    const parts = rawComment.split('\nFIRST_COMMENT: ');
    mainComment = parts[0].replace(/^POST: /, '').trim();
    firstCommentUrl = parts[1]?.trim() || null;
  }

  try {
    const puppeteer = require('puppeteer-extra');
    const StealthPlugin = require('puppeteer-extra-plugin-stealth');
    const db = require('./dbClient');

    puppeteer.use(StealthPlugin());

    const sessionData = process.env.LINKEDIN_SESSION;
    if (!sessionData) {
      return res.status(500).json({ error: 'No LinkedIn session found' });
    }
    const cookies = JSON.parse(Buffer.from(sessionData, 'base64').toString('utf8'));

    const browser = await puppeteer.launch({
      headless: true,
      args: ['--no-sandbox', '--disable-setuid-sandbox']
    });

    const page = await browser.newPage();
    await page.setViewport({ width: 1280, height: 800 });
    await page.setCookie(...cookies);

    await page.goto(postUrl, { waitUntil: 'domcontentloaded', timeout: 60000 });
    await new Promise(r => setTimeout(r, 3000 + Math.random() * 2000));

    const commentBtn = await page.$('.comment-button') ||
                       await page.$('[aria-label="Comment"]') ||
                       await page.$('.comments-comment-box__text-editor');

    if (!commentBtn) {
      await browser.close();
      return res.status(500).json({ error: 'Comment button not found' });
    }

    await commentBtn.click();
    await new Promise(r => setTimeout(r, 1500 + Math.random() * 1000));

    const commentBox = await page.$('.comments-comment-box__text-editor') ||
                       await page.$('[contenteditable="true"]');

    if (!commentBox) {
      await browser.close();
      return res.status(500).json({ error: 'Comment box not found' });
    }

    await commentBox.click();
    await new Promise(r => setTimeout(r, 500));

    for (const char of mainComment) {
      await commentBox.type(char, { delay: Math.floor(Math.random() * 80) + 30 });
    }

    await new Promise(r => setTimeout(r, 1000 + Math.random() * 1000));

    const submitBtn = await page.$('.comments-comment-box__submit-button') ||
                      await page.$('button[type="submit"]');

    if (submitBtn) {
      await submitBtn.click();
      await new Promise(r => setTimeout(r, 3000));
    }

    if (firstCommentUrl) {
      const replyPosted = await page.evaluate((commentStart) => {
        const items = document.querySelectorAll('.comments-comment-item');
        for (const item of items) {
          const textEl = item.querySelector(
            '.comments-comment-item__main-content, ' +
            '.comments-comment-texteditor, ' +
            '.feed-shared-update-v2__description'
          );
          if (textEl?.innerText?.includes(commentStart)) {
            const replyBtn = item.querySelector(
              'button[aria-label*="Reply"], ' +
              '.comments-comment-action--reply button, ' +
              '.comments-comment-social-bar__reply-action-button'
            );
            if (replyBtn) { replyBtn.click(); return true; }
          }
        }
        return false;
      }, mainComment.slice(0, 25));

      if (replyPosted) {
        await new Promise(r => setTimeout(r, 1500 + Math.random() * 1000));

        const replyBox = await page.$('.comments-comment-box--is-comment-reply [contenteditable="true"]') ||
                         await page.$('.ql-editor[contenteditable="true"]');

        if (replyBox) {
          await replyBox.click();
          await new Promise(r => setTimeout(r, 400));
          for (const char of firstCommentUrl) {
            await replyBox.type(char, { delay: Math.floor(Math.random() * 60) + 20 });
          }
          await new Promise(r => setTimeout(r, 800));

          const replySubmit = await page.$('.comments-comment-box--is-comment-reply .comments-comment-box__submit-button') ||
                              await page.$('.comments-comment-box__submit-button:last-of-type');

          if (replySubmit) {
            await replySubmit.click();
            await new Promise(r => setTimeout(r, 2000));
            console.log(`✓ First reply posted: ${firstCommentUrl}`);
          }
        }
      } else {
        console.warn('[post-comment] Could not find comment to reply to — skipping first reply');
      }
    }

    await db.logAgentAction(
      'linkedin_agent',
      'post_comment',
      null,
      postUrl,
      { comment: mainComment, firstCommentUrl, authorName },
      'success'
    );

    await browser.close();

    console.log(`✓ Comment posted on: ${postUrl}`);
    res.json({ success: true, postUrl, comment: mainComment, firstCommentUrl });

  } catch (err) {
    console.error('Error posting comment:', err.message);
    res.status(500).json({ error: err.message });
  }
});

app.get(['/dashboard', '/dashboard/warm'], requireAuth, requireRole('admin', 'manager', 'viewer', 'client'), (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'dashboard.html'));
});

// Sketch mockup preview
app.get('/preview', (req, res) => {
  res.redirect('/client/preview');
});

app.get('/mockups', (req, res) => {
  const mockupsDir = path.join(__dirname, 'mockups');
  let files = [];

  try {
    files = fs.readdirSync(mockupsDir)
      .filter(file => file.endsWith('.html'))
      .map(file => {
        const filepath = path.join(mockupsDir, file);
        return { file, mtime: fs.statSync(filepath).mtimeMs };
      })
      .sort((a, b) => b.mtime - a.mtime);
  } catch (err) {
    console.error('[preview] Failed to read mockups:', err.message);
  }

  if (files.length === 1) {
    return res.redirect(`/preview/${encodeURIComponent(files[0].file)}`);
  }

  const rows = files.map(item => `
    <a class="mockup" href="/preview/${encodeURIComponent(item.file)}">
      <span>${item.file.replace(/-/g, ' ').replace(/\.html$/, '')}</span>
      <small>${new Date(item.mtime).toLocaleString()}</small>
    </a>
  `).join('');

  res.send(`<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Pulseforge Preview</title>
<style>
* { box-sizing: border-box; }
body { margin: 0; min-height: 100vh; background: #050711; color: #edf2ff; font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; display: flex; align-items: center; justify-content: center; padding: 24px; }
.wrap { width: min(760px, 100%); }
h1 { margin: 0 0 8px; font-size: clamp(2rem, 5vw, 4rem); line-height: 1; }
p { color: #8b96b5; margin: 0 0 22px; }
.mockups { display: grid; gap: 10px; }
.mockup { display: flex; justify-content: space-between; gap: 16px; padding: 16px; border: 1px solid rgba(139, 92, 246, 0.28); border-radius: 8px; background: rgba(255,255,255,0.04); color: #edf2ff; text-decoration: none; }
.mockup:hover { border-color: rgba(139, 92, 246, 0.7); background: rgba(139, 92, 246, 0.09); }
small { color: #8b96b5; white-space: nowrap; }
.empty { border: 1px solid rgba(139, 92, 246, 0.28); border-radius: 8px; padding: 18px; color: #8b96b5; background: rgba(255,255,255,0.04); }
</style>
</head>
<body>
<main class="wrap">
  <h1>Mockup Preview</h1>
  <p>${files.length ? 'Choose a generated mockup to preview.' : 'No generated mockups were found yet.'}</p>
  <div class="mockups">${rows || '<div class="empty">Run Sketch to generate a mockup, then refresh this page.</div>'}</div>
</main>
</body>
</html>`);
});

app.get('/preview/:filename', (req, res) => {
  const { filename } = req.params;
  const filepath = path.join(__dirname, 'mockups', filename);
  if (fs.existsSync(filepath)) {
    res.sendFile(filepath);
  } else {
    res.status(404).send('Mockup not found');
  }
});
// ── SEARCH ────────────────────────────────────────────────────────────
async function searchSerpAPI(query, numResults, log) {
  if (!SERPAPI_KEY) {
    log('warn', 'SerpAPI key not set — no results');
    return [];
  }

  const results = [];
  const pages   = Math.min(Math.ceil(numResults / 10), 3);

  for (let page = 0; page < pages; page++) {
    try {
      assertResearchProviderAllowed('serpapi');
      const res = await axios.get('https://serpapi.com/search', {
        params: { api_key: SERPAPI_KEY, q: query, num: 10, start: page * 10, engine: 'google' }
      });
      const items = res.data.organic_results || [];
      for (const item of items) {
        results.push({
          company: item.title.split('|')[0].split('-')[0].trim(),
          url:     extractDomain(item.link),
          snippet: item.snippet || '',
          source:  ['google'],
        });
      }
    } catch (err) {
      rethrowResearchProviderControl(err);
      log('err', `SerpAPI error: ${err.response?.data?.error || err.message}`);
      break;
    }
  }

  return results;
}

// ── ENRICH ────────────────────────────────────────────────────────────
async function enrichWithHunter(domain, titleFilter) {
  if (!HUNTER_KEY) return null;

  try {
    assertResearchProviderAllowed('hunter');
    const res = await axios.get('https://api.hunter.io/v2/domain-search', {
      params: { domain, api_key: HUNTER_KEY, limit: 5, type: 'personal' }
    });

    const emails = res.data?.data?.emails || [];
    if (!emails.length) return null;

    const tf    = (titleFilter || '').toLowerCase();
    const match = emails.find(e => e.position?.toLowerCase().includes(tf)) || emails[0];

    return {
      contact: `${match.first_name || ''} ${match.last_name || ''}`.trim(),
      email:   match.value || null,
      title:   match.position || null,
    };
  } catch (err) {
    rethrowResearchProviderControl(err);
    return null;
  }
}

// ── HELPERS ───────────────────────────────────────────────────────────
function scoreLead(lead) {
  let score = 0;
  if (lead.email && lead.email !== '—')     score += 35;
  if (lead.contact && lead.contact !== '—') score += 20;
  if (lead.title && lead.title !== '—')     score += 15;
  if (lead.url)                             score += 15;
  if (lead.source?.includes('hunter'))      score += 15;
  return Math.min(score, 100);
}

function deduplicate(leads) {
  const seen = new Set();
  return leads.filter(l => {
    if (seen.has(l.url)) return false;
    seen.add(l.url);
    return true;
  });
}

function detectType(lead) {
  const techKeywords = ['saas','software','app','tech','io','platform','ai','cloud','data'];
  const d = (lead.url + lead.company + (lead.snippet || '')).toLowerCase();
  return techKeywords.some(k => d.includes(k)) ? 'tech' : 'smb';
}

function extractDomain(url) {
  try { return new URL(url).hostname.replace('www.', ''); }
  catch { return url; }
}

function delay(ms) { return new Promise(r => setTimeout(r, ms)); }

// ── START ─────────────────────────────────────────────────────────────
async function ensureAgentActionsTable() {
  if (process.env.PF_PREPARED_RUNTIME_SCHEMA === '1') {
    await require('./utils/preparedRuntimeSchema').requireColumns(pool, 'agent_actions', [
      'id', 'created_by', 'action_type', 'title', 'description', 'payload',
      'status', 'executed_at', 'result', 'created_at',
    ]);
    return;
  }
  return require('./utils/agentActionsSchema').ensureAgentActionsTable(pool);
}

try {
  app.listen(PORT, '0.0.0.0', async () => {
    await ensureAgentActionsTable(pool).catch(e => console.error('[startup] agent_actions table error:', e.message));
    await applyLaEndeavorsWorkspaceCorrection(pool)
      .then(result => {
        if (result && result.changed) {
          console.log('[startup] LA Endeavors Growth Workspace corrected for prospecting-only validation.');
        }
      })
      .catch(e => console.error('[startup] LA Endeavors workspace correction error:', e.message));
    // Tenant-21 research-only Scout is independently gated by
    // SCOUT_LEVI_RESEARCH_ONLY_ENABLED. It must keep its weekly clock even
    // when PF_DISABLE_BACKGROUND_WORKERS=1 leaves Signal/Mira/outbound off.
    startLeviScoutWeeklyClock({
      run: ({ cycleId, now, env }) => require('./services/leviScoutProductionRunner').runLeviScoutProductionCycle({
        db: pool, env, now, cycleId,
      }),
    })
      .then(result => {
        if (!result || !result.started) return;
        if (result.armed) {
          console.log('[startup] Levi Scout weekly research clock started (independent of background workers).');
        } else {
          console.log('[startup] Levi Scout weekly research clock scheduled (research-only flag off; independent of background workers).');
        }
      })
      .catch(e => console.error('[startup] Levi Scout weekly clock error:', e.message));
    // MAX-P0-006: Tenant 10 research objective worker. Default-off (MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED + objective flags); independent of
    // PF_DISABLE_BACKGROUND_WORKERS like the Levi clock; tenant '10', concurrency one; never reads or starts other workers.
    try {
      const w = require('./services/maxReliability/researchObjectiveWorker').startResearchObjectiveWorker({ pool });
      if (w.started) console.log('[startup] Tenant 10 research objective worker started.');
    } catch (e) { console.error('[startup] research objective worker error:', e.message); }
    console.log(`\n🔷 Pulseforge Lead Engine Server`);
    console.log(`─────────────────────────────────`);
    console.log(`   http://localhost:${PORT}`);
    console.log(`   SerpAPI : ${SERPAPI_KEY ? '✓' : '✗ not set'}`);
    console.log(`   Hunter  : ${HUNTER_KEY  ? '✓' : '✗ not set'}`);
    console.log(`─────────────────────────────────\n`);
  });
} catch (err) {
  console.error('LISTEN FAILED:', err);
  throw err;
}
