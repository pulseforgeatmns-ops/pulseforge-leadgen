const bcrypt = require('bcryptjs');
const pool = require('../db');

const { USER_ROLES: ROLES, ROLE_CHECK } = require('../utils/userRoles');
const { refreshUsersRoleConstraint, refreshUsersRoleConstraintOnClient } = require('../utils/usersRoleConstraint');
const { bindRequestIdentity } = require('../utils/requestIdentity');
let initPromise;

function isApiRequest(req) {
  return Boolean(
    req.path.startsWith('/api/')
    || req.originalUrl.startsWith('/api/')
    || req.originalUrl.includes('/api/')
    || req.get('accept')?.includes('application/json')
  );
}

async function ensureUsersTable(db = pool, { ownerPreparation = false } = {}) {
  if (require('../utils/runtimeSchema').managedSchema()) {
    await pool.query('UPDATE users SET email_verified = TRUE WHERE email_verified IS NULL');
    return;
  }
  // Load this opt-in boundary only on the prepared-schema path so the
  // release-default auth dependency surface stays byte-for-byte compatible.
  const preparedSchema = process.env.PF_PREPARED_RUNTIME_SCHEMA === '1'
    ? require('../utils/preparedRuntimeSchema') : null;
  if (preparedSchema) {
    await preparedSchema.requireColumns(db, 'users', [
      'id', 'name', 'email', 'password_hash', 'role', 'client_id', 'active',
      'created_at', 'last_login_at', 'phone', 'email_verified',
      'email_verified_at', 'password_change_required',
    ]);
    await preparedSchema.requireConstraint(db, 'users', 'users_role_check');
    // Legacy accounts and a newly bootstrapped admin retain the original
    // reconciliation behavior without granting schema ownership to runtime.
    await db.query('UPDATE users SET email_verified = TRUE WHERE email_verified IS NULL');
    return;
  }
  await db.query(`
    CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      name TEXT NOT NULL,
      email TEXT NOT NULL UNIQUE,
      password_hash TEXT NOT NULL,
      role TEXT NOT NULL CHECK (role in (${ROLE_CHECK})),
      client_id INTEGER,
      active BOOLEAN NOT NULL DEFAULT true,
      created_at TIMESTAMPTZ DEFAULT NOW(),
      last_login_at TIMESTAMPTZ
    )
  `);
  await db.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS client_id INTEGER');
  await db.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS phone TEXT');
  await db.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS email_verified BOOLEAN');
  await db.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS email_verified_at TIMESTAMPTZ');
  await db.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS password_change_required BOOLEAN NOT NULL DEFAULT FALSE');
  await db.query('UPDATE users SET email_verified = TRUE WHERE email_verified IS NULL');
  if (ownerPreparation) await refreshUsersRoleConstraintOnClient(db);
  else await refreshUsersRoleConstraint(db);
}

async function getUserCount() {
  const { rows } = await pool.query('SELECT COUNT(*)::int AS count FROM users');
  return rows[0]?.count || 0;
}

async function initializeAuth() {
  await ensureUsersTable();
  const count = await getUserCount();
  if (count === 0 && process.env.ADMIN_EMAIL && process.env.ADMIN_PASSWORD) {
    const hash = await bcrypt.hash(process.env.ADMIN_PASSWORD, 12);
    await pool.query(`
      INSERT INTO users (name, email, password_hash, role, active, email_verified)
      VALUES ($1, $2, $3, 'admin', true, true)
      ON CONFLICT (email) DO NOTHING
    `, [
      process.env.ADMIN_NAME || 'Pulseforge Admin',
      process.env.ADMIN_EMAIL.toLowerCase().trim(),
      hash,
    ]);
  }
}

function initAuth() {
  if (!initPromise) initPromise = initializeAuth();
  return initPromise;
}

const PASSWORD_CHANGE_PATHS = new Set([
  '/change-password',
  '/api/me/password',
  '/logout',
  '/api/me',
  '/api/v1/admin/impersonation',
  '/api/v1/admin/impersonation/start',
  '/api/v1/admin/impersonation/stop',
  '/api/v1/admin/impersonation/targets',
]);

function requestPath(req) {
  return String(req.path || req.originalUrl || '').split('?')[0];
}

function isPasswordChangeExempt(req) {
  return PASSWORD_CHANGE_PATHS.has(requestPath(req));
}

function passwordChangeRequired(user) {
  return Boolean(user && user.password_change_required);
}

function sendPasswordChangeRequired(req, res) {
  const { FAILURE } = require('../services/pilotOnboarding');
  if (isApiRequest(req)) {
    return res.status(403).json({
      error: FAILURE.PASSWORD_CHANGE_REQUIRED.code,
      message: FAILURE.PASSWORD_CHANGE_REQUIRED.message,
    });
  }
  return res.redirect('/change-password');
}

function requireAuth(req, res, next) {
  if (req.session?.user) {
    req.user = req.session.user;
    bindRequestIdentity(req);
    if (req.session?.impersonation?.active && !req.session.impersonation.effectiveUser) {
      delete req.session.impersonation;
      bindRequestIdentity(req);
    }
    if (passwordChangeRequired(req.user) && !isPasswordChangeExempt(req)) {
      return sendPasswordChangeRequired(req, res);
    }
    return next();
  }

  if (req.session?.authenticated) {
    req.user = { id: null, name: 'Legacy Admin', email: 'legacy@pulseforge.local', role: 'admin' };
    req.session.user = req.user;
    bindRequestIdentity(req);
    return next();
  }

  if (isApiRequest(req)) return res.status(401).json({ error: 'Unauthorized' });
  return res.redirect('/login');
}

function requireRole(...roles) {
  return (req, res, next) => {
    const check = () => {
      if (roles.includes(req.user?.role)) return next();
      if (req.user?.role === 'sales' && !isApiRequest(req)) return res.redirect('/sales');
      if (req.user?.role === 'setter' && !isApiRequest(req)) return res.redirect('/setter');
      if (req.user?.role === 'closer' && !isApiRequest(req)) return res.redirect('/closer');
      if (req.user?.role === 'ao' && !isApiRequest(req)) return res.redirect('/ao');
      if (req.user?.role === 'cleaner' && !isApiRequest(req)) return res.redirect('/portal/anchor');
      if (req.user?.role === 'facility_client' && !isApiRequest(req)) return res.redirect('/portal/anchor');
      if (['admin', 'manager', 'viewer', 'client'].includes(req.user?.role) && !isApiRequest(req)) return res.redirect('/dashboard');
      return res.status(403).json({ error: 'Forbidden' });
    };

    if (req.user) return check();
    return requireAuth(req, res, err => (err ? next(err) : check()));
  };
}

module.exports = {
  ROLES,
  bcrypt,
  ensureUsersTable,
  getUserCount,
  initAuth,
  requireAuth,
  requireRole,
  isPasswordChangeExempt,
  passwordChangeRequired,
  sendPasswordChangeRequired,
};
