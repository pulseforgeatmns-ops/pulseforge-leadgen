const express = require('express');
const pool = require('../db');
const { ROLES, bcrypt, initAuth, requireAuth, requireRole } = require('../middleware/auth');

const router = express.Router();
const adminOnly = [requireAuth, requireRole('admin')];

function publicUser(row) {
  return {
    id: row.id,
    name: row.name,
    email: row.email,
    role: row.role,
    client_id: row.client_id,
    client_name: row.client_name,
    active: row.active,
    created_at: row.created_at,
    last_login_at: row.last_login_at,
    password_change_required: Boolean(row.password_change_required),
  };
}

function validateRole(role) {
  return ROLES.includes(role);
}

function normalizeClientId(value) {
  if (value === undefined || value === null || value === '') return null;
  const id = Number.parseInt(value, 10);
  return Number.isInteger(id) && id > 0 ? id : null;
}

async function validateClientId(clientId) {
  if (!clientId) return true;
  const { rowCount } = await pool.query('SELECT 1 FROM clients WHERE id = $1 LIMIT 1', [clientId]);
  return rowCount > 0;
}

router.get('/admin/users', ...adminOnly, (req, res) => {
  res.send(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Pulseforge — Users</title>
<link href="https://fonts.googleapis.com/css2?family=Bebas+Neue&family=JetBrains+Mono:wght@300;400;500&family=DM+Sans:wght@300;400;500;600&display=swap" rel="stylesheet">
<style>
:root { --bg:#040810; --bg1:#070d1a; --purple:#6030b1; --purple-bright:#8b5cf6; --teal:#00d4b4; --green:#00e676; --red:#ff3b5c; --white:#e8f0fe; --gray:#3a4a6a; --gray-light:#6b7fa0; --border:rgba(96,48,177,0.18); }
* { box-sizing:border-box; margin:0; padding:0; }
body { min-height:100vh; background:var(--bg); color:var(--white); font-family:'DM Sans',sans-serif; padding:2rem; }
.top { display:flex; justify-content:space-between; align-items:center; gap:1rem; margin-bottom:1.5rem; }
.title { font-family:'Bebas Neue',sans-serif; font-size:1.7rem; letter-spacing:4px; }
.sub { font-family:'JetBrains Mono',monospace; color:var(--gray-light); font-size:0.62rem; letter-spacing:2px; text-transform:uppercase; margin-top:3px; }
a, button { font-family:'JetBrains Mono',monospace; font-size:0.62rem; letter-spacing:1px; text-transform:uppercase; }
a { color:var(--teal); text-decoration:none; }
.panel { background:var(--bg1); border:1px solid var(--border); border-radius:10px; overflow:hidden; margin-bottom:1rem; }
.form { display:grid; grid-template-columns:1.2fr 1.4fr 1fr 0.8fr 1fr auto; gap:0.75rem; padding:1rem; border-bottom:1px solid var(--border); }
input, select { width:100%; background:rgba(255,255,255,0.04); border:1px solid rgba(255,255,255,0.08); border-radius:6px; padding:0.7rem; color:var(--white); outline:none; }
.password-field { position:relative; }
.password-field input { padding-right:4.6rem; }
.toggle-password { position:absolute; right:0.35rem; top:50%; transform:translateY(-50%); color:var(--gray-light); background:transparent; border-color:rgba(255,255,255,0.08); padding:0.38rem 0.5rem; }
.toggle-password:hover { color:var(--white); border-color:rgba(139,92,246,0.35); }
button { border:1px solid var(--border); color:var(--gray-light); background:transparent; border-radius:5px; padding:0.65rem 0.8rem; cursor:pointer; }
button.primary { background:rgba(96,48,177,0.2); color:var(--purple-bright); border-color:rgba(139,92,246,0.35); }
button.danger { color:var(--red); border-color:rgba(255,59,92,0.25); }
button.good { color:var(--green); border-color:rgba(0,230,118,0.25); }
.modal-backdrop { position:fixed; inset:0; display:none; align-items:center; justify-content:center; padding:1rem; background:rgba(4,8,16,0.72); z-index:20; }
.modal-backdrop.open { display:flex; }
.modal { width:min(420px, 100%); background:var(--bg1); border:1px solid var(--border); border-radius:10px; padding:1rem; box-shadow:0 24px 80px rgba(0,0,0,0.45); }
.modal-title { font-family:'JetBrains Mono',monospace; color:var(--white); font-size:0.72rem; letter-spacing:1.5px; text-transform:uppercase; margin-bottom:0.75rem; }
.modal-field { margin-bottom:0.65rem; }
.modal-field label { display:block; font-family:'JetBrains Mono',monospace; font-size:0.55rem; letter-spacing:1px; text-transform:uppercase; color:var(--gray-light); margin-bottom:0.3rem; }
.modal-field select, .modal-field input[type="text"], .modal-field input[type="email"] { width:100%; }
.modal-check { display:flex; align-items:center; gap:0.5rem; font-size:0.78rem; color:rgba(255,255,255,0.76); margin-top:0.25rem; }
.modal-check input { width:auto; }
.modal-warn { color:var(--gray-light); font-size:0.72rem; line-height:1.4; margin:0.5rem 0 0; padding:0.55rem 0.65rem; border-radius:6px; background:rgba(255,59,92,0.08); border:1px solid rgba(255,59,92,0.18); display:none; }
.modal-warn.show { display:block; }
.modal-actions { display:flex; justify-content:flex-end; gap:0.5rem; margin-top:0.85rem; }
table { width:100%; border-collapse:collapse; }
th { font-family:'JetBrains Mono',monospace; font-size:0.58rem; letter-spacing:1.5px; text-transform:uppercase; color:var(--gray); padding:0.75rem 1rem; text-align:left; border-bottom:1px solid var(--border); }
td { padding:0.75rem 1rem; border-bottom:1px solid rgba(255,255,255,0.04); color:rgba(255,255,255,0.76); }
.actions { display:flex; flex-wrap:wrap; gap:0.4rem; }
.badge { font-family:'JetBrains Mono',monospace; font-size:0.58rem; padding:3px 7px; border-radius:4px; border:1px solid var(--border); color:var(--gray-light); text-transform:uppercase; }
.active { color:var(--green); border-color:rgba(0,230,118,0.25); }
.inactive { color:var(--red); border-color:rgba(255,59,92,0.25); }
.msg { min-height:1.2rem; color:var(--gray-light); font-size:0.78rem; margin-bottom:0.75rem; }
.note { color:var(--gray-light); font-size:0.72rem; line-height:1.45; margin:-0.35rem 0 0.75rem; }
@media (max-width: 900px) { body { padding:1rem; } .form { grid-template-columns:1fr; } table { font-size:0.8rem; } th:nth-child(5), td:nth-child(5) { display:none; } }
</style>
</head>
<body>
<div class="top">
  <div><div class="title">USER MANAGEMENT</div><div class="sub">Admin only · Pulseforge Lead Engine</div></div>
  <a href="/dashboard">Back to dashboard</a>
  <a href="/admin/ao-impersonation" style="margin-left:12px">Act as AO</a>
  <a href="/admin/scout-research-approval" style="margin-left:12px">Scout research approval</a>
</div>
<div class="msg" id="msg"></div>
<div class="note">Use Client for external tenant access. Assign a tenant and a temporary password — the client must choose a new password on first login. Viewer is internal/admin-shared and is not tenant-locked.</div>
<section class="panel">
  <form class="form" id="addForm">
    <input id="name" placeholder="Name" required>
    <input id="email" type="email" placeholder="Email" required>
    <div class="password-field">
      <input id="password" type="password" minlength="8" placeholder="Temporary password" required>
      <button class="toggle-password" type="button" data-toggle-password="password" aria-label="Show password">Show</button>
    </div>
	    <select id="role"><option value="client">Client</option><option value="viewer">Viewer (Internal)</option><option value="ao">AO (Field)</option><option value="setter">Setter</option><option value="closer">Closer</option><option value="sales">Sales</option><option value="manager">Manager</option><option value="admin">Admin</option></select>
    <select id="clientId"><option value="">No client</option></select>
    <button class="primary" type="submit">Add User</button>
  </form>
  <table>
    <thead><tr><th>Name</th><th>Email</th><th>Role</th><th>Client</th><th>Status</th><th>Last Login</th><th>Actions</th></tr></thead>
    <tbody id="rows"><tr><td colspan="7">Loading...</td></tr></tbody>
  </table>
</section>
<div class="modal-backdrop" id="resetModal" aria-hidden="true">
  <form class="modal" id="resetForm">
    <div class="modal-title">Temporary Password</div>
    <div class="password-field">
      <input id="resetPassword" type="password" minlength="8" placeholder="Temporary password" required>
      <button class="toggle-password" type="button" data-toggle-password="resetPassword" aria-label="Show password">Show</button>
    </div>
    <div class="modal-actions">
      <button type="button" id="cancelReset">Cancel</button>
      <button class="primary" type="submit">Reset</button>
    </div>
  </form>
</div>
<div class="modal-backdrop" id="editModal" aria-hidden="true">
  <form class="modal" id="editForm">
    <div class="modal-title">Edit User</div>
    <div class="modal-field">
      <label for="editName">Name</label>
      <input id="editName" type="text" required>
    </div>
    <div class="modal-field">
      <label for="editEmail">Email</label>
      <input id="editEmail" type="email" required>
    </div>
    <div class="modal-field">
      <label for="editRole">Role</label>
      <select id="editRole"></select>
    </div>
    <div class="modal-field">
      <label for="editClientId">Client</label>
      <select id="editClientId"></select>
    </div>
    <div class="modal-field">
      <label class="modal-check"><input id="editActive" type="checkbox"> Active</label>
    </div>
    <div class="modal-warn" id="editAccessWarn">Changing role or client may change this user's access.</div>
    <div class="modal-actions">
      <button type="button" id="cancelEdit">Cancel</button>
      <button class="primary" type="submit">Save Changes</button>
    </div>
  </form>
</div>
<script>
	const roles = ['admin','manager','viewer','client','ao','setter','closer','sales','cleaner','facility_client'];
const msg = document.getElementById('msg');
let resetUserId = null;
let editUser = null;
let clients = [];
function say(text) { msg.textContent = text; setTimeout(() => { if (msg.textContent === text) msg.textContent = ''; }, 3500); }
async function api(path, options = {}) {
  const res = await fetch(path, { credentials:'include', headers:{'Content-Type':'application/json'}, ...options });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || 'Request failed');
  return data;
}
function date(v) { return v ? new Date(v).toLocaleString() : '-'; }
function roleLabel(role) { return role === 'viewer' ? 'viewer (internal)' : role; }
function roleOptions(selected) {
  return roles.map(r => \`<option value="\${r}" \${r === selected ? 'selected' : ''}>\${roleLabel(r)}</option>\`).join('');
}
function clientOptions(selected) {
  return '<option value="">No client</option>' + clients.map(c => \`<option value="\${c.id}" \${Number(c.id) === Number(selected) ? 'selected' : ''}>\${c.name}</option>\`).join('');
}
async function loadClients() {
  const data = await api('/api/clients');
  clients = data.clients || [];
  document.getElementById('clientId').innerHTML = clientOptions('');
}
async function load() {
  const users = await api('/api/users');
  document.getElementById('rows').innerHTML = users.map(u => \`
    <tr>
      <td>\${u.name}</td>
      <td>\${u.email}</td>
      <td><select data-role="\${u.id}">\${roleOptions(u.role)}</select></td>
      <td><select data-client="\${u.id}">\${clientOptions(u.client_id)}</select></td>
      <td><span class="badge \${u.active ? 'active' : 'inactive'}">\${u.active ? 'active' : 'inactive'}</span></td>
      <td>\${date(u.last_login_at)}</td>
      <td><div class="actions">
        <button data-edit="\${u.id}">Edit</button>
        <button class="\${u.active ? 'danger' : 'good'}" data-active="\${u.id}" data-value="\${!u.active}">\${u.active ? 'Deactivate' : 'Reactivate'}</button>
        <button data-reset="\${u.id}">Reset Password</button>
        <button class="danger" data-delete="\${u.id}">Delete</button>
      </div></td>
    </tr>
  \`).join('');
  window.__users = users;
}
function updateEditAccessWarn() {
  if (!editUser) return;
  const roleChanged = document.getElementById('editRole').value !== editUser.role;
  const clientChanged = String(document.getElementById('editClientId').value || '') !== String(editUser.client_id || '');
  document.getElementById('editAccessWarn').classList.toggle('show', roleChanged || clientChanged);
}
function closeEditModal() {
  editUser = null;
  document.getElementById('editForm').reset();
  document.getElementById('editAccessWarn').classList.remove('show');
  document.getElementById('editModal').classList.remove('open');
  document.getElementById('editModal').setAttribute('aria-hidden', 'true');
}
function openEditModal(id) {
  const user = (window.__users || []).find(u => String(u.id) === String(id));
  if (!user) return;
  editUser = { ...user };
  document.getElementById('editName').value = user.name;
  document.getElementById('editEmail').value = user.email;
  document.getElementById('editRole').innerHTML = roleOptions(user.role);
  document.getElementById('editClientId').innerHTML = clientOptions(user.client_id);
  document.getElementById('editActive').checked = Boolean(user.active);
  updateEditAccessWarn();
  document.getElementById('editModal').classList.add('open');
  document.getElementById('editModal').setAttribute('aria-hidden', 'false');
  document.getElementById('editName').focus();
}
document.getElementById('addForm').addEventListener('submit', async e => {
  e.preventDefault();
  try {
    await api('/api/users', {
      method:'POST',
      body:JSON.stringify({
        name: document.getElementById('name').value,
        email: document.getElementById('email').value,
        password: document.getElementById('password').value,
        role: document.getElementById('role').value,
        client_id: document.getElementById('clientId').value
      })
    });
    e.target.reset(); say('User created'); load();
  } catch (err) { say(err.message); }
});
function closeResetModal() {
  resetUserId = null;
  document.getElementById('resetForm').reset();
  document.getElementById('resetPassword').type = 'password';
  document.querySelector('[data-toggle-password="resetPassword"]').textContent = 'Show';
  document.getElementById('resetModal').classList.remove('open');
  document.getElementById('resetModal').setAttribute('aria-hidden', 'true');
}
function openResetModal(id) {
  resetUserId = id;
  document.getElementById('resetModal').classList.add('open');
  document.getElementById('resetModal').setAttribute('aria-hidden', 'false');
  document.getElementById('resetPassword').focus();
}
document.addEventListener('click', e => {
  const button = e.target.closest('[data-toggle-password]');
  if (!button) return;
  const input = document.getElementById(button.dataset.togglePassword);
  if (!input) return;
  const show = input.type === 'password';
  input.type = show ? 'text' : 'password';
  button.textContent = show ? 'Hide' : 'Show';
  button.setAttribute('aria-label', show ? 'Hide password' : 'Show password');
});
document.getElementById('cancelReset').addEventListener('click', closeResetModal);
document.getElementById('resetModal').addEventListener('click', e => { if (e.target.id === 'resetModal') closeResetModal(); });
document.getElementById('resetForm').addEventListener('submit', async e => {
  e.preventDefault();
  if (!resetUserId) return;
  try {
    await api('/api/users/' + resetUserId + '/reset-password', { method:'POST', body:JSON.stringify({ password:document.getElementById('resetPassword').value }) });
    closeResetModal(); say('Password reset');
  } catch (err) { say(err.message); }
});
document.getElementById('cancelEdit').addEventListener('click', closeEditModal);
document.getElementById('editModal').addEventListener('click', e => { if (e.target.id === 'editModal') closeEditModal(); });
document.getElementById('editRole').addEventListener('change', updateEditAccessWarn);
document.getElementById('editClientId').addEventListener('change', updateEditAccessWarn);
document.getElementById('editForm').addEventListener('submit', async e => {
  e.preventDefault();
  if (!editUser) return;
  const payload = {
    name: document.getElementById('editName').value.trim(),
    email: document.getElementById('editEmail').value.trim(),
    role: document.getElementById('editRole').value,
    client_id: document.getElementById('editClientId').value,
    active: document.getElementById('editActive').checked
  };
  if (!payload.name) { say('Name is required'); return; }
  if (!payload.email) { say('Email is required'); return; }
  const roleChanged = payload.role !== editUser.role;
  const clientChanged = String(payload.client_id || '') !== String(editUser.client_id || '');
  if (roleChanged || clientChanged) {
    const ok = confirm("Changing role or client may change this user's access. Continue?");
    if (!ok) return;
  }
  try {
    const updated = await api('/api/users/' + editUser.id, { method:'PATCH', body:JSON.stringify(payload) });
    closeEditModal();
    if (updated.email && updated.email !== editUser.email) {
      say('Email updated. The user should log in with the new email next time.');
    } else {
      say('User updated.');
    }
    load();
  } catch (err) { say(err.message); }
});
document.addEventListener('change', async e => {
  const id = e.target.dataset.role;
  const clientId = e.target.dataset.client;
  if (!id && !clientId) return;
  const targetId = id || clientId;
  const payload = id ? { role:e.target.value } : { client_id:e.target.value };
  try { await api('/api/users/' + targetId, { method:'PATCH', body:JSON.stringify(payload) }); say(id ? 'Role updated' : 'Client updated'); load(); } catch (err) { say(err.message); load(); }
});
document.addEventListener('click', async e => {
  const activeId = e.target.dataset.active;
  const resetId = e.target.dataset.reset;
  const deleteId = e.target.dataset.delete;
  const editId = e.target.dataset.edit;
  try {
    if (editId) openEditModal(editId);
    if (activeId) { await api('/api/users/' + activeId, { method:'PATCH', body:JSON.stringify({ active:e.target.dataset.value === 'true' }) }); say('Status updated'); load(); }
    if (resetId) {
      openResetModal(resetId);
    }
    if (deleteId && confirm('Hard delete this user? Deactivate is safer.')) { await api('/api/users/' + deleteId, { method:'DELETE' }); say('User deleted'); load(); }
  } catch (err) { say(err.message); }
});
loadClients().then(load).catch(err => say(err.message));
</script>
</body>
</html>`);
});

router.get('/api/users', ...adminOnly, async (req, res) => {
  await initAuth();
  const { rows } = await pool.query(`
    SELECT u.id, u.name, u.email, u.role, u.client_id, c.name AS client_name,
      u.active, u.created_at, u.last_login_at, u.password_change_required
    FROM users u
    LEFT JOIN clients c ON c.id = u.client_id
    ORDER BY u.created_at DESC
  `);
  res.json(rows.map(publicUser));
});

router.post('/api/users', ...adminOnly, async (req, res) => {
  await initAuth();
  const { name, email, password, role } = req.body;
  const clientId = normalizeClientId(req.body.client_id);
  if (!name || !email || !password || !validateRole(role)) return res.status(400).json({ error: 'Invalid user' });
  if (String(password).length < 8) return res.status(400).json({ error: 'Password must be at least 8 characters' });
  if (role === 'client' && !clientId) return res.status(400).json({ error: 'Client role requires a client' });
  if (role === 'ao' && !clientId) return res.status(400).json({ error: 'AO role requires a client' });
  if (clientId && !(await validateClientId(clientId))) return res.status(400).json({ error: 'Invalid client' });
  const hash = await bcrypt.hash(password, 12);
  try {
    const { rows } = await pool.query(`
      INSERT INTO users (name, email, password_hash, role, client_id, email_verified, password_change_required)
      VALUES ($1, $2, $3, $4, $5, TRUE, TRUE)
      RETURNING id, name, email, role, client_id, active, created_at, last_login_at, password_change_required
    `, [name.trim(), email.toLowerCase().trim(), hash, role, clientId]);
    res.status(201).json(publicUser(rows[0]));
  } catch (err) {
    if (err.code === '23505') return res.status(409).json({ error: 'Email already exists' });
    throw err;
  }
});

router.patch('/api/users/:id', ...adminOnly, async (req, res) => {
  try {
    await initAuth();
    const id = Number(req.params.id);
    const { rows: existingRows } = await pool.query(
      'SELECT id, name, email, role, client_id, active FROM users WHERE id = $1',
      [id]
    );
    if (!existingRows.length) return res.status(404).json({ error: 'User not found' });
    const existing = existingRows[0];

    const updates = [];
    const values = [];

    if (req.body.name !== undefined) {
      const name = String(req.body.name).trim();
      if (!name) return res.status(400).json({ error: 'Name is required' });
      values.push(name);
      updates.push(`name = $${values.length}`);
    }

    if (req.body.email !== undefined) {
      const email = String(req.body.email).toLowerCase().trim();
      if (!email) return res.status(400).json({ error: 'Email is required' });
      const { rowCount: conflict } = await pool.query(
        'SELECT 1 FROM users WHERE LOWER(email) = $1 AND id <> $2 LIMIT 1',
        [email, id]
      );
      if (conflict) return res.status(409).json({ error: 'That email belongs to another user.' });
      values.push(email);
      updates.push(`email = $${values.length}`);
    }

    const nextRole = req.body.role !== undefined ? req.body.role : existing.role;
    if (req.body.role !== undefined) {
      if (!validateRole(req.body.role)) return res.status(400).json({ error: 'Invalid role' });
      values.push(req.body.role);
      updates.push(`role = $${values.length}`);
    }

    const nextClientId = req.body.client_id !== undefined
      ? normalizeClientId(req.body.client_id)
      : existing.client_id;

    if (req.body.client_id !== undefined) {
      if (nextClientId && !(await validateClientId(nextClientId))) {
        return res.status(400).json({ error: 'Invalid client' });
      }
      values.push(nextClientId);
      updates.push(`client_id = $${values.length}`);
    }

    if (nextRole === 'client' && !nextClientId) {
      return res.status(400).json({ error: 'Client role requires a client' });
    }
    if (nextRole === 'ao' && !nextClientId) {
      return res.status(400).json({ error: 'AO role requires a client' });
    }

    if (req.body.active !== undefined) {
      if (id === req.user.id && req.body.active === false) {
        return res.status(400).json({ error: 'Cannot deactivate your own account' });
      }
      values.push(Boolean(req.body.active));
      updates.push(`active = $${values.length}`);
    }

    if (!updates.length) return res.status(400).json({ error: 'No updates provided' });
    values.push(id);
    const { rows } = await pool.query(`
      UPDATE users SET ${updates.join(', ')}
      WHERE id = $${values.length}
      RETURNING id, name, email, role, client_id, active, created_at, last_login_at, password_change_required
    `, values);
    if (!rows.length) return res.status(404).json({ error: 'User not found' });
    // Authority changes end every existing session of the account (remembered
    // or not); the session guard re-checks any session re-saved in flight.
    const sessions = require('../utils/sessionLifecycle');
    const updated = rows[0];
    if (updated.active !== existing.active || updated.role !== existing.role
      || String(updated.client_id ?? '') !== String(existing.client_id ?? '')) await sessions.revokeUserSessions(
        pool, updated.id, { challengeLifecycle: req.app?.locals?.livingWorkspaceChallengeLifecycle });
    else sessions.forgetUser(updated.id);
    res.json(publicUser(updated));
  } catch (err) {
    if (err.code === '23505') {
      return res.status(409).json({ error: 'That email belongs to another user.' });
    }
    console.error('[users] PATCH error:', err.code, err.message);
    res.status(500).json({ error: err.message || 'Failed to update user' });
  }
});

router.post('/api/users/:id/reset-password', ...adminOnly, async (req, res) => {
  await initAuth();
  const { password } = req.body;
  if (!password || String(password).length < 8) return res.status(400).json({ error: 'Password must be at least 8 characters' });
  const hash = await bcrypt.hash(password, 12);
  const { rowCount } = await pool.query(
    'UPDATE users SET password_hash = $1, password_change_required = TRUE WHERE id = $2',
    [hash, req.params.id]
  );
  if (!rowCount) return res.status(404).json({ error: 'User not found' });
  // A reset password ends every existing session of the account.
  await require('../utils/sessionLifecycle').revokeUserSessions(pool, req.params.id,
    { challengeLifecycle: req.app?.locals?.livingWorkspaceChallengeLifecycle });
  res.json({ success: true });
});

router.delete('/api/users/:id', ...adminOnly, async (req, res) => {
  await initAuth();
  const { rowCount } = await pool.query('DELETE FROM users WHERE id = $1', [req.params.id]);
  if (!rowCount) return res.status(404).json({ error: 'User not found' });
  await require('../utils/sessionLifecycle').revokeUserSessions(pool, req.params.id,
    { challengeLifecycle: req.app?.locals?.livingWorkspaceChallengeLifecycle });
  res.json({ success: true });
});

module.exports = router;
