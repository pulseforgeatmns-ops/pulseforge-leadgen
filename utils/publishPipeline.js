'use strict';

const axios = require('axios');
const fs    = require('fs');
const path  = require('path');
const pool  = require('../db');

const GBP_BASE      = 'https://mybusiness.googleapis.com/v4';
const ACCT_MGMT_BASE = 'https://mybusinessaccountmanagement.googleapis.com/v1';
const BIZ_INFO_BASE  = 'https://mybusinessbusinessinformation.googleapis.com/v1';

function publishSuccess(platform, partial = {}) {
  return {
    success: true,
    externalPlatform: platform,
    externalAccountId: partial.externalAccountId ?? null,
    externalPostId: partial.externalPostId ?? null,
    externalUrl: partial.externalUrl ?? null,
    raw: partial.raw && typeof partial.raw === 'object' ? partial.raw : {},
  };
}

function publishFailure(platform, partial = {}) {
  return {
    success: false,
    externalPlatform: platform,
    errorCode: partial.errorCode || 'publish_failed',
    errorMessage: partial.errorMessage || partial.message || 'publish_failed',
    retryable: partial.retryable !== false,
    raw: partial.raw && typeof partial.raw === 'object' ? partial.raw : {},
  };
}

// ── SHARED HELPERS ────────────────────────────────────────────────────────────

let pendingCommentPublishSchemaPromise;

function ensurePendingCommentPublishSchema() {
  if (require('./runtimeSchema').managedSchema()) return Promise.resolve();
  if (!pendingCommentPublishSchemaPromise) {
    const action = process.env.PF_PREPARED_RUNTIME_SCHEMA === '1'
      ? require('./preparedRuntimeSchema').requireColumns(pool,
        'pending_comments', ['posted_at'])
      : pool.query(`ALTER TABLE pending_comments
          ADD COLUMN IF NOT EXISTS posted_at TIMESTAMPTZ`);
    pendingCommentPublishSchemaPromise = action.catch(err => {
      pendingCommentPublishSchemaPromise = null;
      throw err;
    });
  }
  return pendingCommentPublishSchemaPromise;
}

async function updateStatus(id, status) {
  await ensurePendingCommentPublishSchema();
  await pool.query(`
    UPDATE pending_comments
    SET status = $1,
        posted_at = CASE
          WHEN $1 = 'posted' THEN COALESCE(posted_at, NOW())
          ELSE posted_at
        END
    WHERE id = $2
  `, [status, id]);
}

async function logResult(channel, action, item, status, details) {
  try {
    await pool.query(
      `INSERT INTO agent_log (agent_name, action, payload, status, ran_at, client_id)
       VALUES ($1, $2, $3, $4, NOW(), $5)`,
      ['paige', action, JSON.stringify({ id: item.id, channel, ...details }), status, item.client_id || 1]
    );
  } catch (_) {}
}

function parseComment(raw) {
  if (!raw || !raw.startsWith('POST: ')) return { main: raw || '', firstUrl: null };
  const parts = raw.split('\nFIRST_COMMENT: ');
  return {
    main:     parts[0].replace(/^POST: /, '').trim(),
    firstUrl: parts[1]?.trim() || null,
  };
}

async function savePostAnalytics(item, platformPostId = null) {
  try {
    const companyRes = await pool.query(
      'SELECT id FROM companies WHERE LOWER(TRIM(name)) = LOWER(TRIM($1)) AND client_id = $2 LIMIT 1',
      [item.author_name, item.client_id || 1]
    );
    const companyId  = companyRes.rows[0]?.id || null;
    const contentType = item.post_content?.split('·').pop()?.trim().toLowerCase() || null;
    const now = new Date();
    await pool.query(`
      INSERT INTO post_analytics
        (pending_id, company_id, channel, content_type, post_text, platform_post_id,
         published_at, post_day_of_week, post_hour, client_id)
      VALUES ($1,$2,$3,$4,$5,$6,NOW(),$7,$8,$9)
      ON CONFLICT (pending_id) DO NOTHING
    `, [
      item.id, companyId, item.channel, contentType,
      (item.comment || '').slice(0, 2000), platformPostId,
      now.getDay(), now.getHours(), item.client_id || 1,
    ]);
  } catch (err) {
    console.error('[Analytics] savePostAnalytics failed:', err.message);
  }
}

// ── 1. GOOGLE BUSINESS PROFILE ────────────────────────────────────────────────

async function getGoogleAccessToken() {
  const res = await axios.post('https://oauth2.googleapis.com/token', {
    client_id:     process.env.GOOGLE_CLIENT_ID,
    client_secret: process.env.GOOGLE_CLIENT_SECRET,
    refresh_token: process.env.GOOGLE_REFRESH_TOKEN,
    grant_type:    'refresh_token',
  });
  return res.data.access_token;
}

async function resolveGBPLocation(token) {
  if (process.env.GBP_ACCOUNT_ID && process.env.GBP_LOCATION_ID) {
    return `accounts/${process.env.GBP_ACCOUNT_ID}/locations/${process.env.GBP_LOCATION_ID}`;
  }
  // New account management API (v4 accounts endpoint is deprecated)
  const acctRes = await axios.get(`${ACCT_MGMT_BASE}/accounts`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  const account = acctRes.data.accounts?.[0];
  if (!account) throw new Error('No GBP accounts accessible');
  // account.name is "accounts/123456789" — extract numeric ID for the v1 locations URL
  const accountId = account.name.split('/')[1];

  // New business information API (v4 locations endpoint is deprecated)
  const locsRes = await axios.get(`${BIZ_INFO_BASE}/accounts/${accountId}/locations`, {
    headers: { Authorization: `Bearer ${token}` },
    params: { readMask: 'name' },
  });
  const loc = locsRes.data.locations?.[0];
  if (!loc) throw new Error('No GBP locations found');
  // loc.name is "locations/987654321" — build full v4 path for local posts
  const locationId = loc.name.split('/')[1];
  console.log('[GBP Publisher] Using account:', accountId, 'location:', locationId);
  return `accounts/${accountId}/locations/${locationId}`;
}

async function publishToGoogleBusiness(item) {
  const needed = ['GOOGLE_CLIENT_ID', 'GOOGLE_CLIENT_SECRET', 'GOOGLE_REFRESH_TOKEN'];
  const missing = needed.filter(k => !process.env[k]);
  if (missing.length > 0) {
    console.warn('[GBP Publisher] Missing credentials:', missing, '— skipping');
    return publishFailure('google_business', {
      errorCode: 'credentials_missing',
      errorMessage: `missing:${missing.join(',')}`,
      retryable: false,
      raw: { missing },
    });
  }
  try {
    const token    = await getGoogleAccessToken();
    const location = await resolveGBPLocation(token);
    const text     = (item.comment || '').trim();

    const gbpRes = await axios.post(
      `${GBP_BASE}/${location}/localPosts`,
      { languageCode: 'en-US', summary: text, topicType: 'STANDARD' },
      { headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' } }
    );

    const platformPostId = gbpRes.data?.name || null;
    await updateStatus(item.id, 'posted');
    await savePostAnalytics(item, platformPostId);
    await logResult('google_business', 'publish_post', item, 'success', { location, chars: text.length });
    console.log(`[GBP Publisher] Posted to ${location}`);
    return publishSuccess('google_business', {
      externalAccountId: location,
      externalPostId: platformPostId,
      raw: { location, chars: text.length },
    });
  } catch (err) {
    console.error('[GBP Publisher] Failed:', err.response?.data || err.message);
    await logResult('google_business', 'publish_post', item, 'failed', { error: err.message });
    return publishFailure('google_business', {
      errorMessage: err.message,
      raw: { response: err.response?.data || null },
    });
  }
}

// ── 2. FACEBOOK PAGE (GRAPH API) ──────────────────────────────────────────────

async function publishToFacebookPage(item) {
  const pageId    = process.env.FACEBOOK_PAGE_ID;
  const pageToken = process.env.FACEBOOK_PAGE_ACCESS_TOKEN;
  if (!pageId || !pageToken) {
    console.warn('[FB Page Publisher] FACEBOOK_PAGE_ID or FACEBOOK_PAGE_ACCESS_TOKEN not set — skipping');
    return publishFailure('facebook_page', {
      errorCode: 'credentials_missing',
      errorMessage: 'FACEBOOK_PAGE_ID or FACEBOOK_PAGE_ACCESS_TOKEN not set',
      retryable: false,
    });
  }
  try {
    const text = (item.comment || '').trim();
    const fbRes = await axios.post(`https://graph.facebook.com/${pageId}/feed`, null, {
      params: { message: text, access_token: pageToken },
    });
    const platformPostId = fbRes.data?.id || null;
    await updateStatus(item.id, 'posted');
    await savePostAnalytics(item, platformPostId);
    await logResult('facebook_page', 'publish_post', item, 'success', { pageId, chars: text.length });
    console.log(`[FB Page Publisher] Posted to page ${pageId}`);
    return publishSuccess('facebook_page', {
      externalAccountId: pageId,
      externalPostId: platformPostId,
      externalUrl: platformPostId ? `https://www.facebook.com/${platformPostId}` : null,
      raw: { pageId, chars: text.length },
    });
  } catch (err) {
    console.error('[FB Page Publisher] Failed:', err.response?.data || err.message);
    await logResult('facebook_page', 'publish_post', item, 'failed', { error: err.message });
    return publishFailure('facebook_page', {
      errorMessage: err.message,
      raw: { response: err.response?.data || null },
    });
  }
}

// ── 3. FAYE (FACEBOOK COMMENT VIA PUPPETEER) ─────────────────────────────────

function loadFacebookCookies() {
  if (process.env.FACEBOOK_SESSION) {
    return JSON.parse(Buffer.from(process.env.FACEBOOK_SESSION, 'base64').toString('utf8'));
  }
  const sessionFile = path.join(__dirname, '..', 'facebook_session.json');
  if (fs.existsSync(sessionFile)) {
    return JSON.parse(fs.readFileSync(sessionFile, 'utf8'));
  }
  return null;
}

async function publishFayeComment(item) {
  if (!item.post_url) {
    console.warn('[Faye Publisher] No post_url on item — skipping');
    return;
  }
  const cookies = loadFacebookCookies();
  if (!cookies) {
    console.warn('[Faye Publisher] No Facebook session found (FACEBOOK_SESSION env or facebook_session.json) — skipping');
    await logResult('facebook', 'post_comment', item, 'failed', { error: 'no_session' });
    return;
  }

  let browser;
  try {
    const puppeteer     = require('puppeteer-extra');
    const StealthPlugin = require('puppeteer-extra-plugin-stealth');
    puppeteer.use(StealthPlugin());

    browser = await puppeteer.launch({ headless: true, args: ['--no-sandbox', '--disable-setuid-sandbox'] });
    const page = await browser.newPage();
    await page.setViewport({ width: 1280, height: 800 });
    await page.setCookie(...cookies);

    await page.goto(item.post_url, { waitUntil: 'domcontentloaded', timeout: 60000 });
    await new Promise(r => setTimeout(r, 3000 + Math.random() * 2000));

    if (page.url().includes('login')) {
      console.warn('[Faye Publisher] Facebook session expired');
      await updateStatus(item.id, 'session_expired');
      await logResult('facebook', 'post_comment', item, 'failed', { error: 'session_expired' });
      return;
    }

    // Click the comment trigger
    const trigger = await page.$('[data-testid="UFI2CommentLink/root"]') ||
                    await page.$('[aria-label="Leave a comment"]') ||
                    await page.$('[aria-label="Comment"]');
    if (trigger) {
      await trigger.click();
      await new Promise(r => setTimeout(r, 1500 + Math.random() * 1000));
    }

    // Find the editable comment box
    const commentBox = await page.$('[aria-label="Write a comment…"]') ||
                       await page.$('[contenteditable="true"][role="textbox"]');
    if (!commentBox) {
      console.warn('[Faye Publisher] Comment box not found');
      await updateStatus(item.id, 'error');
      await logResult('facebook', 'post_comment', item, 'failed', { error: 'comment_box_not_found', url: item.post_url });
      return;
    }

    await commentBox.click();
    await new Promise(r => setTimeout(r, 400));
    for (const char of (item.comment || '')) {
      await commentBox.type(char, { delay: Math.floor(Math.random() * 60) + 20 });
    }
    await new Promise(r => setTimeout(r, 800 + Math.random() * 700));
    await page.keyboard.press('Enter');
    await new Promise(r => setTimeout(r, 2500));

    await updateStatus(item.id, 'posted');
    await savePostAnalytics(item, null);
    await logResult('facebook', 'post_comment', item, 'success', { url: item.post_url });
    console.log(`[Faye Publisher] Comment posted on ${item.post_url}`);
  } catch (err) {
    console.error('[Faye Publisher] Error:', err.message);
    await logResult('facebook', 'post_comment', item, 'failed', { error: err.message });
  } finally {
    if (browser) await browser.close().catch(() => {});
  }
}

// ── 4. LINKEDIN (BUFFER API) ──────────────────────────────────────────────────

async function publishToBufferLinkedIn(item, options = {}) {
  const channel = options.channel || item.channel || 'linkedin_page';
  const label = options.label || 'LinkedIn Page';
  const token     = process.env.BUFFER_ACCESS_TOKEN;
  const hasChannelOverride = Object.prototype.hasOwnProperty.call(options, 'channelId');
  const channelId = hasChannelOverride ? options.channelId : process.env.BUFFER_CHANNEL_ID || '69dc4fd9031bfa423cf9941c';
  if (!token) {
    console.warn(`[${label} Publisher] BUFFER_ACCESS_TOKEN not set — skipping`);
    return publishFailure(channel, {
      errorCode: 'credentials_missing',
      errorMessage: 'BUFFER_ACCESS_TOKEN not set',
      retryable: false,
    });
  }
  if (!channelId) {
    console.warn(`[${label} Publisher] Buffer channel ID not set — skipping`);
    return publishFailure(channel, {
      errorCode: 'credentials_missing',
      errorMessage: 'Buffer channel ID not set',
      retryable: false,
    });
  }
  const { main, firstUrl } = parseComment(item.comment || '');
  if (firstUrl) {
    console.log(`[${label} Publisher] First comment URL (manual post needed): ${firstUrl}`);
  }
  const query = `mutation CreatePost {
  createPost(input: {
    text: ${JSON.stringify(main)},
    channelId: ${JSON.stringify(channelId)},
    schedulingType: automatic,
    mode: shareNow
  }) {
    ... on PostActionSuccess {
      post { id text dueAt sentAt sharedNow }
    }
    ... on MutationError {
      message
    }
  }
}`;
  try {
    const res = await axios.post(

      'https://api.buffer.com',
      { query },
      {
        headers: {
          Authorization:  `Bearer ${token}`,
          'Content-Type': 'application/json',
        },
      }
    );
    const gqlErrors = res.data?.errors;
    if (gqlErrors?.length) {
      throw new Error(JSON.stringify(gqlErrors));
    }
    const mutErr = res.data?.data?.createPost?.message;
    if (mutErr) {
      throw new Error(`MutationError: ${mutErr}`);
    }
    const postId = res.data?.data?.createPost?.post?.id;
    const dueAt  = res.data?.data?.createPost?.post?.dueAt;
    const sentAt = res.data?.data?.createPost?.post?.sentAt;
    const sharedNow = res.data?.data?.createPost?.post?.sharedNow;
    await updateStatus(item.id, 'posted');
    await savePostAnalytics(item, postId || null);
    await logResult(channel, 'publish_post', item, 'success', { channelId, postId, dueAt, sentAt, sharedNow });
    console.log(`[${label} Publisher] Sent via Buffer — id: ${postId}, sent: ${sentAt || 'pending'}`);
    return publishSuccess(channel, {
      externalAccountId: channelId,
      externalPostId: postId || null,
      raw: { channelId, postId, dueAt, sentAt, sharedNow },
    });
  } catch (err) {
    console.error(`[${label} Publisher] Failed:`, err.response?.data || err.message);
    await logResult(channel, 'publish_post', item, 'failed', { error: err.message });
    return publishFailure(channel, {
      errorMessage: err.message,
      raw: { response: err.response?.data || null },
    });
  }
}

async function publishToLinkedInPage(item) {
  return publishToBufferLinkedIn(item, {
    channel: 'linkedin_page',
    label: 'LinkedIn Page',
    channelId: process.env.BUFFER_CHANNEL_ID || '69dc4fd9031bfa423cf9941c',
  });
}

async function publishToLinkedInPersonal(item) {
  return publishToBufferLinkedIn(item, {
    channel: 'linkedin_personal',
    label: 'LinkedIn Personal',
    channelId: process.env.BUFFER_LINKEDIN_PERSONAL_ID,
  });
}

// ── 5. LINK (LINKEDIN COMMENT VIA PUPPETEER) ──────────────────────────────────

function loadLinkedInCookies() {
  if (process.env.LINKEDIN_SESSION) {
    return JSON.parse(Buffer.from(process.env.LINKEDIN_SESSION, 'base64').toString('utf8'));
  }
  const sessionFile = path.join(__dirname, '..', 'linkedin_session.json');
  if (fs.existsSync(sessionFile)) {
    return JSON.parse(fs.readFileSync(sessionFile, 'utf8'));
  }
  return null;
}

async function publishLinkComment(item) {
  if (!item.post_url) {
    console.warn('[Link Publisher] No post_url on item — skipping');
    return;
  }
  const cookies = loadLinkedInCookies();
  if (!cookies) {
    console.warn('[Link Publisher] No LinkedIn session found (LINKEDIN_SESSION env or linkedin_session.json) — skipping');
    await logResult('linkedin', 'post_comment', item, 'failed', { error: 'no_session' });
    return;
  }

  const { main: mainComment, firstUrl: firstCommentUrl } = parseComment(item.comment || '');

  let browser;
  try {
    const puppeteer     = require('puppeteer-extra');
    const StealthPlugin = require('puppeteer-extra-plugin-stealth');
    puppeteer.use(StealthPlugin());

    browser = await puppeteer.launch({ headless: true, args: ['--no-sandbox', '--disable-setuid-sandbox'] });
    const page = await browser.newPage();
    await page.setViewport({ width: 1280, height: 800 });
    await page.setCookie(...cookies);

    await page.goto(item.post_url, { waitUntil: 'domcontentloaded', timeout: 60000 });
    await new Promise(r => setTimeout(r, 3000 + Math.random() * 2000));

    if (page.url().includes('/login') || page.url().includes('/checkpoint')) {
      console.warn('[Link Publisher] LinkedIn session expired');
      await updateStatus(item.id, 'session_expired');
      await logResult('linkedin', 'post_comment', item, 'failed', { error: 'session_expired' });
      return;
    }

    // Click comment button to open the box
    const commentBtn = await page.$('.comment-button') ||
                       await page.$('[aria-label="Comment"]') ||
                       await page.$('.comments-comment-box__text-editor');
    if (commentBtn) {
      await commentBtn.click();
      await new Promise(r => setTimeout(r, 1500 + Math.random() * 1000));
    }

    const commentBox = await page.$('.comments-comment-box__text-editor') ||
                       await page.$('[contenteditable="true"]');
    if (!commentBox) {
      console.warn('[Link Publisher] Comment box not found');
      await updateStatus(item.id, 'error');
      await logResult('linkedin', 'post_comment', item, 'failed', { error: 'comment_box_not_found', url: item.post_url });
      return;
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

    // Post first reply URL if delimiter was present
    if (firstCommentUrl) {
      const replyPosted = await page.evaluate((commentStart) => {
        const items = document.querySelectorAll('.comments-comment-item');
        for (const el of items) {
          const textEl = el.querySelector(
            '.comments-comment-item__main-content, ' +
            '.comments-comment-texteditor, ' +
            '.feed-shared-update-v2__description'
          );
          if (textEl?.innerText?.includes(commentStart)) {
            const replyBtn = el.querySelector(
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
            console.log(`[Link Publisher] First reply posted: ${firstCommentUrl}`);
          }
        }
      } else {
        console.warn('[Link Publisher] Could not find posted comment to reply to — skipping first reply');
      }
    }

    await updateStatus(item.id, 'posted');
    await savePostAnalytics(item, null);
    await logResult('linkedin', 'post_comment', item, 'success', { url: item.post_url, firstCommentUrl });
    console.log(`[Link Publisher] Comment posted on ${item.post_url}`);
  } catch (err) {
    console.error('[Link Publisher] Error:', err.message);
    await logResult('linkedin', 'post_comment', item, 'failed', { error: err.message });
  } finally {
    if (browser) await browser.close().catch(() => {});
  }
}

module.exports = {
  publishToGoogleBusiness,
  publishToFacebookPage,
  publishFayeComment,
  publishToLinkedInPage,
  publishToLinkedInPersonal,
  publishLinkComment,
};
