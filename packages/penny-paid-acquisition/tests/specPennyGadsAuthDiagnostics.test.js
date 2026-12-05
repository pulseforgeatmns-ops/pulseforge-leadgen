'use strict';

const { describe, it, beforeEach } = require('node:test');
const assert = require('node:assert/strict');

const {
  readGoogleAdsEvidence,
  assessGoogleAdsReadiness,
  READINESS_STATE,
  AUTH_FAILURE_STAGE,
  AUTH_FAILURE_KIND,
  AVAILABILITY,
  sanitizeAuthPublicMessage,
} = require('../index');

function axiosStyleError({ status, data, message, url }) {
  const err = new Error(message || `Request failed with status code ${status}`);
  err.response = { status, data, config: { url } };
  return err;
}

describe('SPEC-PENNY-GADS-001 — Google Ads authentication diagnostics', () => {
  beforeEach(() => {
    process.env.GOOGLE_ADS_CLIENT_ID = 'client-id';
    process.env.GOOGLE_ADS_CLIENT_SECRET = 'client-secret';
    delete process.env.GOOGLE_ADS_DEVELOPER_TOKEN;
  });

  it('classifies OAuth refresh 401 (invalid client) separately from Ads API 401', async () => {
    const oauthHttp = {
      post: async (url) => {
        if (url.includes('oauth2.googleapis.com/token')) {
          throw axiosStyleError({
            status: 401,
            data: { error: 'invalid_client', error_description: 'Unauthorized' },
            url,
          });
        }
        throw new Error('unexpected downstream call');
      },
    };
    const oauthEvidence = await readGoogleAdsEvidence({
      account: { account_id: '4171164743', refresh_token: 'stored-refresh', client_id: 10 },
      http: oauthHttp,
    });
    assert.equal(oauthEvidence.authFailureStage, AUTH_FAILURE_STAGE.OAUTH_TOKEN_REFRESH);
    assert.equal(oauthEvidence.authFailureKind, AUTH_FAILURE_KIND.OAUTH_CLIENT_REJECTED);
    assert.equal(oauthEvidence.readiness.credentialStatus, READINESS_STATE.AUTH_FAILED);
    assert.equal(oauthEvidence.readiness.accountStatus, READINESS_STATE.AUTH_FAILED);

    const adsHttp = {
      post: async (url, body) => {
        if (url.includes('oauth2.googleapis.com/token')) {
          return { data: { access_token: 'access-token-test' } };
        }
        if (url.includes('googleads.googleapis.com') && /FROM customer/i.test(body?.query || '')) {
          throw axiosStyleError({
            status: 401,
            data: { error: { message: 'Request is missing required authentication credential.' } },
            url,
          });
        }
        return { data: { results: [] } };
      },
    };
    const adsEvidence = await readGoogleAdsEvidence({
      account: { account_id: '4171164743', refresh_token: 'stored-refresh', client_id: 10 },
      http: adsHttp,
    });
    assert.equal(adsEvidence.authFailureStage, AUTH_FAILURE_STAGE.GOOGLE_ADS_API);
    assert.equal(adsEvidence.authFailureKind, AUTH_FAILURE_KIND.GOOGLE_ADS_API_UNAUTHORIZED);
    assert.equal(adsEvidence.readiness.credentialStatus, READINESS_STATE.READY);
    assert.equal(adsEvidence.readiness.accountStatus, READINESS_STATE.AUTH_FAILED);
  });

  it('classifies OAuth invalid_grant as refresh rejection', async () => {
    const http = {
      post: async (url) => {
        if (url.includes('oauth2.googleapis.com/token')) {
          throw axiosStyleError({
            status: 400,
            data: { error: 'invalid_grant', error_description: 'Token has been expired or revoked.' },
            url,
          });
        }
        throw new Error('unexpected downstream call');
      },
    };
    const evidence = await readGoogleAdsEvidence({
      account: { account_id: '4171164743', refresh_token: 'stored-refresh', client_id: 10 },
      http,
    });
    assert.equal(evidence.authFailureKind, AUTH_FAILURE_KIND.OAUTH_REFRESH_REJECTED);
    assert.match(evidence.readiness.nextRequiredAction, /Reauthorize Google Ads/i);
  });

  it('classifies Google Ads API 403 permission denial after successful refresh', async () => {
    const http = {
      post: async (url, body) => {
        if (url.includes('oauth2.googleapis.com/token')) {
          return { data: { access_token: 'access-token-test' } };
        }
        if (url.includes('googleads.googleapis.com')) {
          throw axiosStyleError({
            status: 403,
            data: { error: { message: 'User does not have permission to access customer.' } },
            url,
          });
        }
        return { data: { results: [] } };
      },
    };
    const readiness = await assessGoogleAdsReadiness({
      clientId: 10,
      resolveAccounts: () => [{
        id: 'a10',
        client_id: 10,
        platform: 'google_ads',
        account_id: '4171164743',
        refresh_token: 'stored-refresh',
      }],
      http,
    });
    assert.equal(readiness.authFailureKind, AUTH_FAILURE_KIND.GOOGLE_ADS_API_PERMISSION_DENIED);
    assert.equal(readiness.credentialStatus, READINESS_STATE.READY);
    assert.equal(readiness.accountStatus, READINESS_STATE.PERMISSION_DENIED);
  });

  it('redacts secret-like substrings from diagnostic messages', () => {
    const redacted = sanitizeAuthPublicMessage({
      message: 'refresh_token=abc123 access_token=xyz',
    });
    assert.ok(!redacted.includes('abc123'));
    assert.ok(!redacted.includes('xyz'));
    assert.match(redacted, /refresh_token=\[redacted\]/);
  });
});