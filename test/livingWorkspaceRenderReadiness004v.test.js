'use strict';

const {test} = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {spawnSync} = require('node:child_process');
const {createGatewayClient} = require('../services/livingWorkspaceGatewayClient');
const {createGatewayServer} = require('../standalone/living-workspace-authorization-gateway/server');
const {start} = require('../standalone/living-workspace-authorization-gateway/run');
const {createGovernedDraftIssuer} = require('../services/livingWorkspaceGovernedDraftIssuer');
const {createDurableReviewChallengeStore} = require('../services/livingWorkspaceDurableReviewChallengeStore');
const {OPERATIONS} = require('../packages/living-workspace/GovernedDraftIssuerEvidenceContract');

test('004V default-off gateway cannot perform an operation', async () => {
  const disabled = createGatewayClient();
  assert.deepEqual(await disabled.execute(), {ok:false,code:'gateway_disabled'});
  await assert.rejects(start({env:{}}), /gateway_configuration_incomplete/);
});

test('004W Render destination and reachable bind require explicit configuration', async () => {
  const syntheticTls = {key:'synthetic-key',cert:'synthetic-cert',ca:'synthetic-ca'};
  assert.throws(() => createGatewayClient({enabled:true,
    url:'https://gateway-ne5j:10000/v1/governed-draft-operation',
    tls:syntheticTls}), /gateway_configuration_invalid/);
  assert.ok(createGatewayClient({enabled:true,
    url:'https://gateway-ne5j:10000/v1/governed-draft-operation',
    expectedGatewayHost:'gateway-ne5j',tls:syntheticTls}));
  await assert.rejects(start({env:{LW_GATEWAY_ENABLED:'true',
    LW_GATEWAY_BOOTSTRAP_MODULE:'/synthetic/bootstrap.js',
    LW_GATEWAY_BIND_HOST:'0.0.0.0',LW_GATEWAY_BIND_PORT:'10000'},
  load:() => { throw new Error('bootstrap_must_not_load'); }}), /gateway_bind_not_internal/);
});

test('004V missing workload dependencies fail without a privileged fallback', () => {
  assert.throws(() => createGovernedDraftIssuer(), /issuer_boundary_unavailable/);
  assert.throws(() => createDurableReviewChallengeStore(),
    /challenge_store_bounded_pool_required/);
  assert.throws(() => createGatewayServer({enabled:true}),
    /gateway_disabled_or_trust_dependencies_missing/);
});

test('004V startup refusal logs no credential and offers no execution operation', () => {
  const marker = 'synthetic-secret-must-stay-private-004v';
  const child = spawnSync(process.execPath,[path.resolve(__dirname,
    '../standalone/living-workspace-authorization-gateway/run.js')],
  {env:{...process.env,LW_GATEWAY_ENABLED:'true',
    LW_GATEWAY_BOOTSTRAP_MODULE:marker,LW_GATEWAY_BIND_HOST:'0.0.0.0',
    LW_GATEWAY_BIND_PORT:'10000'},encoding:'utf8'});
  assert.notEqual(child.status,0);
  assert.equal(child.stdout.includes(marker)||child.stderr.includes(marker),false);
  assert.match(child.stderr,/governed_draft_gateway_startup_refused/);
  assert.equal([...OPERATIONS].some(name=>/send|outbound|executionapproval/i.test(name)),false);
});
