'use strict';

const { test, describe, before } = require('node:test');
const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { createMissionReview } = require('../services/atlasMissionReview');
const { createAdapter, digestSnapshot, OPERATIONS } = require('../services/atlasMeasurementAdapter');
const { createOfflineJournal, fingerprint } = require('../services/atlasPhase1Boundary');

module.exports = ({ getFixture, organicFixture, qualify, write, evidence, guard }) => {
  describe('Stage F offline verification and outcomes', () => {
    const at = '2026-12-11T00:00:00.000Z';
    const target = 'https://example.test/guide';
    const publication = 'https://journal.test';
    const pageUrl = publication + '/resources';
    const grants = new Map();
    const permissions = ['atlas.mission.read','atlas.evidence.read','atlas.measurement.read'];
    const period = (start, end) => ({ start: new Date(start).toISOString(), end: new Date(end).toISOString(),
      timezone: 'UTC', sourceWindowDefinition: 'calendar_days' });
    const current = period('2026-12-06','2026-12-11');
    const prior = period('2026-12-01','2026-12-06');
    const measured = (e, window, value, definitionId) => ({ state: value ? 'measured_nonzero' : 'measured_zero',
      value, unit: 'count', definitionId, period: window, sourceRefs: [e] });
    let reader, admin, scope, store, objective, page, link, visibility, organic, referral, selection;
    let sequence = 0;

    // Only the fixture setup writes. Use the accepted measurement adapter, including
    // Max delegation fingerprints, claim lineage and the immutable result contract.
    async function record(operation, refs, source, facts) {
      const spec = OPERATIONS[operation];
      const id = 'observation_' + ++sequence;
      const snapshot = { ...scope, delegationId: id, authorizedSourceRef: source.sourceUrlOrAuthorizedRef,
        method: 'supplied_offline_snapshot', observedAt: at, recordedAt: at, evidenceRefs: [source], ...facts };
      const delegation = { ...scope, id, runtimeOwner: 'amo', objectiveRef: objective, specialist: spec.specialist,
        capability: 'atlas.offline_measurement', operation, authority: 'observe', inputRefs: [objective, ...refs],
        evidenceRefs: [], constraints: ['source:' + snapshot.authorizedSourceRef, 'snapshot:' + digestSnapshot(snapshot)],
        expectedOutputType: spec.type, requestedBy: 'max', requestedAt: at,
        artifactTarget: { logicalId: id, version: 1 } };
      delegation.idempotencyKey = fingerprint(delegation);
      const adapter = createAdapter({ artifactStore: store, journal: createOfflineJournal(),
        resultStore: { reserve: async (_, key) => ({ key }), complete: async (_, key, result) => result },
        resolveContext: () => ({ ...scope, objectiveRef: objective, principalId: 'max', runtimeOwner: 'amo',
          permissions: ['delegate'], authorizedSourceRefs: [snapshot.authorizedSourceRef],
          authorizedMethods: [snapshot.method], authorizedIndexingSources: [] }),
        resolveEvidence: key => key === source.evidenceId ? source : null });
      const ref = (await adapter.run(scope, delegation, snapshot)).outputRefs[0];
      grants.set(ref.physicalId, { actorId: '42', ref, snapshot, delegation, sourceId: spec.specialist + '_archive',
        publicUrls: [target, publication, pageUrl], attributionMethods: ['last_click'] });
      return ref;
    }
    const resolver = ({ ref }) => grants.get(ref.physicalId);
    function open(records = selection, options = {}) {
      return createMissionReview({ reader, resolveSelection: ({ actorId }) => ({
        ...scope, actorId, objectiveRef: objective, permissions, selection: records }),
        resolveMeasurement: resolver, ...options }).open('manager', scope);
    }
    const load = async (...args) => (await open(...args).load()).groups;

    async function verify(organicPage, subject, observation, overrides = {}, e = evidence()) {
      const url = organicPage ? target : pageUrl;
      const claim = await write('max.external_result_claim', 'max', {
        kind: organicPage ? 'organic_publication' : 'earned_placement', subjectRef: subject, claimedUrl: url,
        reportedAt: at, reporter: 'private@example.test', sourceEvidenceRefs: [e], limitations: [] }, [subject], { evidence: [e] });
      const facts = organicPage
        ? { articleRef: subject, publicationClaimRef: claim, reportedUrl: url, intendedCanonical: target }
        : { qualificationRef: subject, placementClaimRef: claim, claimedSourceUrl: url, intendedTargetUrl: target };
      return record(organicPage ? 'verify_organic_page' : 'verify_earned_link', [subject, claim], e,
        { ...facts, subjectRef: subject, checkProvenance: 'independently_checked', observation,
          claimEvidenceIds: Object.fromEntries(['http','crawl','indexability','source','link','target']
            .map(key => [key, [e.evidenceId]])), ...overrides });
    }

    async function outcome(kind, window, value, change = {}) {
      const e = evidence();
      const subjectRef = kind === 'organic' ? page : link;
      const attributionMethod = 'last_click';
      return record('measure_' + kind + '_outcomes', [subjectRef], e, { kind, subjectRef,
        measuredSubjectRef: subjectRef, canonicalPageOrTarget: target, sourceDefinition: 'sessions',
        sourceCoverage: 'partial', completeness: 'partial', attributionMethod, period: window,
        limitations: ['partial_coverage', 'private@example.test'],
        metrics: { sessions: measured(e, window, value, 'sessions'),
          conversions: [{ definitionId: 'lead', count: measured(e, window, 0, 'lead'),
            attributionMethod, limitations: ['multi_touch'] }],
          commercialOutcomes: [{ kind: 'bookings', value: measured(e, window, 1, 'bookings'),
            confirmationRef: e, attributionMethod, limitations: ['attribution_window'] }] }, ...change });
    }
    before(async () => {
      ({ reader, admin, scope, store, objective } = getFixture());
      const draft = (await organicFixture()).draft.ref;
      page = await verify(true, draft, { httpStatus: 200, crawlerAllowed: true, noindex: false,
        declaredCanonical: target, resolvedUrl: target, indexingEvidence: 'indexed' });
      link = await verify(false, await qualify('earned'), { sourceAvailable: true, linkPresent: true,
        observedSourceUrl: pageUrl, actualTargetUrl: target, relAttributes: ['nofollow','sponsored','ugc'],
        context: 'private@example.test' });
      const e = evidence();
      visibility = await record('observe_search_visibility', [page], e, { pageRef: page, subjectRef: page,
        sourceDefinition: 'observed clicks', queryOrCluster: 'private@example.test', comparabilityKey: 'web',
        period: current, metrics: { clicks: measured(e, current, 0, 'clicks') } });
      organic = await outcome('organic', current, 8);
      referral = await outcome('referral', current, 2);
      const earlier = await outcome('organic', prior, 5);
      selection = { verifications: [page,link], visibility: [visibility], outcomes: [earlier,organic,referral] };
    });

    test('independent page and link observations retain source dates, evidence and immutable versions', async () => {
      const groups = await load();
      const [web, placement] = groups.verifications;
      assert.equal(web.checks.crawlability.verdict, 'confirmed');
      assert.equal(web.checks.accessibility.verdict, 'confirmed');
      assert.equal(web.checks.indexability.verdict, 'confirmed');
      assert.equal(web.checks.indexing.verdict, 'unknown');
      assert.equal(web.resolvedUrl, target);
      assert.equal(web.ref.digest, page.digest);
      assert.equal(web.ref.version, page.version);
      assert.equal(web.snapshotDigest, digestSnapshot(grants.get(page.physicalId).snapshot));
      assert.equal(web.support[0].observedAt, '2026-12-10T00:00:00.000Z');
      assert.equal(web.checks.accessibility.evidenceIds[0], web.support[0].evidenceId);
      assert.equal(placement.publication, publication);
      assert.equal(placement.resolvedUrl, pageUrl);
      assert.equal(placement.targetUrl, target);
      assert.deepEqual(placement.relAttributes, ['nofollow','sponsored','ugc']);
      assert.equal(placement.checks.linkPresence.verdict, 'confirmed');
      assert.equal(groups.visibility[0].clicks.value, 0);
      assert.equal(groups.visibility[0].position.state, 'unknown');
      assert.doesNotMatch(JSON.stringify(groups), /private@|fixture:|ownershipToken|authorizationRef|inputRefs/);
    });

    test('Rex keeps referral and organic traffic separate, with confirmed outcomes and zero conversions', async () => {
      const { outcomes } = await load();
      const [latest, referred, historic] = outcomes;
      assert.equal(latest.sessions.value, 8);
      assert.equal(referred.sessions.value, 2);
      assert.equal(referred.subjectRef.digest, link.digest);
      assert.equal(latest.conversions[0].count.state, 'measured_zero');
      assert.equal(latest.conversions[0].attributionMethod, 'last_click');
      assert.deepEqual(latest.conversions[0].limitations, ['multi touch']);
      assert.equal(latest.commercialOutcomes[0].confirmationId, latest.support[0].evidenceId);
      assert.equal(latest.qualifiedActivity.state, 'unknown');
      assert.equal('value' in latest.qualifiedActivity, false);
      assert.equal(latest.comparison.delta, 3);
      assert.equal(latest.comparison.prior.digest, historic.ref.digest);
      assert.equal(historic.history, 'Historical');
      assert.equal(historic.period.start, prior.start);
      assert.equal(referred.comparison, undefined);
    });

    test('different duration, overlapping windows and different source definitions cannot produce trends', async () => {
      for (const ref of [await outcome('organic', period('2026-12-01','2026-12-05'), 10),
        await outcome('organic', period('2026-12-04','2026-12-09'), 11),
        await outcome('organic', prior, 7, { sourceDefinition: 'different' })]) {
        const model = await load({ verifications: [page], outcomes: [ref, organic] });
        assert.equal(model.outcomes[0].comparison, 'No comparable measurement');
      }
    });

    test('absence, conflicting targets and missing evidence never imply successful placement', async () => {
      const q = await qualify('earned');
      const absent = await verify(false, q, { linkPresent: false, relAttributes: ['nofollow'] });
      const conflict = await verify(false, q, { linkPresent: true, actualTargetUrl: 'https://wrong.test' });
      const unknown = await verify(false, q, { linkPresent: true }, { claimEvidenceIds: {} });
      const { verifications: rows } = await load({ verifications: [absent, conflict, unknown] });
      assert.equal(rows[0].checks.linkPresence.verdict, 'contradicted');
      assert.deepEqual(rows[0].relAttributes, []);
      assert.equal(rows[1].checks.targetCheck.verdict, 'contradicted');
      assert.ok(rows[1].contradictions.includes('wrong_target'));
      assert.equal(rows[1].targetUrl, null);
      assert.equal(rows[2].checks.linkPresence.verdict, 'unknown');
    });

    test('no authority, snapshot, measurement or source version can be supplied by the client', async () => {
      const denied = /atlas_review_unavailable/;
      await assert.rejects(open().load({ permissions, snapshot: {}, actorId: '42' }), denied);
      for (const change of [{tenantId:'11'}, {missionId:'other'}, {version:99}, {digest:link.digest}])
        await assert.rejects(load({ verifications: [{...page,...change}] }), denied);
      await assert.rejects(load({ verifications: [link], outcomes: [organic] }), denied);
      for (const alter of [g => null, g => ({ ...g, actorId: '44' }), g => ({ ...g, ref: link }),
        g => ({ ...g, attributionMethods: [] }), g => ({ ...g, snapshot: { ...g.snapshot, recordedAt: 'forged' } })])
        await assert.rejects(load(selection, { resolveMeasurement: args => alter(resolver(args)) }), denied);
      const restricted = await load(selection, { resolveSelection: () => ({
        ...scope, actorId: '42', permissions: ['atlas.mission.read','atlas.evidence.read'],
        objectiveRef: objective, selection }), resolveMeasurement: () => assert.fail('read restricted evidence') });
      assert.deepEqual(restricted.outcomes, []);
      assert.deepEqual(restricted.verifications, []);
    });

    test('denies altered source authority, unsupported attribution and unavailable provenance', async () => {
      await assert.rejects(load(selection, { resolveMeasurement: undefined }), /unavailable/);
      await assert.rejects(load(selection, { resolveMeasurement: args => {
        const grant = structuredClone(resolver(args));
        grant.delegation.inputRefs[0].version++;
        return grant;
      } }), /unavailable/);
      const ambiguous = await outcome('organic', current, 3, { attributionMethod: 'ambiguous' });
      await assert.rejects(load({ verifications: [page], outcomes: [ambiguous] }), /unavailable/);
      const unsupported = await outcome('organic', current, 3, { completeness: 'unavailable' });
      await assert.rejects(load({ verifications: [page], outcomes: [unsupported] }), /unavailable/);
    });

    test('inferred evidence and conflicting same-date observations cannot support definitive conclusions', async () => {
      const q = await qualify('earned');
      const inferred = await verify(false, q, { linkPresent: true, observedSourceUrl: pageUrl,
        actualTargetUrl: target, relAttributes: ['sponsored'] }, {}, { ...evidence(), classification: 'inferred' });
      const duplicate = await outcome('organic', current, 99);
      const groups = await load({ ...selection, verifications: [page, inferred, link],
        outcomes: [...selection.outcomes, duplicate] });
      const item = groups.verifications.find(row => row.ref.digest === inferred.digest);
      assert.equal(item.support[0].classification, 'inferred');
      assert.equal(item.checks.linkPresence.verdict, 'unknown');
      assert.equal(item.resolvedUrl, null);
      assert.deepEqual(item.relAttributes, []);
      const currentRows = groups.outcomes.filter(row => row.history.startsWith('Same date'));
      assert.equal(currentRows.length, 2);
      assert.ok(currentRows.every(row => !row.comparison?.delta));
    });

    test('mission-embedded browser shows dated Atlas and Rex records without effects or mutations', async () => {
      const rows = async () => (await admin.query('SELECT physical_id, content_digest FROM atlas_artifact_versions ORDER BY physical_id')).rows;
      const original = await rows();
      const browser = await require('puppeteer').launch({ pipe: true, headless: true,
        executablePath: process.env.CHROMIUM_PATH || '/usr/bin/chromium',
        args: ['--no-sandbox','--disable-background-networking'] });
      try {
        const view = await browser.newPage();
        const requests = [];
        await view.setRequestInterception(true);
        view.on('request', r => { requests.push(r.url()); r.abort(); });
        const html = readFileSync(require.resolve('../public/acquisition-missions.html'), 'utf8');
        assert.doesNotMatch(html, /atlas-mission-panel/);
        await view.setContent(html.match(/<section [^>]*id="workspacePanel"[^>]*><\/section>/)[0]);
        await view.addScriptTag({ path: require.resolve('../public/shared/atlas-mission-panel.js') });
        const handle = open();
        await view.exposeFunction('loadReview', (...args) => handle.load(...args));
        const text = await view.evaluate(async scope => {
          const host = document.querySelector('#workspacePanel');
          await AtlasMissionPanel.attach(host, { ...scope, load: window.loadReview }).ready;
          const panel = [...host.querySelectorAll('section')].find(s => s.querySelector('h2')?.textContent.startsWith('Verification'));
          for (const d of panel.querySelectorAll('details')) d.open = true;
          return panel.innerText;
        }, scope);
        for (const phrase of ['Atlas · SEO verification','Rex · Commercial measurements','nofollow, sponsored, ugc',
          'Rex referral outcome','Rex organic outcome','Historical','2026-12-01','Measured zero','last click',
          'multi touch','Change in sessions','Confirmation evidence',page.digest,target,'unknown'])
          assert.ok(text.includes(phrase), phrase);
        assert.doesNotMatch(text, /private@|fixture:|ownershipToken|publish now|send now/i);
        assert.deepEqual(requests, []);
        assert.deepEqual(await rows(), original);
        assert.equal(guard.attempts(), 0);
      } finally { await browser.close(); }
    });
  });
};
