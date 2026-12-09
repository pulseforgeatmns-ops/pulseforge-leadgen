'use strict';

const assert = require('node:assert/strict');
const { test, describe, afterEach } = require('node:test');

const PAIGE_AGENT_PATH = require.resolve('../paigeAgent');
const PAIGE_EXEC_PATH = require.resolve('../services/paigeSocialContentExecution');
const DB_PATH = require.resolve('../db');
const ANTHROPIC_PATH = require.resolve('../utils/meteredAnthropic');

function loadPaigeAgent({ env = {}, anthropicFactory } = {}) {
  const savedEnv = {};
  for (const key of ['ACTIVE_CLIENT_ID', 'PAIGE_WRITER_MODEL', 'PAIGE_EVALUATOR_MODEL', 'LLM_PROVIDER_PAIGE']) {
    savedEnv[key] = process.env[key];
    if (Object.prototype.hasOwnProperty.call(env, key)) {
      if (env[key] == null) delete process.env[key];
      else process.env[key] = env[key];
    }
  }

  // These tests stub meteredAnthropic; Paige now defaults to Gemini, so pin the legacy provider here.
  process.env.LLM_PROVIDER_PAIGE = 'anthropic';

  delete require.cache[PAIGE_AGENT_PATH];
  delete require.cache[PAIGE_EXEC_PATH];
  delete require.cache[DB_PATH];
  delete require.cache[ANTHROPIC_PATH];

  require.cache[DB_PATH] = {
    id: DB_PATH,
    filename: DB_PATH,
    loaded: true,
    exports: {
      query: async (sql) => {
        const normalized = String(sql).trim();
        if (/SELECT \* FROM clients WHERE id = \$1 AND active = true/i.test(sql)) {
          return { rows: [{
            id: 10,
            name: 'Anchor Cleaning',
            business_name: 'Anchor Cleaning',
            vertical: 'commercial_cleaning',
            city: 'Manchester',
            state: 'NH',
            enabled_agents: ['scout', 'paige'],
          }] };
        }
        if (/FROM clients\s+WHERE id = \$1 AND active = true/i.test(sql)) {
          return { rows: [{ id: 10, name: 'Anchor Cleaning', city: 'Manchester', state: 'NH' }] };
        }
        if (/AS send_count_24h/i.test(sql)) {
          return { rows: [{
            send_count_24h: 10,
            open_count_24h: 7,
            reply_count_24h: 2,
            bounce_count_24h: 0,
            warm_signal_count_24h: 3,
            send_daily_average_previous_7d: 8,
          }] };
        }
        if (/GROUP BY \(ran_at AT TIME ZONE/i.test(sql)) {
          return { rows: [{ activity_date: '2026-07-05', send_count: 10 }] };
        }
        if (/to_regclass\('public\.daily_anchors'\)/i.test(sql)) return { rows: [{ tbl: null }] };
        if (/^(?:INSERT|UPDATE|ALTER|DELETE|CREATE|DROP|DO)\b/i.test(normalized)) {
          throw new Error(`Unexpected write in model-selection test: ${normalized.slice(0, 60)}`);
        }
        return { rows: [] };
      },
    },
  };

  const modelsUsed = { writer: [], evaluator: [] };
  class FakeAnthropic {
    constructor() {
      this.messages = {
        create: async request => {
          const prompt = request.messages?.[0]?.content || '';
          if (/Score this social media post/i.test(prompt)) {
            modelsUsed.evaluator.push(request.model);
            return { content: [{ type: 'text', text: JSON.stringify({
              specificity: 9,
              originality: 9,
              hook_strength: 9,
              total: 27,
              weak_dimension: 'none',
              reason: 'Specific, grounded, and direct.',
            }) }] };
          }
          modelsUsed.writer.push(request.model);
          return { content: [{ type: 'text', text: JSON.stringify({
            format: 'dialogue',
            post_body: 'Practice Manager: "Ten sends means the pipeline is fixed."\n\nMe: [pause] "Two replies means we have a signal, not a guarantee."\n\nPractice Manager: "So what changes?"\n\nMe: "We keep the scope narrow and own the NEXT step."',
            hashtags: [],
            source_anchors: ['Mira: 10 sends over the past 24 hours', 'Mira: 2 replies over the past 24 hours'],
          }) }] };
        },
      };
    }
  }

  require.cache[ANTHROPIC_PATH] = {
    id: ANTHROPIC_PATH,
    filename: ANTHROPIC_PATH,
    loaded: true,
    exports: { forAgent: () => anthropicFactory || FakeAnthropic },
  };

  const paigeAgent = require('../paigeAgent');
  return { paigeAgent, modelsUsed, savedEnv };
}

function restoreEnv(savedEnv) {
  for (const [key, value] of Object.entries(savedEnv)) {
    if (value == null) delete process.env[key];
    else process.env[key] = value;
  }
  delete require.cache[PAIGE_AGENT_PATH];
  delete require.cache[PAIGE_EXEC_PATH];
  delete require.cache[DB_PATH];
  delete require.cache[ANTHROPIC_PATH];
  try {
    require('../services/paigeSocialContentExecution').resetPaigeSocialContentExecutionForTests();
  } catch (_) {
    // module may not be loaded yet
  }
}

describe('Paige writer/evaluator model selection', () => {
  let savedEnv;

  afterEach(() => {
    if (savedEnv) restoreEnv(savedEnv);
  });

  test('resolvePaigeWriterModel defaults to claude-opus-5-5', () => {
    const { paigeAgent, savedEnv: originalEnv } = loadPaigeAgent({
      env: { ACTIVE_CLIENT_ID: '10', PAIGE_WRITER_MODEL: null, PAIGE_EVALUATOR_MODEL: null },
    });
    savedEnv = originalEnv;
    assert.equal(paigeAgent._test.resolvePaigeWriterModel({}), 'claude-opus-5-5');
    assert.equal(paigeAgent._test.PAIGE_WRITER_MODEL, 'claude-opus-5-5');
  });

  test('resolvePaigeEvaluatorModel defaults to claude-sonnet-4-6', () => {
    const { paigeAgent, savedEnv: originalEnv } = loadPaigeAgent({
      env: { ACTIVE_CLIENT_ID: '10', PAIGE_WRITER_MODEL: null, PAIGE_EVALUATOR_MODEL: null },
    });
    savedEnv = originalEnv;
    assert.equal(paigeAgent._test.resolvePaigeEvaluatorModel({}), 'claude-sonnet-4-6');
    assert.equal(paigeAgent._test.PAIGE_EVALUATOR_MODEL, 'claude-sonnet-4-6');
  });

  test('writer extractor reads text blocks after thinking without assuming block order', () => {
    const { paigeAgent, savedEnv: originalEnv } = loadPaigeAgent({
      env: { ACTIVE_CLIENT_ID: '10', PAIGE_WRITER_MODEL: null, PAIGE_EVALUATOR_MODEL: null },
    });
    savedEnv = originalEnv;

    assert.equal(paigeAgent._test.extractPaigeWriterResponseText({
      stop_reason: 'end_turn',
      content: [
        { type: 'thinking', thinking: 'private reasoning' },
        { type: 'text', text: '  public response  ' },
      ],
    }), 'public response');
    assert.equal(paigeAgent._test.extractPaigeWriterResponseText({
      stop_reason: 'end_turn',
      content: [
        { type: 'thinking', thinking: 'private reasoning' },
        { text: 'legacy text block without explicit type' },
      ],
    }), 'legacy text block without explicit type');
    assert.throws(
      () => paigeAgent._test.extractPaigeWriterResponseText({
        stop_reason: 'max_tokens',
        content: [{ type: 'thinking', thinking: 'private reasoning' }],
      }),
      /paige_writer_returned_no_text_block/
    );
  });

  test('Paige run fails closed when the writer returns no text block', async () => {
    class ThinkingOnlyWriterAnthropic {
      constructor() {
        this.messages = {
          create: async request => {
            const prompt = request.messages?.[0]?.content || '';
            if (/Score this social media post/i.test(prompt)) {
              return { content: [{ type: 'text', text: JSON.stringify({
                specificity: 9,
                originality: 9,
                hook_strength: 9,
                total: 27,
                weak_dimension: 'none',
                reason: 'Specific, grounded, and direct.',
              }) }] };
            }
            return {
              stop_reason: 'max_tokens',
              content: [{ type: 'thinking', thinking: 'private reasoning only' }],
            };
          },
        };
      }
    }

    const { paigeAgent, savedEnv: originalEnv } = loadPaigeAgent({
      env: { ACTIVE_CLIENT_ID: '10', PAIGE_WRITER_MODEL: null, PAIGE_EVALUATOR_MODEL: null },
      anthropicFactory: ThinkingOnlyWriterAnthropic,
    });
    savedEnv = originalEnv;

    const result = await paigeAgent.generateSocialContent({
      client_id: 10,
      dryRun: true,
      channel: 'linkedin_page',
      format: 'dialogue',
    });

    assert.equal(result.success, false);
    assert.equal(result.outputs.length, 0);
    assert.ok(result.channels_failed?.includes('Anchor Cleaning/linkedin_page'));
  });

  test('uses low-effort adaptive thinking for bounded writer and evaluator responses', async () => {
    const inferenceControls = [];
    class ThinkingAwareAnthropic {
      constructor() {
        this.messages = {
          create: async request => {
            inferenceControls.push({
              thinking: request.thinking?.type || null,
              effort: request.output_config?.effort || null,
              model: request.model,
              system: request.system || '',
            });
            const prompt = request.messages?.[0]?.content || '';
            if (/Score this social media post/i.test(prompt)) {
              return { content: [{ type: 'text', text: JSON.stringify({
                specificity: 9,
                originality: 9,
                hook_strength: 9,
                total: 27,
                weak_dimension: 'none',
                reason: 'Specific, grounded, and direct.',
              }) }] };
            }
            return { content: [{ type: 'text', text: JSON.stringify({
              format: 'dialogue',
              post_body: 'Practice Manager: "Ten sends means the pipeline is fixed."\n\nMe: [pause] "Two replies means we have a signal, not a guarantee."\n\nPractice Manager: "So what changes?"\n\nMe: "We keep the scope narrow and own the NEXT step."',
              hashtags: [],
              source_anchors: ['Mira: 10 sends over the past 24 hours', 'Mira: 2 replies over the past 24 hours'],
            }) }] };
          },
        };
      }
    }

    const { paigeAgent, savedEnv: originalEnv } = loadPaigeAgent({
      env: { ACTIVE_CLIENT_ID: '10', PAIGE_WRITER_MODEL: null, PAIGE_EVALUATOR_MODEL: null },
      anthropicFactory: ThinkingAwareAnthropic,
    });
    savedEnv = originalEnv;

    const result = await paigeAgent.run({
      client_id: 10,
      dryRun: true,
      channel: 'linkedin_page',
      format: 'dialogue',
    });

    assert.equal(result.success, true);
    assert.ok(inferenceControls.length >= 2);
    assert.ok(inferenceControls.every(control => (
      control.thinking === 'adaptive' && control.effort === 'low'
    )));
    assert.ok(inferenceControls.some(control => control.model === 'claude-opus-5-5'
      && control.system.includes('EDITORIAL INTELLIGENCE V2')));
    assert.ok(inferenceControls.filter(control => control.model === 'claude-sonnet-4-6')
      .every(control => !control.system.includes('EDITORIAL INTELLIGENCE V2')));
  });

  test('PAIGE_WRITER_MODEL overrides writer only', () => {
    const { paigeAgent, modelsUsed, savedEnv: originalEnv } = loadPaigeAgent({
      env: {
        ACTIVE_CLIENT_ID: '10',
        PAIGE_WRITER_MODEL: 'claude-custom-writer',
        PAIGE_EVALUATOR_MODEL: null,
      },
    });
    savedEnv = originalEnv;
    assert.equal(paigeAgent._test.PAIGE_WRITER_MODEL, 'claude-custom-writer');
    assert.equal(paigeAgent._test.PAIGE_EVALUATOR_MODEL, 'claude-sonnet-4-6');
    return paigeAgent.run({ client_id: 10, dryRun: true, channel: 'linkedin_page', format: 'dialogue' }).then(result => {
      assert.equal(result.success, true);
      assert.ok(modelsUsed.writer.includes('claude-custom-writer'));
      assert.ok(modelsUsed.evaluator.every(model => model === 'claude-sonnet-4-6'));
    });
  });

  test('PAIGE_EVALUATOR_MODEL overrides evaluator only', () => {
    const { paigeAgent, modelsUsed, savedEnv: originalEnv } = loadPaigeAgent({
      env: {
        ACTIVE_CLIENT_ID: '10',
        PAIGE_WRITER_MODEL: null,
        PAIGE_EVALUATOR_MODEL: 'claude-custom-evaluator',
      },
    });
    savedEnv = originalEnv;
    assert.equal(paigeAgent._test.PAIGE_WRITER_MODEL, 'claude-opus-5-5');
    assert.equal(paigeAgent._test.PAIGE_EVALUATOR_MODEL, 'claude-custom-evaluator');
    return paigeAgent.run({ client_id: 10, dryRun: true, channel: 'linkedin_page', format: 'dialogue' }).then(result => {
      assert.equal(result.success, true);
      assert.ok(modelsUsed.writer.every(model => model === 'claude-opus-5-5'));
      assert.ok(modelsUsed.evaluator.includes('claude-custom-evaluator'));
    });
  });

  test('logs writer and evaluator models once per generation invocation', async () => {
    const { paigeAgent, savedEnv: originalEnv } = loadPaigeAgent({
      env: { ACTIVE_CLIENT_ID: '10', PAIGE_WRITER_MODEL: null, PAIGE_EVALUATOR_MODEL: null },
    });
    savedEnv = originalEnv;
    const logs = [];
    const originalLog = console.log;
    console.log = (...args) => {
      logs.push(args.join(' '));
      originalLog(...args);
    };
    try {
      await paigeAgent.generateSocialContent({ client_id: 10, dryRun: true, channel: 'linkedin_page', format: 'dialogue' });
    } finally {
      console.log = originalLog;
    }
    assert.equal(logs.filter(line => line === '[Paige] writer_model=claude-opus-5-5').length, 1);
    assert.equal(logs.filter(line => line === '[Paige] evaluator_model=claude-sonnet-4-6').length, 1);
  });

  test('SPEC-256 canonical route uses writer/evaluator models without publishing', async () => {
    const { paigeAgent, modelsUsed, savedEnv: originalEnv } = loadPaigeAgent({
      env: { ACTIVE_CLIENT_ID: '10', PAIGE_WRITER_MODEL: null, PAIGE_EVALUATOR_MODEL: null },
    });
    savedEnv = originalEnv;

    const { routePaigeSocialContentExecution, resetPaigeSocialContentExecutionForTests } = require('../services/paigeSocialContentExecution');
    resetPaigeSocialContentExecutionForTests();

    const result = await routePaigeSocialContentExecution({
      client_id: 10,
      tenantId: '10',
      dryRun: true,
      channel: 'linkedin_page',
      format: 'dialogue',
    });

    assert.equal(result.success, true);
    assert.equal(result.spec, 'SPEC-256');
    assert.equal(result.client_id, 10);
    assert.equal(result.tenant_id, '10');
    assert.equal(result.dry_run, true);
    assert.equal(result.capability_id, 'social_content');
    assert.ok(modelsUsed.writer.includes(paigeAgent._test.PAIGE_WRITER_MODEL));
    assert.ok(modelsUsed.evaluator.includes(paigeAgent._test.PAIGE_EVALUATOR_MODEL));
    assert.ok(Array.isArray(result.artifacts));
    for (const artifact of result.artifacts) {
      assert.notEqual(artifact.publishState, 'PUBLISHED');
      assert.notEqual(artifact.approvalState, 'APPROVED');
    }
    assert.equal(result.execution?.status, 'completed');
    assert.equal(result.execution?.publish, undefined);
  });
});

