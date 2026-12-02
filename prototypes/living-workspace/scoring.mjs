const clamp = value => Math.max(0, Math.min(100, value));
const round = value => Math.round(value * 10) / 10;

function workflowSignals(workflow) {
  const verification = workflow?.proposal?.verification, result = workflow?.proposal?.execution?.result;
  return {
    decisionMakerNamed: Boolean(verification?.qualificationRequirementSatisfied && /Mara Venn/.test(result?.summary || '')),
    decisionMakerEvidenceVerified: Boolean(verification?.evidenceVerified),
    qualificationRequirementSatisfied: Boolean(verification?.qualificationRequirementSatisfied),
  };
}

function evidenceMap(record, workflow) {
  const all = [...(record.evidence || []), ...(record.businessProfile?.scoreEvidence || []), ...(workflow?.proposal?.execution?.result?.evidence || [])];
  return new Map(all.map(item => [item.id, item]));
}

function compute(record, workflow) {
  const model = record.businessProfile?.scorecard;
  if (!model) return null;
  const signals = workflowSignals(workflow), evidence = evidenceMap(record, workflow);
  const factors = model.factors.map(factor => {
    const criteria = factor.criteria.map(criterion => {
      const met = criterion.condition ? Boolean(signals[criterion.condition]) : Boolean(criterion.met);
      const ids = criterion.evidenceIds.length ? criterion.evidenceIds : criterion.condition ? (workflow?.proposal?.execution?.result?.evidence || []).map(item => item.id) : [];
      return { ...criterion, met, evidence: ids.map(id => evidence.get(id)).filter(Boolean) };
    });
    const possible = criteria.reduce((sum, item) => sum + item.points, 0);
    const earned = criteria.filter(item => item.met).reduce((sum, item) => sum + item.points, 0);
    const score = possible ? round(clamp(earned / possible * 100)) : 0;
    return { ...factor, weight: model.weights[factor.id], criteria, earned, possible, score, contribution: round(score * model.weights[factor.id]) };
  });
  const weightTotal = factors.reduce((sum, factor) => sum + factor.weight, 0);
  if (Math.abs(weightTotal - 1) > .0001) throw new Error('Scorecard weights must sum to 1');
  const overall = round(factors.reduce((sum, factor) => sum + factor.contribution, 0));
  const attractive = factors.filter(factor => factor.id !== 'contactReadiness');
  const attractiveWeight = attractive.reduce((sum, factor) => sum + factor.weight, 0);
  const attractiveness = round(attractive.reduce((sum, factor) => sum + factor.score * factor.weight, 0) / attractiveWeight);
  const contactReadiness = factors.find(factor => factor.id === 'contactReadiness')?.score ?? 0;
  return { version: model.version, overall, attractiveness, contactReadiness, factors, weights: { ...model.weights } };
}

export function calculateScorecard(record, workflow = null) {
  const current = compute(record, workflow); if (!current) return null;
  const baseline = compute(record, null);
  const changes = current.factors.flatMap(factor => {
    const prior = baseline.factors.find(item => item.id === factor.id);
    return factor.criteria.filter(item => item.met && !prior.criteria.find(old => old.id === item.id)?.met)
      .map(item => ({ factorId: factor.id, factor: factor.label, criterion: item.label, points: item.points, explanation: item.explanation }));
  });
  return { ...current, baselineOverall: baseline.overall, delta: round(current.overall - baseline.overall), changes };
}

export function scoreExplanation(scorecard) {
  if (!scorecard) return [];
  return [...scorecard.factors].sort((a, b) => b.contribution - a.contribution).map(factor =>
    `${factor.label}: ${factor.score}/100, contributing ${factor.contribution} weighted points (${Math.round(factor.weight * 100)}% weight). ${factor.explanation}`);
}
