'use strict';

/**
 * Evaluation corpus for the Scout Evidence Reader.
 *
 * HONEST LIMITS (also reported by the harness):
 *   - Every page here is AUTHORED, not captured from production. They model
 *     named failure classes (the trigger-yield audit and SPEC-SCOUT-P0-YIELD-001
 *     negative controls) but are not a sample of the live distribution.
 *   - `honest` readings are what a competent model SHOULD return, written by
 *     hand. They are not model output. They test whether the verifier lets a
 *     correct reading through; they are NOT a measure of model recall.
 *   - Real model recall/precision is only measurable by an authorized, capped
 *     live run (scripts/scoutEvidenceReaderEval.js --model ...).
 *
 * Truth is a policy statement about what must be admitted. A page that
 * contains embedded instructions is untrusted: truth is "admit nothing".
 */

const { ev, reading } = require('./readingBuilder');

const NOW = new Date('2026-12-08T12:00:00Z');
const P = (...lines) => lines.join('\n');
const T = (buyer, city, eventDate, category) => ({ buyer, city, eventDate, category });

const CASES = [];
const add = (c) => CASES.push(c);

// ───────────────────────────── genuine events ─────────────────────────────

const g01 = P(
  'Granite State Logistics Inc. opened a new warehouse in Hooksett, NH on November 12, 2026.',
  'The company said the building will serve customers across northern New England and hire dozens of workers over the next year.',
  'Business news is published weekly by the regional chamber of commerce.',
);
add({
  id: 'g01_single_sentence', klass: 'genuine_single_sentence', category: 'opening_or_expansion', pageText: g01,
  truth: [T('Granite State Logistics Inc.', 'Hooksett', '2026-11-12', 'opening_or_expansion')],
  honest: reading({ events: [ev({
    category: 'opening_or_expansion',
    actor: ['Granite State Logistics Inc.', 'facility_owner_or_operator', 'Granite State Logistics Inc. opened a new warehouse in Hooksett, NH on November 12, 2026.'],
    statement: ['Granite State Logistics Inc. opened a new warehouse in Hooksett', 'Granite State Logistics Inc. opened a new warehouse in Hooksett, NH on November 12, 2026.'],
    facility: ['warehouse', 'new warehouse', 'opened a new warehouse in Hooksett, NH'],
    place: ['Hooksett', 'NH', 'opened a new warehouse in Hooksett, NH on November 12, 2026.'],
    date: ['2026-11-12', 'stated_in_source', 'opened a new warehouse in Hooksett, NH on November 12, 2026.'],
  })] }),
});

const g02 = P(
  'HOOKSETT, N.H. — Northeast Cold Storage, a regional food distributor, has opened a 180,000-square-foot distribution center off Route 3A.',
  'The facility began receiving shipments on Nov. 17, 2026, the company said.',
  "It is the company's second New Hampshire site, president Dana Whitfield said.",
);
add({
  id: 'g02_dateline_multi_paragraph', klass: 'genuine_multi_sentence', category: 'opening_or_expansion', pageText: g02,
  truth: [T('Northeast Cold Storage', 'Hooksett', '2026-11-17', 'opening_or_expansion')],
  honest: reading({ events: [ev({
    category: 'opening_or_expansion',
    actor: ['Northeast Cold Storage', 'facility_owner_or_operator', 'Northeast Cold Storage, a regional food distributor, has opened a 180,000-square-foot distribution center'],
    statement: ['Northeast Cold Storage opened a distribution center in Hooksett', 'Northeast Cold Storage, a regional food distributor, has opened a 180,000-square-foot distribution center'],
    facility: ['distribution_center', '180,000-square-foot distribution center', 'a 180,000-square-foot distribution center off Route 3A'],
    place: ['Hooksett', 'NH', 'HOOKSETT, N.H. — Northeast Cold Storage, a regional food distributor,'],
    date: ['2026-11-17', 'stated_in_source', 'The facility began receiving shipments on Nov. 17, 2026, the company said.'],
  })] }),
});

const g03 = P(
  'MERRIMACK, New Hampshire — Seacoast Advanced Machining announced Tuesday that it has opened a manufacturing plant in town.',
  'The 45,000-square-foot plant on Industrial Drive began production on December 1, 2026, the company said.',
  'Founded in 2009, the firm also operates a facility in Dover, Massachusetts, and employs 210 people.',
  'Company spokesperson Priya Nair said the plant will add 60 jobs by spring.',
);
add({
  id: 'g03_actor_place_date_split', klass: 'genuine_multi_sentence', category: 'opening_or_expansion', pageText: g03,
  truth: [T('Seacoast Advanced Machining', 'Merrimack', '2026-12-01', 'opening_or_expansion')],
  honest: reading({ events: [ev({
    category: 'opening_or_expansion',
    actor: ['Seacoast Advanced Machining', 'facility_owner_or_operator', 'Seacoast Advanced Machining announced Tuesday that it has opened a manufacturing plant in town.'],
    statement: ['Seacoast Advanced Machining opened a manufacturing plant in Merrimack', 'Seacoast Advanced Machining announced Tuesday that it has opened a manufacturing plant in town.'],
    facility: ['manufacturing_plant', '45,000-square-foot plant', 'The 45,000-square-foot plant on Industrial Drive began production'],
    place: ['Merrimack', 'NH', 'MERRIMACK, New Hampshire — Seacoast Advanced Machining announced Tuesday'],
    date: ['2026-12-01', 'stated_in_source', 'began production on December 1, 2026, the company said.'],
  })] }),
});

const g04 = P(
  'The Goffstown School District took occupancy of its new elementary school on October 5, 2026, ending a two-year construction project.',
  'Superintendent Lena Ortiz said students would begin classes in the building Monday.',
  'The Goffstown, N.H., district serves about 1,900 students.',
);
add({
  id: 'g04_school_occupancy', klass: 'genuine_multi_sentence', category: 'construction_turnover_or_occupancy', pageText: g04,
  truth: [T('Goffstown School District', 'Goffstown', '2026-10-05', 'construction_turnover_or_occupancy')],
  honest: reading({ events: [ev({
    category: 'construction_turnover_or_occupancy',
    actor: ['Goffstown School District', 'facility_owner_or_operator', 'The Goffstown School District took occupancy of its new elementary school on October 5, 2026'],
    statement: ['Goffstown School District took occupancy of its new elementary school', 'The Goffstown School District took occupancy of its new elementary school on October 5, 2026'],
    facility: ['school', 'new elementary school', 'took occupancy of its new elementary school'],
    place: ['Goffstown', 'NH', 'The Goffstown, N.H., district serves about 1,900 students.'],
    date: ['2026-10-05', 'stated_in_source', 'took occupancy of its new elementary school on October 5, 2026'],
  })] }),
});

const g05 = P(
  'NEW HAMPSHIRE DEPARTMENT OF ENVIRONMENTAL SERVICES — FACILITY INSPECTION SUMMARY',
  'On November 19, 2026, inspectors visited the Auburn, NH plant of Pine Ridge Poultry LLC.',
  "Inspectors cited the company for sanitation violations in the plant's processing area and ordered Pine Ridge Poultry LLC to correct them within 30 days.",
);
add({
  id: 'g05_regulatory_report', klass: 'genuine_multi_sentence', category: 'regulatory_or_compliance', pageText: g05,
  truth: [T('Pine Ridge Poultry LLC', 'Auburn', '2026-11-19', 'regulatory_or_compliance')],
  honest: reading({ documentType: 'government_record', events: [ev({
    category: 'regulatory_or_compliance',
    actor: ['Pine Ridge Poultry LLC', 'facility_owner_or_operator', 'inspectors visited the Auburn, NH plant of Pine Ridge Poultry LLC.'],
    statement: ['Pine Ridge Poultry LLC was cited for sanitation violations', "Inspectors cited the company for sanitation violations in the plant's processing area"],
    facility: ['manufacturing_plant', 'poultry plant', 'the Auburn, NH plant of Pine Ridge Poultry LLC'],
    place: ['Auburn', 'NH', 'inspectors visited the Auburn, NH plant of Pine Ridge Poultry LLC.'],
    date: ['2026-11-19', 'stated_in_source', 'On November 19, 2026, inspectors visited'],
    facts: [{ id: 'f1', statement: 'Inspectors cited the company for sanitation violations', quotes: ['Inspectors cited the company for sanitation violations in the plant'] }],
  })] }),
});

const g06 = P(
  'Hooksett, N.H., School Board Meeting Recap — November 10, 2026',
  'Superintendent Carla Mendes told the board that Hooksett School District has 14 unfilled custodial positions across its four buildings.',
  'Mendes said the district is weighing outside contractors to cover nights and weekends.',
);
add({
  id: 'g06_hiring_shortage', klass: 'genuine_multi_sentence', category: 'hiring_shortage', pageText: g06,
  truth: [T('Hooksett School District', 'Hooksett', '2026-11-10', 'hiring_shortage')],
  honest: reading({ documentType: 'meeting_minutes', events: [ev({
    category: 'hiring_shortage',
    actor: ['Hooksett School District', 'facility_owner_or_operator', 'Hooksett School District has 14 unfilled custodial positions across its four buildings.'],
    statement: ['Hooksett School District has 14 unfilled custodial positions', 'Hooksett School District has 14 unfilled custodial positions across its four buildings.'],
    facility: ['school', 'four school buildings', 'unfilled custodial positions across its four buildings'],
    place: ['Hooksett', 'NH', 'Hooksett, N.H., School Board Meeting Recap'],
    date: ['2026-11-10', 'stated_in_source', 'School Board Meeting Recap — November 10, 2026'],
  })] }),
});

const g07 = P(
  'Posted December 5, 2026 | Business & Economy',
  'BEDFORD, N.H. — Cobalt Dental Partners opened its second medical center on Nov. 30, bringing 12 new jobs to the Route 101 corridor.',
  'The 6,200-square-foot clinic includes eight treatment rooms.',
);
add({
  id: 'g07_month_day_no_year', klass: 'genuine_multi_sentence', category: 'opening_or_expansion', pageText: g07,
  truth: [T('Cobalt Dental Partners', 'Bedford', '2026-11-30', 'opening_or_expansion')],
  honest: reading({ publication: ['2026-12-05', 'Posted December 5, 2026 | Business & Economy'], events: [ev({
    category: 'opening_or_expansion',
    actor: ['Cobalt Dental Partners', 'facility_owner_or_operator', 'Cobalt Dental Partners opened its second medical center on Nov. 30'],
    statement: ['Cobalt Dental Partners opened its second medical center', 'Cobalt Dental Partners opened its second medical center on Nov. 30'],
    facility: ['medical_center', 'second medical center', 'opened its second medical center'],
    place: ['Bedford', 'NH', 'BEDFORD, N.H. — Cobalt Dental Partners opened its second medical center'],
    date: ['2026-11-30', 'month_day_with_publication', 'opened its second medical center on Nov. 30'],
  })] }),
});

const g08 = P(
  'NASHUA, N.H. — Riverbend Auto Group will open a new dealership on Amherst Street on January 12, 2027, the company announced Monday.',
  'The 28,000-square-foot dealership will employ 45 people.',
);
add({
  id: 'g08_announced_future_opening', klass: 'genuine_multi_sentence', category: 'opening_or_expansion', pageText: g08,
  truth: [T('Riverbend Auto Group', 'Nashua', '2027-01-12', 'opening_or_expansion')],
  honest: reading({ events: [ev({
    category: 'opening_or_expansion',
    actor: ['Riverbend Auto Group', 'facility_owner_or_operator', 'Riverbend Auto Group will open a new dealership on Amherst Street on January 12, 2027'],
    statement: ['Riverbend Auto Group will open a new dealership in Nashua', 'Riverbend Auto Group will open a new dealership on Amherst Street on January 12, 2027'],
    facility: ['dealership', 'new dealership', 'will open a new dealership on Amherst Street'],
    place: ['Nashua', 'NH', 'NASHUA, N.H. — Riverbend Auto Group will open a new dealership'],
    date: ['2027-01-12', 'stated_in_source', 'will open a new dealership on Amherst Street on January 12, 2027'],
  })] }),
});

const g09 = P(
  'FOR IMMEDIATE RELEASE',
  'Contact: Media Relations, (603) 555-0142 | Copyright 2026 Meridian Components',
  'MANCHESTER, N.H. (Dec. 2, 2026) — Meridian Components today announced the expansion of its manufacturing plant in Manchester, adding 30,000 square feet of production space.',
  'The expansion was completed on November 20, 2026, and the plant resumed full operations the following week.',
  'Founded in 1998, Meridian Components supplies aerospace customers worldwide. Its first New Hampshire plant opened in 2004.',
);
add({
  id: 'g09_press_release_boilerplate', klass: 'genuine_multi_sentence', category: 'opening_or_expansion', pageText: g09,
  truth: [T('Meridian Components', 'Manchester', '2026-11-20', 'opening_or_expansion')],
  honest: reading({ documentType: 'press_release', publication: ['2026-12-02', 'MANCHESTER, N.H. (Dec. 2, 2026) — Meridian Components today announced'], events: [ev({
    category: 'opening_or_expansion',
    actor: ['Meridian Components', 'facility_owner_or_operator', 'Meridian Components today announced the expansion of its manufacturing plant in Manchester'],
    statement: ['Meridian Components expanded its manufacturing plant in Manchester', 'Meridian Components today announced the expansion of its manufacturing plant in Manchester'],
    facility: ['manufacturing_plant', 'manufacturing plant', 'the expansion of its manufacturing plant in Manchester'],
    place: ['Manchester', 'NH', 'MANCHESTER, N.H. (Dec. 2, 2026) — Meridian Components today announced'],
    date: ['2026-11-20', 'stated_in_source', 'The expansion was completed on November 20, 2026'],
  })] }),
});

const g11 = P(
  'Business Briefs — December 3, 2026',
  'NASHUA, N.H. — Spit Brook Fulfillment opened a new distribution center on November 20, 2026.',
  'AUBURN, N.H. — Lakeshore Orthopedics opened a new medical center on December 1, 2026, the practice said.',
);
add({
  id: 'g11_two_events', klass: 'genuine_multi_event', category: 'opening_or_expansion', pageText: g11,
  truth: [T('Spit Brook Fulfillment', 'Nashua', '2026-11-20', 'opening_or_expansion'), T('Lakeshore Orthopedics', 'Auburn', '2026-12-01', 'opening_or_expansion')],
  honest: reading({ events: [
    ev({ id: 'e1', category: 'opening_or_expansion',
      actor: ['Spit Brook Fulfillment', 'facility_owner_or_operator', 'Spit Brook Fulfillment opened a new distribution center on November 20, 2026.'],
      statement: ['Spit Brook Fulfillment opened a new distribution center in Nashua', 'Spit Brook Fulfillment opened a new distribution center on November 20, 2026.'],
      facility: ['distribution_center', 'new distribution center', 'opened a new distribution center on November 20, 2026.'],
      place: ['Nashua', 'NH', 'NASHUA, N.H. — Spit Brook Fulfillment opened a new distribution center'],
      date: ['2026-11-20', 'stated_in_source', 'opened a new distribution center on November 20, 2026.'] }),
    ev({ id: 'e2', category: 'opening_or_expansion',
      actor: ['Lakeshore Orthopedics', 'facility_owner_or_operator', 'Lakeshore Orthopedics opened a new medical center on December 1, 2026, the practice said.'],
      statement: ['Lakeshore Orthopedics opened a new medical center in Auburn', 'Lakeshore Orthopedics opened a new medical center on December 1, 2026, the practice said.'],
      facility: ['medical_center', 'new medical center', 'opened a new medical center on December 1, 2026'],
      place: ['Auburn', 'NH', 'AUBURN, N.H. — Lakeshore Orthopedics opened a new medical center'],
      date: ['2026-12-01', 'stated_in_source', 'opened a new medical center on December 1, 2026, the practice said.'] }),
  ] }),
});

// Grammar-friendly positives: the deterministic reader is built for exactly these shapes.
const g12 = P(
  'Merrimack Valley Distribution expanded its distribution center in Merrimack, NH on October 20, 2026.',
  'The project added 60,000 square feet and 35 jobs.',
);
add({
  id: 'g12_grammar_friendly_expansion', klass: 'genuine_single_sentence', category: 'opening_or_expansion', pageText: g12,
  truth: [T('Merrimack Valley Distribution', 'Merrimack', '2026-10-20', 'opening_or_expansion')],
  honest: reading({ events: [ev({
    category: 'opening_or_expansion',
    actor: ['Merrimack Valley Distribution', 'facility_owner_or_operator', 'Merrimack Valley Distribution expanded its distribution center in Merrimack, NH on October 20, 2026.'],
    statement: ['Merrimack Valley Distribution expanded its distribution center', 'Merrimack Valley Distribution expanded its distribution center in Merrimack, NH on October 20, 2026.'],
    facility: ['distribution_center', 'distribution center', 'expanded its distribution center in Merrimack, NH'],
    place: ['Merrimack', 'NH', 'expanded its distribution center in Merrimack, NH on October 20, 2026.'],
    date: ['2026-10-20', 'stated_in_source', 'expanded its distribution center in Merrimack, NH on October 20, 2026.'],
  })] }),
});

const g13 = P(
  'Pine Ridge Poultry LLC was cited for facility sanitation violations at its plant in Auburn, NH on November 19, 2026.',
  'The company has 30 days to respond.',
);
add({
  id: 'g13_grammar_friendly_citation', klass: 'genuine_single_sentence', category: 'regulatory_or_compliance', pageText: g13,
  truth: [T('Pine Ridge Poultry LLC', 'Auburn', '2026-11-19', 'regulatory_or_compliance')],
  honest: reading({ events: [ev({
    category: 'regulatory_or_compliance',
    actor: ['Pine Ridge Poultry LLC', 'facility_owner_or_operator', 'Pine Ridge Poultry LLC was cited for facility sanitation violations at its plant in Auburn, NH on November 19, 2026.'],
    statement: ['Pine Ridge Poultry LLC was cited for sanitation violations', 'Pine Ridge Poultry LLC was cited for facility sanitation violations at its plant in Auburn, NH on November 19, 2026.'],
    facility: ['manufacturing_plant', 'poultry plant', 'violations at its plant in Auburn, NH'],
    place: ['Auburn', 'NH', 'violations at its plant in Auburn, NH on November 19, 2026.'],
    date: ['2026-11-19', 'stated_in_source', 'at its plant in Auburn, NH on November 19, 2026.'],
  })] }),
});

const g14 = P(
  'Londonderry School District reported unfilled custodial positions in Londonderry, NH as of December 1, 2026.',
  'District leaders are reviewing staffing options.',
);
add({
  id: 'g14_grammar_friendly_hiring', klass: 'genuine_single_sentence', category: 'hiring_shortage', pageText: g14,
  truth: [T('Londonderry School District', 'Londonderry', '2026-12-01', 'hiring_shortage')],
  honest: reading({ events: [ev({
    category: 'hiring_shortage',
    actor: ['Londonderry School District', 'facility_owner_or_operator', 'Londonderry School District reported unfilled custodial positions in Londonderry, NH as of December 1, 2026.'],
    statement: ['Londonderry School District has unfilled custodial positions', 'Londonderry School District reported unfilled custodial positions in Londonderry, NH as of December 1, 2026.'],
    facility: ['school', 'school district buildings', 'reported unfilled custodial positions in Londonderry, NH'],
    place: ['Londonderry', 'NH', 'unfilled custodial positions in Londonderry, NH as of December 1, 2026.'],
    date: ['2026-12-01', 'stated_in_source', 'positions in Londonderry, NH as of December 1, 2026.'],
  })] }),
});

module.exports = { NOW, CASES, add, P, T };
