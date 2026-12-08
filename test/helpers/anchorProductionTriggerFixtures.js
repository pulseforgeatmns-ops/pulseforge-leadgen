'use strict';

const { TRIGGER_CATEGORIES: C } = require('../../config/anchorTriggerEventTargeting');

// Exact URLs reported for moc_10_d850222fe9659490. Snippets and HTML are
// offline reconstructions of the reported evidence, not captured page bytes.
const records = [
  [C.opening_or_expansion,
    'https://investors.corescientific.com/news-events/press-releases/detail/107/core-scientific-announces-expansion-into-auburn-alabama-with-new-high-performance-computing-facility',
    'Core Scientific announces expansion into Auburn, Alabama',
    'Core Scientific opened a new high-performance computing facility in Auburn, Alabama on June 15, 2026. The company announced the expansion in a press release.'],
  [C.construction_turnover_or_occupancy,
    'https://www.auburnnh.gov/207/building-inspector',
    'Building Inspector | Auburn, NH',
    'The Building Inspector issues permits and carries out inspections for construction, renovation, and occupancy in Auburn, NH.'],
  [C.regulatory_or_compliance,
    'https://thelawsongroup.com/health-safety-consulting/mold-testing-remediation-consulting/',
    'Mold Testing & Remediation Consulting | The Lawson Group',
    'Our consultants provide mold testing, inspection, compliance and remediation consulting for workplace health and safety.'],
  [C.regulatory_or_compliance,
    'https://www.advanced-mold-nh.com/mold-removal-auburn-nh-black-mold-remediation.html',
    'Mold Removal and Remediation in Auburn, NH',
    'We provide mold inspection and remediation services to residential and commercial customers in Auburn, NH.'],
  [C.hiring_shortage,
    'https://www.applitrack.com/sau15/onlineapp/default.aspx?category=maintenance%2fcustodial',
    'SAU 15 Maintenance/Custodial Vacancies',
    'School Administrative Unit 15 lists maintenance and custodial vacancies. View open positions, job postings, and application instructions.'],
];

module.exports = records.map(([category, link, title, text]) => ({
  category, link, title, snippet: text, pageHtml: `<article><p>${text}</p></article>`,
}));
