'use strict';

// Apply to the original sentence, before truncation, classification or
// trusting a supplied kind. Do not convert a denial into a positive fact.
const subject=/\b(?:operat\w*|manufactur\w*|distribution|warehouse|facilit(?:y|ies)|plant|site|factory|premises|office|maintenance|janitorial|cleaning|procure\w*|purchas\w*|vendors?|contracts?|rfps?|bids?|outsourc\w*)\b/i;
const denial=/\b(?:not|no|never|neither|without|lack(?:s|ing)?|formerly|former|used to|ceas(?:e|ed|ing)|discontinued|stopped)\b|\bnothing\b|n['’]t\b/i;
const closure=/\b(?:permanent(?:ly)? (?:clos(?:ed|ure|ing)|shut(?:ting)? down)|(?:closed|shut down) (?:permanently|for good)|out of business|ceased (?:all )?operations)\b/i;
function contradictsQualification(text) {
  return String(text || '').split(/(?<=[.!?])\s+/).some(sentence=>
    closure.test(sentence) || (subject.test(sentence) &&
      (denial.test(sentence) || /\b(?:closed|shut down|decommissioned|vacated)\b/i.test(sentence))));
}
module.exports={contradictsQualification};
