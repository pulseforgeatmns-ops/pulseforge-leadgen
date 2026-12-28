'use strict';

// Additional authenticated control. Present the very same canonical ID on both
// panels and on a visible card. A generic reveal can use the card, but an
// explicitly named panel cannot borrow either alternative as proof.
module.exports = async function surfaces({
  page, first, inv, pin, key, click, check, selection, receipts, detect, asked, submit, ready, frame, thread, visible, details,
}) {
  async function navigate(question, panel, rendered) {
    const before = (await receipts()).length;
    const http = detect(page, asked);
    await submit(question);
    const response = await http, result = await response.json();
    await ready(page);
    await frame();
    const events = (await receipts()).slice(before);
    const action = result.uiAction;
    check(question + ' requested', response.status() === 200 && action?.panelId === panel && action?.targetId === first);
    check(question + ' completion', rendered
      ? events.length === 1 && events[0].targetId === first && events[0].panelId === panel
        && events[0].requestGeneration === action.requestGeneration && events[0].mode === action.mode
      : !events.length && (await thread()).includes('Workspace navigation could not be confirmed.'));
  }
  await click('.panel-tabs button:last-child');
  await key(pin('investigation'));
  await key(pin('investigation'));
  check('same target independently pinned', (await selection()).panels.every(p => p.pinned && p.recordId === first));
  await navigate('Reveal pinned Details in Explore.', 'details', true);
  await click('#cdWorkspaceLock');
  await key('[aria-label="Minimize details panel"]');
  await click('#cdWorkspaceLock');
  await navigate('Reveal pinned Details in Explore.', 'details', false);
  check('other copy does not prove Details', !await visible(details) && await visible(inv + ' h2'));
  await navigate('Reveal pinned Investigation in Explore.', 'investigation', true);
  await navigate('Reveal the selected record in Spatial.', undefined, true);
  check('card independently exposed', await page.$eval('#lwBusinessOrbit [data-object-id="'+first+'"]', card => {
    const rect = card.getBoundingClientRect();
    return card.getAttribute('aria-pressed') === 'true' && card.innerText.includes('Robin Pine')
      && card.contains(document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2));
  }));
  await navigate('Reveal pinned Details in Spatial.', 'details', false);
  await navigate('Switch to Explore mode.', undefined, true);
  check('mode only, Details stays minimized', !await visible(details) && (await selection()).layoutLocked
    && (await receipts()).at(-1).presentationOnly);
};
