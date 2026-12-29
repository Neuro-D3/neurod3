import { clampPage, rowKeyOpens, signInReturnTo, tabStops, tabWrapTarget } from './reviewPage';

describe('clampPage', () => {
  it('keeps a page that still exists', () => {
    expect(clampPage(0, 120, 50)).toBe(0);
    expect(clampPage(2, 120, 50)).toBe(2);
    expect(clampPage(1, 51, 50)).toBe(1);
  });

  it('steps back to the last page when the list shrank', () => {
    // 51 reviews on two pages; the only one on page 2 is cleared.
    expect(clampPage(1, 50, 50)).toBe(0);
    expect(clampPage(4, 120, 50)).toBe(2);
  });

  it('is the first page for an empty list', () => {
    expect(clampPage(3, 0, 50)).toBe(0);
    expect(clampPage(0, 0, 50)).toBe(0);
    expect(clampPage(-1, 10, 50)).toBe(0);
  });
});

describe('rowKeyOpens', () => {
  const row = {};
  const link = {};

  it('opens on Enter or Space with the row focused', () => {
    expect(rowKeyOpens({ key: 'Enter', target: row, currentTarget: row })).toBe(true);
    expect(rowKeyOpens({ key: ' ', target: row, currentTarget: row })).toBe(true);
  });

  it('leaves a key pressed on a link inside the row to the link', () => {
    expect(rowKeyOpens({ key: 'Enter', target: link, currentTarget: row })).toBe(false);
    expect(rowKeyOpens({ key: ' ', target: link, currentTarget: row })).toBe(false);
  });

  it('ignores other keys', () => {
    expect(rowKeyOpens({ key: 'Tab', target: row, currentTarget: row })).toBe(false);
    expect(rowKeyOpens({ key: 'a', target: row, currentTarget: row })).toBe(false);
  });
});

describe('tabWrapTarget', () => {
  // jsdom lays nothing out, so every element counts as shown here.
  const shown = () => true;
  let dialog: HTMLElement;
  let outside: HTMLElement;
  const el = (id: string) => document.getElementById(id) as HTMLElement;

  beforeEach(() => {
    document.body.innerHTML = `
      <button id="behind">Filter behind the drawer</button>
      <div id="dialog" tabindex="-1">
        <button id="backdrop" tabindex="-1">Close</button>
        <button id="close">Close</button>
        <h2 id="title" tabindex="-1">Dataset</h2>
        <a id="link" href="https://example.org">Paper</a>
        <button id="off" disabled>None of these</button>
        <input id="hidden" type="hidden" />
        <input id="doi" />
        <button id="add">Add as primary</button>
      </div>`;
    dialog = el('dialog');
    outside = el('behind');
  });

  it('lists what Tab can reach, in order, without disabled or tabindex -1 controls', () => {
    expect(tabStops(dialog, shown).map((e) => e.id)).toEqual(['close', 'link', 'doi', 'add']);
    expect(tabStops(dialog, (e) => e.id !== 'link').map((e) => e.id)).toEqual(['close', 'doi', 'add']);
  });

  it('wraps from the last control to the first, and back with Shift', () => {
    expect(tabWrapTarget(dialog, el('add'), false, shown)).toBe(el('close'));
    expect(tabWrapTarget(dialog, el('close'), true, shown)).toBe(el('add'));
  });

  it('leaves Tab to the browser while it stays inside', () => {
    expect(tabWrapTarget(dialog, el('close'), false, shown)).toBeNull();
    expect(tabWrapTarget(dialog, el('doi'), false, shown)).toBeNull();
    expect(tabWrapTarget(dialog, el('doi'), true, shown)).toBeNull();
    // The heading takes focus after a call that disabled its button; Tab goes on from there.
    expect(tabWrapTarget(dialog, el('title'), false, shown)).toBeNull();
  });

  it('brings focus back in when it is outside the dialog', () => {
    expect(tabWrapTarget(dialog, outside, false, shown)).toBe(el('close'));
    expect(tabWrapTarget(dialog, outside, true, shown)).toBe(el('add'));
    expect(tabWrapTarget(dialog, null, false, shown)).toBe(el('close'));
    expect(tabWrapTarget(dialog, document.body, false, shown)).toBe(el('close'));
  });

  it('goes to the last control on Shift+Tab from the dialog itself', () => {
    expect(tabWrapTarget(dialog, dialog, true, shown)).toBe(el('add'));
  });

  it('stays on the dialog when nothing inside can take focus', () => {
    dialog.innerHTML = '<p>Loading</p>';
    expect(tabWrapTarget(dialog, outside, false, shown)).toBe(dialog);
  });
});

describe('signInReturnTo', () => {
  it('comes back to the page the reviewer is on when it is the gated tab', () => {
    expect(signInReturnTo('review', { pathname: '/paper-mapping', search: '?tab=review&archive=DANDI&dataset=000021' }))
      .toBe('/paper-mapping?tab=review&archive=DANDI&dataset=000021');
    expect(signInReturnTo('benchmarks', { pathname: '/paper-mapping', search: '?tab=benchmarks&benchmark=primary_paper&run=2' }))
      .toBe('/paper-mapping?tab=benchmarks&benchmark=primary_paper&run=2');
  });

  it('goes to the tab itself from anywhere else', () => {
    expect(signInReturnTo('benchmarks', { pathname: '/paper-mapping', search: '' })).toBe('/paper-mapping?tab=benchmarks');
    expect(signInReturnTo('benchmarks', { pathname: '/paper-mapping', search: '?tab=review&dataset=000021' })).toBe('/paper-mapping?tab=benchmarks');
    // "tab=review" inside another value is not the review tab.
    expect(signInReturnTo('review', { pathname: '/paper-mapping', search: '?search=tab%3Dreview' })).toBe('/paper-mapping?tab=review');
  });
});
