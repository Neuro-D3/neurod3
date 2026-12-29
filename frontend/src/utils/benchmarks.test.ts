import type { ConfusionMatrix, PrimaryPaperResult } from '../services/benchmarks';
import {
  cellCount,
  cellPossible,
  datasetIdOf,
  defaultRunId,
  filterResults,
  formatCost,
  formatDuration,
  MATRIX_COLUMNS,
  NO_FILTER,
  outcomeCounts,
  pct,
  pctRange,
  resultState,
  reviewerSummary,
  rowTotal,
  STATE_LABEL,
} from './benchmarks';

// The run of 2026-12-23.
const MATRIX: ConfusionMatrix = {
  confirmed: { right: 72, wrong: 1, needs_review: 5, missed: 8, correct_none: 0, error: 0 },
  none_confirmed: { right: 0, wrong: 3, needs_review: 33, missed: 0, correct_none: 41, error: 0 },
};

describe('the confusion matrix', () => {
  it('has no column for failed searches', () => {
    expect(MATRIX_COLUMNS).toEqual(['right', 'wrong', 'needs_review', 'missed', 'correct_none']);
  });

  it('knows which cells a dataset can land in', () => {
    expect(MATRIX_COLUMNS.filter((o) => cellPossible('confirmed', o))).toEqual(['right', 'wrong', 'needs_review', 'missed']);
    expect(MATRIX_COLUMNS.filter((o) => cellPossible('none_confirmed', o))).toEqual(['wrong', 'needs_review', 'correct_none']);
  });

  it('reads cells and row totals, leaving failed searches out of the total', () => {
    expect(cellCount(MATRIX, 'none_confirmed', 'needs_review')).toBe(33);
    expect(rowTotal(MATRIX, 'confirmed')).toBe(86);
    expect(rowTotal(MATRIX, 'none_confirmed')).toBe(77);
    expect(rowTotal({ confirmed: { right: 2, error: 3 }, none_confirmed: {} }, 'confirmed')).toBe(2);
  });

  it('is all zeroes for a run with no matrix yet', () => {
    expect(cellCount(undefined, 'confirmed', 'right')).toBe(0);
    expect(rowTotal(undefined, 'confirmed')).toBe(0);
    expect(cellCount({ confirmed: {}, none_confirmed: {} }, 'confirmed', 'right')).toBe(0);
  });
});

describe('number formats', () => {
  it('shows a ratio as a percentage, and a dash when there is none', () => {
    expect(pct(0.9474)).toBe('94.7%');
    expect(pct(1)).toBe('100.0%');
    expect(pct(0)).toBe('0.0%');
    expect(pct(null)).toBe('—');
    expect(pct(undefined)).toBe('—');
    expect(pct(Number.NaN)).toBe('—');
  });

  it('shows the range precision can end in', () => {
    expect(pctRange(0.6316, 0.9649)).toBe('63.2% to 96.5%');
    expect(pctRange(1, 1)).toBe('100.0%');
    expect(pctRange(null, 0.5)).toBe('—');
  });

  it('formats cost and duration', () => {
    expect(formatCost(0.405391)).toBe('$0.41');
    expect(formatCost(0)).toBe('$0.00');
    expect(formatCost(0.004)).toBe('<$0.01');
    expect(formatCost(null)).toBe('—');
    expect(formatDuration(483)).toBe('8 min 3 s');
    expect(formatDuration(45)).toBe('45 s');
    expect(formatDuration(600)).toBe('10 min');
    expect(formatDuration(3720)).toBe('1 h 2 min');
    expect(formatDuration(7200)).toBe('2 h');
    expect(formatDuration(null)).toBe('—');
  });
});

describe('defaultRunId', () => {
  it('opens the newest run that finished', () => {
    expect(defaultRunId([{ id: 5, status: 'running' }, { id: 4, status: 'failed' }, { id: 3, status: 'finished' }])).toBe(3);
    expect(defaultRunId([{ id: 9, status: 'finished' }, { id: 8, status: 'finished' }])).toBe(9);
  });

  it('falls back to the newest run, and to none', () => {
    expect(defaultRunId([{ id: 5, status: 'running' }, { id: 4, status: 'failed' }])).toBe(5);
    expect(defaultRunId([])).toBeNull();
  });
});

const RESULTS: PrimaryPaperResult[] = [
  { item_id: 'DANDI:000020', dataset_id: '000020', title: 'Patch-seq recordings', answer: '10.1016/j.cell.2020.09.057',
    outcome: 'right', row: 'confirmed', pick: { doi: '10.1016/j.cell.2020.09.057', title: 'Integrated morphoelectric classification' },
    cost_usd: 0.003, error: null },
  { item_id: 'DANDI:000028', dataset_id: '000028', title: 'Rejected pick', answer: '10.9/new', outcome: 'needs_review',
    row: 'none_confirmed', pick: { doi: '10.9/new', title: 'A brand new paper' }, cost_usd: 0.002, error: null },
  { item_id: 'DANDI:001211', dataset_id: '001211', title: 'Preprint confirmed', answer: '10.1038/x', outcome: 'needs_review',
    row: 'confirmed', cost_usd: 0.002, error: null },
  { item_id: 'DANDI:000620', dataset_id: '000620', title: 'Nothing picked', answer: null, outcome: 'missed', row: 'confirmed',
    cost_usd: 0.001, error: null },
];

describe('filterResults', () => {
  const ids = (rows: PrimaryPaperResult[]) => rows.map((r) => r.dataset_id);

  it('keeps everything with no filter', () => {
    expect(filterResults(RESULTS, NO_FILTER)).toHaveLength(4);
  });

  it('filters by result, and by matrix cell', () => {
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, outcome: 'needs_review' }))).toEqual(['000028', '001211']);
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, outcome: 'needs_review', row: 'confirmed' }))).toEqual(['001211']);
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, row: 'confirmed' }))).toEqual(['000020', '001211', '000620']);
    expect(filterResults(RESULTS, { ...NO_FILTER, outcome: 'wrong' })).toEqual([]);
  });

  it('searches the dataset id, its title, the picked DOI and the picked title', () => {
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, search: '  000028 ' }))).toEqual(['000028']);
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, search: 'PATCH-SEQ' }))).toEqual(['000020']);
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, search: 'j.cell' }))).toEqual(['000020']);
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, search: 'brand new' }))).toEqual(['000028']);
    expect(ids(filterResults(RESULTS, { ...NO_FILTER, search: 'pick', outcome: 'missed' }))).toEqual(['000620']);
  });

  it('counts datasets per result', () => {
    expect(outcomeCounts(RESULTS)).toEqual({ right: 1, needs_review: 2, missed: 1 });
    expect(outcomeCounts([])).toEqual({});
  });

  it('keeps a result that is not scored yet apart from a failed search', () => {
    const stored = (over: Partial<PrimaryPaperResult>): PrimaryPaperResult => (
      { item_id: 'DANDI:000001', answer: null, outcome: null, cost_usd: 0, error: null, ...over });
    const picked = stored({ item_id: 'DANDI:000001', dataset_id: '000001', status: 'proposed', answer: '10.1/a' });
    const none = stored({ item_id: 'DANDI:000002', dataset_id: '000002', status: 'no_candidates' });
    const failed = stored({ item_id: 'DANDI:000003', dataset_id: '000003', status: 'error', error: 'timeout' });
    expect(resultState(picked)).toBe('unscored');
    expect(resultState(none)).toBe('unscored');
    expect(resultState(failed)).toBe('error');
    expect(resultState({ outcome: 'right', status: 'proposed' })).toBe('right');
    expect(STATE_LABEL[resultState(picked)]).toBe('Not scored yet');
    expect(STATE_LABEL.error).toBe('Search failed');

    const running = [picked, none, failed];
    expect(outcomeCounts(running)).toEqual({ unscored: 2, error: 1 });
    expect(ids(filterResults(running, { ...NO_FILTER, outcome: 'unscored' }))).toEqual(['000001', '000002']);
    expect(ids(filterResults(running, { ...NO_FILTER, outcome: 'error' }))).toEqual(['000003']);
  });
});

describe('reviewerSummary', () => {
  it('lists the primary papers and counts the other calls', () => {
    expect(reviewerSummary({ '10.1/a': 'primary', '10.1/b': 'not_primary', '10.1/c': 'not_primary', '10.1/d': 'unsure', '10.1/e': 'primary' }))
      .toEqual({ primary: ['10.1/a', '10.1/e'], notPrimary: 2, unsure: 1 });
  });

  it('is empty for a dataset with no calls', () => {
    expect(reviewerSummary(undefined)).toEqual({ primary: [], notPrimary: 0, unsure: 0 });
    expect(reviewerSummary({})).toEqual({ primary: [], notPrimary: 0, unsure: 0 });
  });
});

describe('datasetIdOf', () => {
  it('prefers the stored id and falls back to the item id', () => {
    expect(datasetIdOf({ item_id: 'DANDI:000020', dataset_id: '000020' })).toBe('000020');
    expect(datasetIdOf({ item_id: 'DANDI:000020' })).toBe('000020');
    expect(datasetIdOf({ item_id: 'ds000001' })).toBe('ds000001');
  });
});
