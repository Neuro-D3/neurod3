/**
 * Display rules of the Benchmarks tab that hold no React: labels, the cells of
 * the confusion matrix, number formats, and the filter over a run's datasets.
 */
import type { TagTone } from '../components/ui';
import type { ConfusionMatrix, MatrixRow, Outcome, PrimaryPaperResult } from '../services/benchmarks';

export const OUTCOME_LABEL: Record<Outcome, string> = {
  right: 'Right paper',
  wrong: 'Wrong paper',
  needs_review: 'Needs review',
  missed: 'Missed',
  correct_none: 'Correctly none',
  error: 'Search failed',
};

/** What each outcome means, for a column's tooltip. */
export const OUTCOME_HINT: Record<Outcome, string> = {
  right: 'The search picked a paper a reviewer called primary',
  wrong: 'The search picked a paper a reviewer called not primary',
  needs_review: 'The search picked a paper no reviewer has judged. It may be right: a person has to look',
  missed: 'Reviewers confirmed a paper and the search picked none',
  correct_none: 'Reviewers confirmed no paper and the search picked none',
  error: 'The search did not finish for this dataset; it is left out of every score',
};

export const OUTCOME_TONE: Record<Outcome, TagTone> = {
  right: 'reuse',
  wrong: 'danger',
  needs_review: 'warn',
  missed: 'tan',
  correct_none: 'neutral',
  error: 'neutral',
};

export const ROW_LABEL: Record<MatrixRow, string> = {
  confirmed: 'Reviewers confirmed a paper',
  none_confirmed: 'Reviewers confirmed none',
};

export const MATRIX_ROWS: MatrixRow[] = ['confirmed', 'none_confirmed'];

/** The matrix's columns, left to right. A failed search is not a column: it is not scored. */
export const MATRIX_COLUMNS: Outcome[] = ['right', 'wrong', 'needs_review', 'missed', 'correct_none'];

/**
 * Whether a dataset can land in this cell at all. A right pick makes the
 * dataset one with a confirmed paper, and "missed" / "correctly none" each
 * belong to one row.
 */
export function cellPossible(row: MatrixRow, outcome: Outcome): boolean {
  if (row === 'confirmed') return outcome !== 'correct_none';
  return outcome !== 'right' && outcome !== 'missed';
}

export function cellCount(matrix: ConfusionMatrix | undefined, row: MatrixRow, outcome: Outcome): number {
  return matrix?.[row]?.[outcome] ?? 0;
}

/** Datasets in a row that were scored (failed searches are left out). */
export function rowTotal(matrix: ConfusionMatrix | undefined, row: MatrixRow): number {
  return MATRIX_COLUMNS.reduce((sum, outcome) => sum + cellCount(matrix, row, outcome), 0);
}

/** A 0-1 ratio as "94.7%"; an em dash when there is nothing to show. */
export function pct(value: number | null | undefined, digits = 1): string {
  if (typeof value !== 'number' || !Number.isFinite(value)) return '—';
  return `${(value * 100).toFixed(digits)}%`;
}

/** "63.2% to 96.5%", or one figure when both ends are the same. */
export function pctRange(min: number | null | undefined, max: number | null | undefined): string {
  if (typeof min !== 'number' || typeof max !== 'number') return '—';
  return min === max ? pct(min) : `${pct(min)} to ${pct(max)}`;
}

export function formatCost(usd: number | null | undefined): string {
  if (typeof usd !== 'number') return '—';
  return usd > 0 && usd < 0.01 ? '<$0.01' : `$${usd.toFixed(2)}`;
}

/** 483 -> "8 min 3 s"; 45 -> "45 s". */
export function formatDuration(seconds: number | null | undefined): string {
  if (typeof seconds !== 'number' || seconds < 0) return '—';
  const s = Math.round(seconds);
  if (s < 60) return `${s} s`;
  const minutes = Math.floor(s / 60);
  const rest = s % 60;
  if (minutes < 60) return rest ? `${minutes} min ${rest} s` : `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  return minutes % 60 ? `${hours} h ${minutes % 60} min` : `${hours} h`;
}

export function formatDateTime(value: string | null | undefined): string {
  if (!value) return '—';
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return value;
  return d.toLocaleString(undefined, { year: 'numeric', month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
}

/** The run opened by default: the newest that finished, else the newest of any state. */
export function defaultRunId(runs: Array<{ id: number; status?: string }>): number | null {
  if (runs.length === 0) return null;
  return (runs.find((r) => r.status === 'finished') ?? runs[0]).id;
}

export interface ResultFilter {
  /** 'all', or one outcome. */
  outcome: Outcome | 'all';
  /** Null for either row. */
  row: MatrixRow | null;
  search: string;
}

export const NO_FILTER: ResultFilter = { outcome: 'all', row: null, search: '' };

/** The datasets a filter keeps. The search looks at the dataset id and title and at the picked paper. */
export function filterResults(results: PrimaryPaperResult[], filter: ResultFilter): PrimaryPaperResult[] {
  const needle = filter.search.trim().toLowerCase();
  return results.filter((r) => {
    if (filter.outcome !== 'all' && r.outcome !== filter.outcome) return false;
    if (filter.row && r.row !== filter.row) return false;
    if (!needle) return true;
    return [r.dataset_id, r.item_id, r.title, r.answer, r.pick?.title]
      .some((field) => (field || '').toLowerCase().includes(needle));
  });
}

export function outcomeCounts(results: PrimaryPaperResult[]): Partial<Record<Outcome, number>> {
  const counts: Partial<Record<Outcome, number>> = {};
  for (const r of results) {
    if (r.outcome) counts[r.outcome] = (counts[r.outcome] ?? 0) + 1;
  }
  return counts;
}

/** What the reviewers said about a dataset's papers, in a few words. */
export function reviewerSummary(calls: Record<string, string> | undefined): {
  primary: string[];
  notPrimary: number;
  unsure: number;
} {
  const entries = Object.entries(calls ?? {});
  return {
    primary: entries.filter(([, call]) => call === 'primary').map(([doi]) => doi),
    notPrimary: entries.filter(([, call]) => call === 'not_primary').length,
    unsure: entries.filter(([, call]) => call === 'unsure').length,
  };
}

/** "DANDI:000020" -> "000020". */
export function datasetIdOf(result: Pick<PrimaryPaperResult, 'dataset_id' | 'item_id'>): string {
  if (result.dataset_id) return result.dataset_id;
  const at = result.item_id.indexOf(':');
  return at >= 0 ? result.item_id.slice(at + 1) : result.item_id;
}
