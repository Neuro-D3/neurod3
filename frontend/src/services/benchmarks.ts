/**
 * The Benchmarks tab's API (api/benchmarks.py): read-only, and behind the same
 * reviewer sign-in as the review tab. Runs are started from Airflow or the
 * command line, never from the site.
 */
import { request } from './review';

/** What a dataset's result is, once scored against the reviewers' calls. */
export type Outcome = 'right' | 'wrong' | 'needs_review' | 'missed' | 'correct_none' | 'error';

/** The two rows of the confusion matrix: did reviewers confirm a paper for the dataset? */
export type MatrixRow = 'confirmed' | 'none_confirmed';

export type ConfusionMatrix = Record<MatrixRow, Partial<Record<Outcome, number>>>;

/** A run's scores (airflow/dags/evals/primary_paper/scoring.py). Ratios are 0-1, or null with nothing to divide by. */
export interface PrimaryPaperMetrics {
  matrix?: ConfusionMatrix;
  datasets?: number;
  scored?: number;
  errors?: number;
  tp?: number;
  fp?: number;
  fn?: number;
  tn?: number;
  needs_review?: number;
  picks?: number;
  picks_judged?: number;
  precision?: number | null;
  precision_min?: number | null;
  precision_max?: number | null;
  recall?: number | null;
  recall_max?: number | null;
  f1?: number | null;
  confirmed_datasets?: number;
  none_confirmed_datasets?: number;
  diagnostics?: {
    confirmed_paper_lost_at?: { search_never_found?: number; found_not_picked?: number };
    pick_found_by?: Partial<Record<Outcome, Record<string, number>>>;
    by_search_status?: Record<string, number>;
  };
}

export interface PrimaryPaperRun {
  id: number;
  run_group: string;
  model: string | null;
  reasoning_effort: string | null;
  prompt_version: number | null;
  status: 'running' | 'finished' | 'failed';
  started_at: string;
  finished_at: string | null;
  started_by: string | null;
  items: number | null;
  cost_usd: number | null;
  seconds: number | null;
  metrics: PrimaryPaperMetrics | null;
  error: string | null;
}

export interface BenchmarkCandidate {
  doi: string;
  title?: string | null;
  year?: number | null;
  found_by?: string[] | null;
  llm_verdict?: string | null;
  is_llm_choice?: boolean;
}

/** One dataset in a run. */
export interface PrimaryPaperResult {
  item_id: string;
  dataset_id?: string;
  source?: string;
  title?: string | null;
  /** The DOI the search picked, or null when it picked none. */
  answer: string | null;
  outcome: Outcome | null;
  row?: MatrixRow;
  /** The search's own result: proposed, none_chosen, no_candidates or error. */
  status?: string;
  pick?: BenchmarkCandidate | null;
  confidence?: number | null;
  reasoning?: string | null;
  candidates?: BenchmarkCandidate[];
  /** The reviewers' calls on this dataset's papers: DOI to primary / not_primary / unsure. */
  reviewer_calls?: Record<string, string>;
  reviewer_primary?: string[];
  reviewer_primary_found?: string[];
  /** For a dataset whose confirmed paper was not picked: the stage that lost it. */
  lost_at?: 'search_never_found' | 'found_not_picked' | null;
  memory_outcome?: string | null;
  cost_usd: number | null;
  error: string | null;
}

export interface ReuseRun {
  id: number;
  run_id: string;
  started_at: string | null;
  finished_at: string | null;
  pair_set: string | null;
  model: string | null;
  reasoning_effort: string | null;
  dry_run: boolean | null;
  passed: boolean | null;
  failures: string[] | null;
  metrics: {
    pairs?: number;
    labelled?: number;
    reuse_recall?: number | null;
    false_reuse_rate?: number | null;
    text_coverage?: number | null;
    accuracy?: number | null;
  } | null;
  total_tokens: number | null;
}

interface BenchmarkBase {
  key: string;
  title: string;
  description: string;
  /** The Airflow DAG that starts a run. */
  started_with: string;
}

export type Benchmark =
  | (BenchmarkBase & { kind: 'confusion_matrix'; runs: PrimaryPaperRun[] })
  | (BenchmarkBase & { kind: 'reuse_classification'; runs: ReuseRun[] });

export const fetchBenchmarks = () => request<{ benchmarks: Benchmark[] }>('/api/benchmarks');

export const fetchPrimaryPaperRun = (runId: number) =>
  request<{ run: PrimaryPaperRun; results: PrimaryPaperResult[] }>(`/api/benchmarks/primary_paper/runs/${runId}`);
