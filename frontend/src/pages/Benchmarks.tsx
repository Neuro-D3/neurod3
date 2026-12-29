import React, { useEffect, useMemo, useState } from 'react';
import { Spinner } from '../components/Loading';
import { PAGE_CLASS, ReviewerGate } from '../components/ReviewerGate';
import { Button, Eyebrow, INPUT_CLASS, Note, Tag, cx } from '../components/ui';
import {
  Benchmark,
  fetchBenchmarks,
  fetchPrimaryPaperRun,
  MatrixRow,
  Outcome,
  PrimaryPaperResult,
  PrimaryPaperRun,
  ReuseRun,
} from '../services/benchmarks';
import {
  cellCount,
  cellPossible,
  datasetIdOf,
  defaultRunId,
  filterResults,
  formatCost,
  formatDateTime,
  formatDuration,
  MATRIX_COLUMNS,
  MATRIX_ROWS,
  NO_FILTER,
  OUTCOME_HINT,
  OUTCOME_LABEL,
  outcomeCounts,
  pct,
  pctRange,
  ResultFilter,
  resultState,
  reviewerSummary,
  ROW_LABEL,
  rowTotal,
  STATE_HINT,
  STATE_LABEL,
  STATE_TONE,
} from '../utils/benchmarks';
import { doiUrl } from '../utils/doi';
import { FOUND_BY_LABEL } from '../utils/reviewPage';
import { plural } from '../utils/reuseMetrics';

/**
 * The "Benchmarks" tab of the Paper Mapping dashboard.
 *
 * A benchmark scores a part of the pipeline against answers a person gave
 * (airflow/dags/evals/). This tab lists each benchmark's runs and, for the
 * primary-paper search, a run's confusion matrix, its precision, recall and
 * F1, and every dataset's result. It is read-only: a run is started from
 * Airflow, because each one costs money. Behind the reviewer sign-in, like
 * the review tab.
 */

const TAB = 'benchmarks';

function viewFromUrl(): { benchmark: string | null; run: number | null } {
  const p = new URLSearchParams(window.location.search);
  const run = Number(p.get('run'));
  return { benchmark: p.get('benchmark'), run: Number.isInteger(run) && run > 0 ? run : null };
}

function writeViewToUrl(view: { benchmark: string | null; run: number | null }) {
  const p = new URLSearchParams(window.location.search);
  p.set('tab', TAB);
  if (view.benchmark) p.set('benchmark', view.benchmark);
  else p.delete('benchmark');
  if (view.run) p.set('run', String(view.run));
  else p.delete('run');
  const next = `${window.location.pathname}?${p.toString()}`;
  if (next !== window.location.pathname + window.location.search) window.history.replaceState(null, '', next);
}

export default function Benchmarks() {
  return (
    <ReviewerGate tab={TAB} about="This tab shows how the pipeline's AI steps score against answers reviewers gave by hand.">
      {({ login, signOut }) => <BenchmarksWorkspace login={login} onSignOut={signOut} />}
    </ReviewerGate>
  );
}

function BenchmarksWorkspace({ login, onSignOut }: { login: string; onSignOut: () => void }) {
  const [initial] = useState(viewFromUrl);
  const [benchmarks, setBenchmarks] = useState<Benchmark[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [benchmarkKey, setBenchmarkKey] = useState<string | null>(initial.benchmark);
  const [runId, setRunId] = useState<number | null>(initial.run);

  useEffect(() => {
    let cancelled = false;
    fetchBenchmarks()
      .then((r) => !cancelled && (setBenchmarks(r.benchmarks), setError(null)))
      .catch((e) => !cancelled && setError(e.message));
    return () => {
      cancelled = true;
    };
  }, []);

  const benchmark = useMemo(
    () => benchmarks?.find((b) => b.key === benchmarkKey) ?? benchmarks?.[0] ?? null,
    [benchmarks, benchmarkKey],
  );

  // The run on show: the one in the URL while it exists, else the newest finished run.
  const shownRunId = useMemo(() => {
    if (!benchmark || benchmark.kind !== 'confusion_matrix') return null;
    return benchmark.runs.some((r) => r.id === runId) ? runId : defaultRunId(benchmark.runs);
  }, [benchmark, runId]);

  useEffect(() => {
    if (benchmarks) writeViewToUrl({ benchmark: benchmark?.key ?? null, run: shownRunId });
  }, [benchmarks, benchmark, shownRunId]);

  return (
    <>
      {/* The same band as the review tab: sticky under the masthead from md up. */}
      <div className="border-b border-line bg-surface md:sticky md:top-[var(--masthead-h)] md:z-30">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center gap-x-5 gap-y-2.5 px-4 py-2.5 sm:px-6 lg:px-8">
          <div className="flex min-w-0 flex-wrap items-center gap-1.5" role="group" aria-label="Benchmark">
            <Eyebrow className="mr-0.5">Benchmark</Eyebrow>
            {(benchmarks ?? []).map((b) => (
              <Button
                key={b.key}
                size="sm"
                variant={benchmark?.key === b.key ? 'primary' : 'ghost'}
                aria-pressed={benchmark?.key === b.key}
                onClick={() => {
                  setBenchmarkKey(b.key);
                  setRunId(null);
                }}
              >
                {b.title}
                <span className="tabular-nums opacity-70">{b.runs.length}</span>
              </Button>
            ))}
          </div>
          <span className="ml-auto flex items-center gap-2 text-[13px] text-muted">
            Signed in as <span className="font-bold text-ink">{login}</span>
            <button type="button" className="text-link hover:underline" onClick={onSignOut}>
              Sign out
            </button>
          </span>
        </div>
      </div>

      <div className={cx(PAGE_CLASS, 'flex flex-col gap-4')}>
        {error ? <div className="rounded-md border border-danger bg-danger-tint px-4 py-3 text-sm text-danger-ink">{error}</div> : null}
        {!benchmarks && !error ? (
          <div className="flex items-center gap-2 py-10 text-sm text-muted">
            <Spinner /> Loading benchmarks…
          </div>
        ) : null}
        {benchmark ? (
          <>
            <div className="flex flex-col gap-1">
              <h2 className="m-0 text-[22px] font-bold leading-tight text-ink">{benchmark.title}</h2>
              <p className="m-0 max-w-3xl text-sm leading-relaxed text-ink-2">{benchmark.description}</p>
            </div>
            {benchmark.runs.length === 0 ? (
              <div className="rounded-md border border-line bg-surface px-4 py-3 text-sm text-ink-2">
                No runs yet. A run is started in Airflow, with the <code>{benchmark.started_with}</code> DAG.
              </div>
            ) : benchmark.kind === 'confusion_matrix' ? (
              <>
                <PrimaryPaperRuns runs={benchmark.runs} selected={shownRunId} onSelect={setRunId} />
                {shownRunId ? <PrimaryPaperRunDetail key={shownRunId} runId={shownRunId} /> : null}
              </>
            ) : (
              <ReuseRuns runs={benchmark.runs} startedWith={benchmark.started_with} />
            )}
          </>
        ) : null}
      </div>
    </>
  );
}

/* ───────────────────────── Shared pieces ───────────────────────── */

const SECTION_CLASS = 'min-w-0 rounded-md border border-line bg-surface shadow-card';

/** The tint of a matrix cell: the same colours as the result tags in the dataset list. */
const CELL_TONE: Record<Outcome, string> = {
  right: 'bg-reuse-tint text-reuse-ink',
  wrong: 'bg-danger-tint text-danger-ink',
  needs_review: 'bg-warn-tint text-warn-ink',
  missed: 'bg-tan-tint text-tan-ink',
  correct_none: 'bg-neither-tint text-neither-ink',
  error: 'bg-neither-tint text-neither-ink',
};
const TH = 'px-3 py-2 font-bold';
const TD = 'px-3 py-2.5';

function SectionHead({ title, children }: { title: React.ReactNode; children?: React.ReactNode }) {
  return (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-2 border-b border-line-2 px-4 py-3">
      <h3 className="m-0 text-[15px] font-bold text-ink">{title}</h3>
      {children}
    </div>
  );
}

function ScoreTile({ label, value, children }: { label: string; value: React.ReactNode; children: React.ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-[3px] bg-surface p-3">
      <dt className="text-[11px] font-bold uppercase tracking-[0.06em] text-muted">{label}</dt>
      <dd className="m-0 flex flex-col gap-0.5">
        <span className="text-[32px] font-bold leading-[1.05] tabular-nums text-ink">{value}</span>
        <span className="text-[12.5px] leading-snug text-ink-3">{children}</span>
      </dd>
    </div>
  );
}

function RunStatus({ status, error }: { status: string; error?: string | null }) {
  if (status === 'finished') return null;
  return (
    <Tag tone={status === 'failed' ? 'danger' : 'warn'} title={error || undefined} className="ml-2">
      {status === 'failed' ? 'Did not finish' : 'Running'}
    </Tag>
  );
}

/* ───────────────────────── Primary-paper search ───────────────────────── */

function PrimaryPaperRuns({
  runs,
  selected,
  onSelect,
}: {
  runs: PrimaryPaperRun[];
  selected: number | null;
  onSelect: (id: number) => void;
}) {
  return (
    <section className={SECTION_CLASS} aria-label="Benchmark runs">
      <SectionHead title={<>Runs · <span className="tabular-nums">{runs.length}</span></>}>
        <Note className="!text-[12.5px]">One row per model per run. Select a run to see its matrix.</Note>
      </SectionHead>
      <div className="overflow-x-auto">
        <table className="w-full min-w-[780px] border-collapse text-left text-[13px]">
          <thead>
            <tr className="border-b border-line-2 text-[11px] uppercase tracking-[0.06em] text-muted">
              <th className={cx(TH, 'pl-4')}>Started</th>
              <th className={TH}>Model</th>
              <th className={cx(TH, 'text-right')}>Datasets</th>
              <th
                className={cx(TH, 'text-right')}
                title="Of the picks a reviewer has judged, the share that are right. Beneath it, where precision can end up once every pick is judged"
              >
                Precision
              </th>
              <th className={cx(TH, 'text-right')} title="Of the datasets with a confirmed paper, the share where the search picked it">Recall</th>
              <th className={cx(TH, 'text-right')}>F1</th>
              <th className={cx(TH, 'text-right')} title="Picks no reviewer has judged yet">Needs review</th>
              <th className={cx(TH, 'text-right')}>Cost</th>
              <th className={cx(TH, 'pr-4 text-right')}>Time</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-line-2">
            {runs.map((run) => {
              const m = run.metrics ?? {};
              const active = run.id === selected;
              return (
                <tr
                  key={run.id}
                  tabIndex={0}
                  aria-selected={active}
                  onClick={() => onSelect(run.id)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                      e.preventDefault();
                      onSelect(run.id);
                    }
                  }}
                  className={cx('cursor-pointer align-top hover:bg-panel focus:bg-panel focus:outline-none', active && 'bg-panel shadow-[inset_3px_0_0] shadow-accent')}
                >
                  <td className={cx(TD, 'whitespace-nowrap pl-4 text-ink-2')}>{formatDateTime(run.started_at)}</td>
                  <td className={cx(TD, 'font-bold text-ink')}>
                    <span className="whitespace-nowrap font-mono text-[12.5px]">{run.model || '—'}</span>
                    <RunStatus status={run.status} error={run.error} />
                  </td>
                  <td className={cx(TD, 'text-right tabular-nums text-ink-2')}>{run.items ?? '—'}</td>
                  <td className={cx(TD, 'text-right tabular-nums')}>
                    <span className="block font-bold text-ink">{pct(m.precision)}</span>
                    {m.needs_review ? (
                      <span className="block whitespace-nowrap text-[11.5px] text-muted">{pctRange(m.precision_min, m.precision_max)}</span>
                    ) : null}
                  </td>
                  <td className={cx(TD, 'text-right font-bold tabular-nums text-ink')}>{pct(m.recall)}</td>
                  <td className={cx(TD, 'text-right font-bold tabular-nums text-ink')}>{pct(m.f1)}</td>
                  <td className={cx(TD, 'text-right tabular-nums text-ink-2')}>{m.needs_review ?? '—'}</td>
                  <td className={cx(TD, 'text-right tabular-nums text-ink-2')}>{formatCost(run.cost_usd)}</td>
                  <td className={cx(TD, 'whitespace-nowrap pr-4 text-right tabular-nums text-muted')}>{formatDuration(run.seconds)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function PrimaryPaperRunDetail({ runId }: { runId: number }) {
  const [data, setData] = useState<{ run: PrimaryPaperRun; results: PrimaryPaperResult[] } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [filter, setFilter] = useState<ResultFilter>(NO_FILTER);
  const [open, setOpen] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    fetchPrimaryPaperRun(runId)
      .then((r) => !cancelled && setData(r))
      .catch((e) => !cancelled && setError(e.message));
    return () => {
      cancelled = true;
    };
  }, [runId]);

  const shown = useMemo(() => (data ? filterResults(data.results, filter) : []), [data, filter]);
  const counts = useMemo(() => (data ? outcomeCounts(data.results) : {}), [data]);

  if (error) return <div className="rounded-md border border-danger bg-danger-tint px-4 py-3 text-sm text-danger-ink">{error}</div>;
  if (!data) {
    return (
      <div className="flex items-center gap-2 py-6 text-sm text-muted">
        <Spinner /> Loading the run…
      </div>
    );
  }

  const { run, results } = data;
  const m = run.metrics ?? {};
  const lost = m.diagnostics?.confirmed_paper_lost_at ?? {};
  const pickCell = (row: MatrixRow, outcome: Outcome) =>
    setFilter((f) => (f.row === row && f.outcome === outcome ? NO_FILTER : { ...NO_FILTER, row, outcome }));

  return (
    <>
      <section className={SECTION_CLASS} aria-label="Scores of the selected run">
        <SectionHead
          title={
            <>
              {formatDateTime(run.started_at)} · <span className="font-mono text-[13.5px]">{run.model}</span>
              <RunStatus status={run.status} error={run.error} />
            </>
          }
        >
          <Note className="!text-[12.5px]">
            {plural(m.datasets ?? results.length, 'dataset', 'datasets')} · {formatCost(run.cost_usd)} · {formatDuration(run.seconds)}
            {run.reasoning_effort ? ` · reasoning ${run.reasoning_effort}` : ''}
          </Note>
        </SectionHead>
        {run.status === 'failed' && run.error ? (
          <div className="border-b border-line-2 bg-danger-tint px-4 py-2 text-[13px] text-danger-ink">This run did not finish: {run.error}</div>
        ) : null}
        <div className="flex flex-col gap-4 p-4">
          {/* Hairlines come from the gap, so the tiles read right in two columns (phone) and in four. */}
          <dl className="m-0 grid grid-cols-2 gap-px overflow-hidden rounded-[5px] border border-line-2 bg-line-2 md:grid-cols-4">
            <ScoreTile label="Precision" value={pct(m.precision)}>
              {m.tp ?? 0} right of the {m.picks_judged ?? 0} judged picks. Range {pctRange(m.precision_min, m.precision_max)} until all{' '}
              {m.picks ?? 0} picks are judged.
            </ScoreTile>
            <ScoreTile label="Recall" value={pct(m.recall)}>
              {m.tp ?? 0} of the {m.confirmed_datasets ?? 0} datasets with a confirmed paper
              {m.recall_max != null && m.recall_max !== m.recall ? `; up to ${pct(m.recall_max)}` : ''}.
            </ScoreTile>
            <ScoreTile label="F1" value={pct(m.f1)}>
              Precision and recall in one figure.
            </ScoreTile>
            <ScoreTile label="Needs review" value={m.needs_review ?? 0}>
              Picks no reviewer has judged. Not counted as right or wrong yet.
            </ScoreTile>
          </dl>

          <div className="overflow-x-auto">
            <table className="w-full min-w-[560px] border-collapse text-[13px]" aria-label="Confusion matrix">
              <thead>
                <tr className="text-[11px] uppercase tracking-[0.06em] text-muted">
                  <th className="px-3 py-2 text-left font-bold">What the reviewers found</th>
                  {MATRIX_COLUMNS.map((outcome) => (
                    <th key={outcome} className="px-3 py-2 text-center font-bold" title={OUTCOME_HINT[outcome]}>
                      {OUTCOME_LABEL[outcome]}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {MATRIX_ROWS.map((row) => (
                  <tr key={row} className="border-t border-line-2">
                    <th scope="row" className="px-3 py-2 text-left font-bold text-ink md:whitespace-nowrap">
                      {ROW_LABEL[row]} <span className="font-normal tabular-nums text-muted">({rowTotal(m.matrix, row)})</span>
                    </th>
                    {MATRIX_COLUMNS.map((outcome) => {
                      if (!cellPossible(row, outcome)) {
                        return <td key={outcome} className="px-3 py-2 text-center text-line" aria-label="Not possible">·</td>;
                      }
                      const n = cellCount(m.matrix, row, outcome);
                      const active = filter.row === row && filter.outcome === outcome;
                      return (
                        <td key={outcome} className="px-2 py-1.5 text-center">
                          <button
                            type="button"
                            disabled={n === 0}
                            aria-pressed={active}
                            title={`${ROW_LABEL[row]}, ${OUTCOME_LABEL[outcome].toLowerCase()}: show these datasets`}
                            onClick={() => pickCell(row, outcome)}
                            className={cx(
                              'h-11 w-full min-w-[60px] rounded-[5px] border text-[20px] font-bold tabular-nums transition-shadow',
                              n === 0 ? 'cursor-default border-line-2 bg-surface text-line' : cx('border-transparent hover:shadow-card', CELL_TONE[outcome]),
                              active && '!border-accent shadow-[inset_0_0_0_1px] shadow-accent',
                            )}
                          >
                            {n}
                          </button>
                        </td>
                      );
                    })}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="flex flex-col gap-1.5">
            <p className="m-0 text-[13px] text-ink-2">
              <span className="font-bold text-ink">True positives</span> {m.tp ?? 0} ·{' '}
              <span className="font-bold text-ink">False positives</span> {m.fp ?? 0} ·{' '}
              <span className="font-bold text-ink">False negatives</span> {m.fn ?? 0} ·{' '}
              <span className="font-bold text-ink">True negatives</span> {m.tn ?? 0}
              {m.errors ? (
                <>
                  {' '}· <span className="font-bold text-ink">Search failed</span> {m.errors} (not scored)
                </>
              ) : null}
            </p>
            {(lost.search_never_found ?? 0) + (lost.found_not_picked ?? 0) > 0 ? (
              <p className="m-0 text-[13px] text-ink-2">
                Where a confirmed paper was not picked: the search never found it for {lost.search_never_found ?? 0}, and found it
                without picking it for {lost.found_not_picked ?? 0}.
              </p>
            ) : null}
            <Note>
              The search runs with the reviewers' calls hidden. A wrong pick on a dataset with a confirmed paper counts as a false
              positive and a false negative. A pick nobody has judged is left out of precision until a reviewer judges it.
            </Note>
          </div>
        </div>
      </section>

      <section className={SECTION_CLASS} aria-label="Datasets in the selected run">
        <SectionHead
          title={
            <>
              Datasets · <span className="tabular-nums">{shown.length}</span>
              {shown.length !== results.length ? <span className="font-normal text-muted"> of {results.length}</span> : null}
            </>
          }
        >
          <label className="flex items-center gap-1.5">
            <Eyebrow>Result</Eyebrow>
            <select
              className={cx(INPUT_CLASS, 'h-8 text-[13px]')}
              aria-label="Filter datasets by result"
              value={filter.outcome}
              onChange={(e) => setFilter((f) => ({ ...f, row: null, outcome: e.target.value as ResultFilter['outcome'] }))}
            >
              <option value="all">All ({results.length})</option>
              {(Object.keys(OUTCOME_LABEL) as Outcome[]).map((outcome) => (
                <option key={outcome} value={outcome}>
                  {OUTCOME_LABEL[outcome]} ({counts[outcome] ?? 0})
                </option>
              ))}
              {counts.unscored ? <option value="unscored">{STATE_LABEL.unscored} ({counts.unscored})</option> : null}
            </select>
          </label>
          {filter.row ? (
            <span className="flex items-center gap-1.5 text-[13px] text-ink-2">
              {ROW_LABEL[filter.row]}
              <button type="button" className="text-link hover:underline" onClick={() => setFilter((f) => ({ ...f, row: null }))}>
                clear
              </button>
            </span>
          ) : null}
          <label className="relative ml-auto block w-full md:w-72">
            <span className="sr-only">Search datasets</span>
            <input
              className={`${INPUT_CLASS} h-8 w-full text-[13px]`}
              placeholder="Search dataset id, title, paper"
              value={filter.search}
              onChange={(e) => setFilter((f) => ({ ...f, search: e.target.value }))}
            />
          </label>
        </SectionHead>
        <div className="overflow-x-auto">
          <table className="w-full min-w-[860px] border-collapse text-left text-[13px]">
            <thead>
              <tr className="border-b border-line-2 text-[11px] uppercase tracking-[0.06em] text-muted">
                <th className={cx(TH, 'pl-4')}>Dataset</th>
                <th className={TH}>Result</th>
                <th className={TH}>The search picked</th>
                <th className={cx(TH, 'text-right')} title="The model's confidence in its pick, 1-10">Conf.</th>
                <th className={cx(TH, 'pr-4')}>The reviewers said</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-line-2">
              {shown.map((r) => (
                <ResultRow key={r.item_id} result={r} open={open === r.item_id} onToggle={() => setOpen((o) => (o === r.item_id ? null : r.item_id))} />
              ))}
              {shown.length === 0 ? (
                <tr>
                  <td colSpan={5} className="px-4 py-6 text-sm text-muted">
                    No dataset matches.
                  </td>
                </tr>
              ) : null}
            </tbody>
          </table>
        </div>
      </section>
    </>
  );
}

function DoiLink({ doi }: { doi: string }) {
  return (
    <a href={doiUrl(doi)} target="_blank" rel="noopener noreferrer" className="break-all font-mono text-[12px] text-link hover:underline" onClick={(e) => e.stopPropagation()}>
      {doi}
    </a>
  );
}

function ResultRow({ result, open, onToggle }: { result: PrimaryPaperResult; open: boolean; onToggle: () => void }) {
  const reviewers = reviewerSummary(result.reviewer_calls);
  const outcome = resultState(result);
  return (
    <>
      <tr
        tabIndex={0}
        aria-expanded={open}
        onClick={onToggle}
        onKeyDown={(e) => {
          if ((e.key === 'Enter' || e.key === ' ') && e.target === e.currentTarget) {
            e.preventDefault();
            onToggle();
          }
        }}
        className={cx('cursor-pointer align-top hover:bg-panel focus:bg-panel focus:outline-none', open && 'bg-panel')}
      >
        <td className={cx(TD, 'max-w-[18rem] pl-4')}>
          <span className="block font-mono text-xs text-ink-3">{datasetIdOf(result)}</span>
          <span className="line-clamp-2 font-bold leading-snug text-ink">{result.title || 'Untitled dataset'}</span>
        </td>
        <td className={TD}>
          <Tag tone={STATE_TONE[outcome]} title={STATE_HINT[outcome]} className="whitespace-nowrap">
            {STATE_LABEL[outcome]}
          </Tag>
          {result.lost_at ? (
            <span className="mt-1 block text-[11.5px] text-muted">
              {result.lost_at === 'search_never_found' ? 'The search never found their paper' : 'Found their paper, did not pick it'}
            </span>
          ) : null}
        </td>
        <td className={cx(TD, 'min-w-[15rem] max-w-[22rem]')}>
          {result.answer ? (
            <>
              <span className="line-clamp-2 leading-snug text-ink-2">
                {result.pick?.title || result.answer}
                {result.pick?.year ? <span className="text-muted"> ({result.pick.year})</span> : null}
              </span>
              <DoiLink doi={result.answer} />
              {result.pick?.found_by?.length ? (
                <span className="mt-0.5 block text-[11.5px] text-muted">{result.pick.found_by.map((f) => FOUND_BY_LABEL[f] || f).join(' · ')}</span>
              ) : null}
            </>
          ) : outcome === 'error' ? (
            <span className="text-muted">{result.error || 'The search did not finish'}</span>
          ) : (
            <span className="text-muted">
              No paper{result.candidates?.length ? `, among ${plural(result.candidates.length, 'candidate', 'candidates')}` : ' (none found)'}
            </span>
          )}
        </td>
        <td className={cx(TD, 'text-right tabular-nums text-ink-2')}>{result.answer && result.confidence != null ? `${result.confidence}/10` : '—'}</td>
        <td className={cx(TD, 'min-w-[16rem] max-w-[22rem] pr-4')}>
          {reviewers.primary.length ? (
            <span className="flex flex-col gap-0.5">
              <span className="text-ink-2">Primary paper:</span>
              {reviewers.primary.map((doi) => (
                <DoiLink key={doi} doi={doi} />
              ))}
            </span>
          ) : (
            <span className="text-ink-2">No primary paper confirmed</span>
          )}
          {reviewers.notPrimary || reviewers.unsure ? (
            <span className="mt-0.5 block text-[11.5px] text-muted">
              {[
                reviewers.notPrimary ? `${plural(reviewers.notPrimary, 'paper', 'papers')} called not primary` : null,
                reviewers.unsure ? `${reviewers.unsure} unsure` : null,
              ]
                .filter(Boolean)
                .join(' · ')}
            </span>
          ) : null}
        </td>
      </tr>
      {open ? (
        <tr className="bg-panel">
          <td colSpan={5} className="px-4 pb-4 pt-1">
            <div className="flex flex-col gap-3 rounded-md border border-line-2 bg-surface p-3">
              {result.reasoning ? (
                <div>
                  <Eyebrow>The model's reasoning</Eyebrow>
                  <p className="m-0 mt-1 text-[13px] leading-relaxed text-ink-2">{result.reasoning}</p>
                </div>
              ) : null}
              {result.candidates?.length ? (
                <div>
                  <Eyebrow>Papers the search weighed · {result.candidates.length}</Eyebrow>
                  <ul className="m-0 mt-1 flex list-none flex-col gap-1.5 p-0">
                    {result.candidates.map((c) => {
                      const call = result.reviewer_calls?.[c.doi.toLowerCase()];
                      return (
                        <li key={c.doi} className="flex flex-wrap items-baseline gap-x-2 gap-y-0.5 text-[13px]">
                          {c.is_llm_choice ? <Tag tone="primary">Picked</Tag> : null}
                          {call ? (
                            <Tag tone={call === 'primary' ? 'reuse' : call === 'not_primary' ? 'danger' : 'warn'}>
                              Reviewers: {call === 'primary' ? 'primary' : call === 'not_primary' ? 'not primary' : 'unsure'}
                            </Tag>
                          ) : null}
                          <span className="text-ink-2">
                            {c.title || c.doi}
                            {c.year ? <span className="text-muted"> ({c.year})</span> : null}
                          </span>
                          <DoiLink doi={c.doi} />
                          <span className="text-[11.5px] text-muted">
                            {[c.llm_verdict ? `model: ${c.llm_verdict}` : null, ...(c.found_by ?? []).map((f) => FOUND_BY_LABEL[f] || f)].filter(Boolean).join(' · ')}
                          </span>
                        </li>
                      );
                    })}
                  </ul>
                </div>
              ) : (
                <Note>The search found no papers for this dataset.</Note>
              )}
            </div>
          </td>
        </tr>
      ) : null}
    </>
  );
}

/* ───────────────────────── Reuse classification ───────────────────────── */

function ReuseRuns({ runs, startedWith }: { runs: ReuseRun[]; startedWith: string }) {
  return (
    <section className={SECTION_CLASS} aria-label="Benchmark runs">
      <SectionHead title={<>Runs · <span className="tabular-nums">{runs.length}</span></>}>
        <Note className="!text-[12.5px]">
          This benchmark keeps its own scores. Each run's disagreements are in the log of its <code>{startedWith}</code> run in Airflow.
        </Note>
      </SectionHead>
      <div className="overflow-x-auto">
        <table className="w-full min-w-[820px] border-collapse text-left text-[13px]">
          <thead>
            <tr className="border-b border-line-2 text-[11px] uppercase tracking-[0.06em] text-muted">
              <th className={cx(TH, 'pl-4')}>Started</th>
              <th className={TH}>Model</th>
              <th className={TH}>Pair set</th>
              <th className={cx(TH, 'text-right')}>Pairs</th>
              <th className={cx(TH, 'text-right')} title="Of the pairs reviewers confirmed as reuse, the share the classifier labelled reuse">Reuse found</th>
              <th className={cx(TH, 'text-right')} title="Of the pairs reviewers rejected, the share the classifier still labelled reuse">False reuse</th>
              <th className={cx(TH, 'text-right')} title="Share of pairs whose full text could be read">Text read</th>
              <th className={cx(TH, 'text-right')}>Accuracy</th>
              <th className={cx(TH, 'pr-4')}>Result</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-line-2">
            {runs.map((run) => {
              const m = run.metrics ?? {};
              return (
                <tr key={run.id} className="align-top">
                  <td className={cx(TD, 'whitespace-nowrap pl-4 text-ink-2')}>{formatDateTime(run.started_at)}</td>
                  <td className={cx(TD, 'whitespace-nowrap font-mono text-[12.5px] font-bold text-ink')}>{run.model || '—'}</td>
                  <td className={cx(TD, 'text-ink-2')}>{run.pair_set || '—'}</td>
                  <td className={cx(TD, 'text-right tabular-nums text-ink-2')}>{m.pairs ?? '—'}</td>
                  <td className={cx(TD, 'text-right font-bold tabular-nums text-ink')}>{pct(m.reuse_recall)}</td>
                  <td className={cx(TD, 'text-right font-bold tabular-nums text-ink')}>{pct(m.false_reuse_rate)}</td>
                  <td className={cx(TD, 'text-right tabular-nums text-ink-2')}>{pct(m.text_coverage)}</td>
                  <td className={cx(TD, 'text-right tabular-nums text-ink-2')}>{pct(m.accuracy)}</td>
                  <td className={cx(TD, 'pr-4')}>
                    {run.dry_run ? (
                      <Tag tone="neutral" title="A dry run reads the papers and makes no AI calls" className="whitespace-nowrap">Dry run</Tag>
                    ) : run.passed == null ? (
                      <span className="text-muted">—</span>
                    ) : (
                      <Tag tone={run.passed ? 'reuse' : 'danger'} title={(run.failures ?? []).join('; ') || undefined}>
                        {run.passed ? 'Passed' : 'Failed'}
                      </Tag>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}
