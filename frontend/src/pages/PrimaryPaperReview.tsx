import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Spinner } from '../components/Loading';
import { Button, ButtonLink, Chip, Eyebrow, INPUT_CLASS, Note, Tag, TagTone, cx } from '../components/ui';
import { doiUrl } from '../utils/doi';
import { plural } from '../utils/reuseMetrics';
import { reviewerName } from '../utils/reviewers';
import { clampPage, rowKeyOpens, tabWrapTarget } from '../utils/reviewPage';
import {
  addReviewPaper,
  AuthConfig,
  consumeAuthFragment,
  devLogin,
  fetchAuthConfig,
  fetchMe,
  fetchReview,
  fetchReviews,
  getToken,
  githubSignInUrl,
  markNoPrimaryPaper,
  ReviewApiError,
  ReviewCall,
  ReviewCandidate,
  ReviewDetail,
  ReviewList,
  ReviewListItem,
  ReviewStatus,
  setReviewCall,
  setToken,
} from '../services/review';

/**
 * The "Primary paper review" tab of the Paper Mapping dashboard.
 *
 * The weekly primary_paper_search DAG proposes a primary paper for each
 * dataset whose archive names none; here an allowlisted reviewer, signed in
 * with GitHub, confirms or rejects each paper. A confirmed paper is mapped by
 * the primary_paper_apply DAG. The whole tab is behind the sign-in: nothing is
 * fetched until the API accepts the reviewer.
 */

const SOURCE = 'DANDI';
const ARCHIVES = ['DANDI', 'OpenNeuro', 'CRCNS', 'SPARC'];
/** The archive filter: one archive, or 'all'. */
type ArchiveKey = string;

/** An open review: which archive and dataset. */
interface OpenReview {
  source: string;
  id: string;
}

/** ?dataset= is "000021" (in the chosen archive) or "DANDI:000021" (needed when the archive is 'all'). */
function parseDataset(value: string | null, archive: ArchiveKey): OpenReview | null {
  if (!value) return null;
  const [a, b] = value.includes(':') ? value.split(':', 2) : [archive, value];
  const source = ARCHIVES.find((x) => x.toLowerCase() === a.toLowerCase());
  return source && b ? { source, id: b } : null;
}

/**
 * The view the URL asks for: ?archive=DANDI&status=waiting (a FILTERS key),
 * as linked from the Paper Mapping card. Unknown values fall back.
 */
function viewFromUrl(): { archive: ArchiveKey; filter: string; dataset: OpenReview | null; sort: SortKey } {
  const q = new URLSearchParams(window.location.search);
  const asked = (q.get('archive') || '').toLowerCase();
  const archive = asked === 'all' ? 'all' : ARCHIVES.find((a) => a.toLowerCase() === asked) ?? SOURCE;
  const status = q.get('status') || '';
  const sort = (SORTS.find((x) => x.key === q.get('sort'))?.key ?? 'status') as SortKey;
  return {
    archive,
    filter: FILTERS.some((f) => f.key === status) ? status : 'to_review',
    dataset: parseDataset(q.get('dataset'), archive),
    sort,
  };
}

/** Keep the view in the URL (replacing, not pushing), so it can be linked and survives sign-in. */
function writeViewToUrl(view: { archive: ArchiveKey; filter: string; dataset: OpenReview | null; sort: SortKey }) {
  const q = new URLSearchParams(window.location.search);
  q.set('tab', 'review');
  q.set('archive', view.archive);
  q.set('status', view.filter);
  if (view.dataset) q.set('dataset', view.archive === 'all' ? `${view.dataset.source}:${view.dataset.id}` : view.dataset.id);
  else q.delete('dataset');
  if (view.sort !== 'status') q.set('sort', view.sort);
  else q.delete('sort');
  window.history.replaceState(window.history.state, '', `${window.location.pathname}?${q.toString()}`);
}

type SortKey = 'status' | 'confidence' | 'reviewed' | 'dataset';
const SORTS: Array<{ key: SortKey; label: string }> = [
  { key: 'status', label: 'Status' },
  { key: 'confidence', label: 'Confidence' },
  { key: 'reviewed', label: 'Last called' },
  { key: 'dataset', label: 'Dataset ID' },
];
const PAGE_SIZE = 50;
const RETURN_TO = '/paper-mapping?tab=review';

const STATUS_LABEL: Record<ReviewStatus, string> = {
  proposed: 'AI pick',
  none_chosen: 'AI picked none',
  no_candidates: 'No papers found',
  error: 'Search failed',
  unsure: 'Reviewer unsure',
  confirmed: 'Confirmed',
  rejected: 'No primary paper',
};

const STATUS_TONE: Record<ReviewStatus, TagTone> = {
  proposed: 'warn',
  none_chosen: 'neutral',
  no_candidates: 'neutral',
  error: 'danger',
  unsure: 'tan',
  confirmed: 'reuse',
  rejected: 'mention',
};

/**
 * The status filter. Each entry is one status under the name its tag has
 * (STATUS_LABEL), except "Needs review", which adds up the three that
 * wait for a person. An entry with `call` lists instead the datasets that
 * have a paper with that call, whatever their status.
 */
const FILTERS: Array<{ key: string; label: string; statuses: ReviewStatus[]; call?: ReviewCall }> = [
  { key: 'to_review', label: 'AI pick', statuses: ['proposed'] },
  { key: 'none_chosen', label: 'AI picked none', statuses: ['none_chosen'] },
  { key: 'unsure', label: 'Reviewer unsure', statuses: ['unsure'] },
  // The three above together: what the Paper Mapping card counts as "needs review".
  { key: 'waiting', label: 'Needs review', statuses: ['proposed', 'unsure', 'none_chosen'] },
  { key: 'no_candidates', label: 'No papers found', statuses: ['no_candidates'] },
  { key: 'confirmed', label: 'Confirmed', statuses: ['confirmed'] },
  { key: 'rejected', label: 'No primary paper', statuses: ['rejected'] },
  // Every paper someone called not primary, with who called it, including
  // on datasets that have another paper confirmed.
  { key: 'not_primary', label: 'Not primary papers', statuses: [], call: 'not_primary' },
  { key: 'error', label: 'Search failed', statuses: ['error'] },
  { key: 'all', label: 'All', statuses: [] },
];

/** How a candidate was found: the "linkage". */
const FOUND_BY_LABEL: Record<string, string> = {
  names_dataset_id: 'Names the dataset ID',
  author_title_search: 'Author + title search',
  llm_memory: "Model's memory",
  find_reuse_review: 'find_reuse review',
  exclusion_list: 'Exclusion list',
  reviewer_added: 'Added by a reviewer',
};

const FOUND_BY_HINT: Record<string, string> = {
  names_dataset_id: 'Europe PMC full text mentions the dataset ID or its DANDI URL',
  author_title_search: "OpenAlex search: a dataset author's surname and the dataset title, near its date",
  llm_memory: 'The model named this paper from memory; its DOI or title was checked in OpenAlex',
  find_reuse_review: "Called by a person in find_reuse's review",
  exclusion_list: 'Refused as primary by the resolver (paper_resolution.EXCLUDED_PRIMARY_PAPERS)',
  reviewer_added: 'A reviewer added this DOI by hand',
};

const CALL_LABEL: Record<ReviewCall, string> = {
  primary: 'Primary',
  not_primary: 'Not primary',
  unsure: 'Unsure',
};

// One colour per call, the same on its button and on the tag it leaves: blue
// for primary, red for not primary, amber for unsure.
const CALL_TONE: Record<ReviewCall, TagTone> = { primary: 'reuse', not_primary: 'danger', unsure: 'warn' };

const CALL_BUTTON_BASE =
  'inline-flex h-8 items-center justify-center gap-1.5 whitespace-nowrap rounded-[5px] border px-3 text-[13px] font-bold leading-none transition-colors disabled:cursor-not-allowed disabled:opacity-50';

/** A call button: outlined in its colour until chosen, then filled with a tick. Full class names, so Tailwind keeps them. */
const CALL_BUTTON: Record<ReviewCall, { idle: string; chosen: string }> = {
  primary: {
    idle: 'border-reuse/60 bg-surface text-reuse-ink hover:bg-reuse-tint',
    chosen: 'border-reuse bg-reuse-tint text-reuse-ink shadow-[inset_0_0_0_1px] shadow-reuse',
  },
  not_primary: {
    idle: 'border-danger/60 bg-surface text-danger-ink hover:bg-danger-tint',
    chosen: 'border-danger bg-danger-tint text-danger-ink shadow-[inset_0_0_0_1px] shadow-danger',
  },
  unsure: {
    idle: 'border-warn/60 bg-surface text-warn-ink hover:bg-warn-tint',
    chosen: 'border-warn bg-warn-tint text-warn-ink shadow-[inset_0_0_0_1px] shadow-warn',
  },
};

const VERDICT_TONE: Record<string, TagTone> = { primary: 'primary', related: 'neutral', unrelated: 'neutral' };

function formatDate(value?: string | null): string {
  if (!value) return '—';
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? value : d.toLocaleDateString(undefined, { year: 'numeric', month: 'short', day: 'numeric' });
}

function authorLine(authors?: string[] | null, max = 4): string {
  if (!authors || authors.length === 0) return '';
  const names = authors.slice(0, max).join(', ');
  return authors.length > max ? `${names} et al.` : names;
}

function evidenceText(kind: string, ev: any): string | null {
  if (!ev || typeof ev !== 'object') return null;
  if (kind === 'names_dataset_id') return ev.query ? `Europe PMC: ${ev.query}${ev.hit_count ? ` (${ev.hit_count} hits)` : ''}` : null;
  if (kind === 'author_title_search') {
    const parts = [ev.author && `author ${ev.author}`, ev.search && `title “${ev.search}”`, ev.years && ev.years.replace('publication_year:', 'years ')];
    return parts.filter(Boolean).join(' · ') || null;
  }
  if (kind === 'llm_memory') {
    const parts = [ev.check, ev.claimed_title && `model said “${ev.claimed_title}”`, ev.model_confidence && `its confidence ${ev.model_confidence}/10`];
    return parts.filter(Boolean).join(' · ') || null;
  }
  if (ev.reviewer) return ev.reviewer;
  return null;
}

/* ───────────────────────── Sign-in gate ───────────────────────── */

type AuthState =
  | { kind: 'checking' }
  | { kind: 'signed_out'; config: AuthConfig | null; message?: string }
  | { kind: 'signed_in'; login: string };

function useReviewer() {
  const [state, setState] = useState<AuthState>({ kind: 'checking' });

  const check = useCallback(async (message?: string) => {
    let config: AuthConfig | null = null;
    try {
      config = await fetchAuthConfig();
    } catch {
      config = null;
    }
    if (!getToken()) {
      setState({ kind: 'signed_out', config, message });
      return;
    }
    try {
      const me = await fetchMe();
      setState({ kind: 'signed_in', login: me.login });
    } catch (e) {
      const err = e as ReviewApiError;
      if (err.status === 401) setToken(null);
      setState({ kind: 'signed_out', config, message: err.status === 401 ? 'Your sign-in expired. Sign in again.' : err.message });
    }
  }, []);

  useEffect(() => {
    const result = consumeAuthFragment();
    let message: string | undefined;
    if (result.error === 'not_allowed') message = `GitHub user ${result.login || ''} is not on the reviewer list. Ask Nate to add you.`;
    else if (result.error) message = `GitHub sign-in did not finish (${result.error}). Try again.`;
    check(message);
  }, [check]);

  const signOut = useCallback(() => {
    setToken(null);
    check();
  }, [check]);

  const signInDev = useCallback(async () => {
    const r = await devLogin();
    setToken(r.auth_token);
    check();
  }, [check]);

  return { state, signOut, signInDev, check };
}

function SignInCard({ config, message, onDevLogin }: { config: AuthConfig | null; message?: string; onDevLogin: () => void }) {
  return (
    <section className="mx-auto max-w-xl rounded-md border border-line bg-surface p-6 shadow-card">
      <h2 className="m-0 border-b-[3px] border-line-rule pb-2 text-[17px] font-bold text-ink">Reviewers only</h2>
      <p className="mt-3 text-sm leading-relaxed text-ink-2">
        This tab is where reviewers confirm the primary papers proposed by the weekly search. Sign in with a GitHub account
        on the reviewer list to see it.
      </p>
      {message ? <div className="mt-3 rounded-md border border-warn bg-warn-tint px-3 py-2 text-sm text-warn-ink">{message}</div> : null}
      <div className="mt-4 flex flex-wrap gap-2">
        {config?.github ? (
          <ButtonLink href={githubSignInUrl(window.location.search.includes('tab=review') ? window.location.pathname + window.location.search : RETURN_TO)}>Sign in with GitHub</ButtonLink>
        ) : null}
        {config?.dev_login ? (
          <Button variant="secondary" onClick={onDevLogin}>
            Sign in (local development)
          </Button>
        ) : null}
      </div>
      {config && !config.github && !config.dev_login ? (
        <Note className="mt-3">Sign-in is not configured on this server.</Note>
      ) : null}
      {!config ? <Note className="mt-3">Could not reach the API.</Note> : null}
    </section>
  );
}

/* ───────────────────────── Page ───────────────────────── */

/** The page's content width, as on the Paper Mapping and dataset pages. */
const PAGE_CLASS = 'mx-auto max-w-[1440px] px-4 py-6 sm:px-6 lg:px-8';

export default function PrimaryPaperReview() {
  const { state, signOut, signInDev } = useReviewer();

  if (state.kind === 'checking') {
    return (
      <div className={PAGE_CLASS}>
        <div className="flex items-center gap-2 py-10 text-sm text-muted">
          <Spinner /> Checking sign-in…
        </div>
      </div>
    );
  }
  if (state.kind === 'signed_out') {
    return (
      <div className={PAGE_CLASS}>
        <SignInCard config={state.config} message={state.message} onDevLogin={() => signInDev().catch(() => undefined)} />
      </div>
    );
  }
  return <ReviewWorkspace login={state.login} onSignOut={signOut} />;
}

function ReviewWorkspace({ login, onSignOut }: { login: string; onSignOut: () => void }) {
  const [initial] = useState(viewFromUrl);
  const [archive, setArchive] = useState<ArchiveKey>(initial.archive);
  // Per-archive review counts, kept from the last response so the buttons don't flicker.
  const [archiveCounts, setArchiveCounts] = useState<Record<string, number>>({});
  const [filter, setFilter] = useState(initial.filter);
  const [sort, setSort] = useState<SortKey>(initial.sort);
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(0);
  const [list, setList] = useState<ReviewList | null>(null);
  const [listLoading, setListLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<OpenReview | null>(initial.dataset);

  useEffect(() => writeViewToUrl({ archive, filter, dataset: selected, sort }), [archive, filter, selected, sort]);
  const [reloadKey, setReloadKey] = useState(0);

  const statuses = useMemo(() => FILTERS.find((f) => f.key === filter)?.statuses ?? [], [filter]);
  const call = FILTERS.find((f) => f.key === filter)?.call ?? null;

  useEffect(() => setPage(0), [archive, filter, search, sort]);

  useEffect(() => {
    let cancelled = false;
    setListLoading(true);
    const t = window.setTimeout(() => {
      fetchReviews({ source: archive, statuses, call, search, sort, limit: PAGE_SIZE, offset: page * PAGE_SIZE })
        .then((r) => {
          if (cancelled) return;
          setList(r);
          if (r.archive_counts) setArchiveCounts(r.archive_counts);
          setError(null);
        })
        .catch((e) => !cancelled && setError(e.message))
        .finally(() => !cancelled && setListLoading(false));
    }, search ? 250 : 0);
    return () => {
      cancelled = true;
      window.clearTimeout(t);
    };
  }, [archive, statuses, call, search, sort, page, reloadKey]);

  const counts = list?.counts ?? {};
  const countFor = (f: (typeof FILTERS)[number]) =>
    f.call
      ? list?.call_counts?.[f.call] ?? 0
      : f.statuses.length === 0
        ? Object.values(counts).reduce((a, b) => a + (b || 0), 0)
        : f.statuses.reduce((a, s) => a + (counts[s] || 0), 0);

  const onChanged = useCallback(() => setReloadKey((k) => k + 1), []);
  const pages = Math.max(1, Math.ceil((list?.total ?? 0) / PAGE_SIZE));

  // A call can empty the page being shown (the last review of a filter's last
  // page). Step back to the last page that still exists, or the list reads
  // "Nothing here" with no pager while earlier pages have reviews.
  const total = list?.total;
  useEffect(() => {
    if (total === undefined || listLoading) return;
    const kept = clampPage(page, total, PAGE_SIZE);
    if (kept !== page) setPage(kept);
  }, [total, listLoading, page]);

  const archiveCount = (a: string) =>
    a === 'all' ? Object.values(archiveCounts).reduce((x, y) => x + y, 0) : archiveCounts[a] ?? 0;
  const SELECT_CLASS = cx(INPUT_CLASS, 'h-9 w-full min-w-0 text-[13px] md:h-8 md:w-auto');

  return (
    <>
      {/* Filter band: the same band as the dataset page (sticky under the masthead from md up). */}
      <div className="border-b border-line bg-surface md:sticky md:top-[var(--masthead-h)] md:z-30">
        <div className="mx-auto grid max-w-[1440px] grid-cols-2 gap-x-3 gap-y-3 px-4 py-3 sm:px-6 md:flex md:flex-wrap md:items-center md:gap-x-5 md:gap-y-2.5 md:py-2.5 lg:px-8">
          <div className="col-span-2 flex min-w-0 flex-col gap-1.5 md:flex-row md:items-center" role="group" aria-label="Archive">
            <Eyebrow className="mr-0.5">Archive</Eyebrow>
            <div className="flex overflow-hidden rounded-[5px] border border-line md:flex-wrap md:gap-1.5 md:overflow-visible md:rounded-none md:border-0">
              {['all', ...ARCHIVES].map((a) => (
                <Button
                  key={a}
                  size="sm"
                  variant={archive === a ? 'primary' : 'ghost'}
                  aria-pressed={archive === a}
                  onClick={() => {
                    setArchive(a);
                    setSelected(null);
                  }}
                  className="min-w-0 grow max-md:!h-9 max-md:!rounded-none max-md:!border-0 max-md:!px-1.5 max-md:[&:not(:first-child)]:!border-l max-md:[&:not(:first-child)]:!border-line"
                >
                  {a === 'all' ? 'All' : a}
                  {/* Counts don't fit the phone's segmented control. */}
                  <span className="hidden tabular-nums opacity-70 md:inline">{Object.keys(archiveCounts).length ? archiveCount(a) : ''}</span>
                </Button>
              ))}
            </div>
          </div>

          <label className="flex min-w-0 flex-col gap-1.5 md:flex-row md:items-center">
            <Eyebrow className="mr-0.5">Status</Eyebrow>
            <select value={filter} onChange={(e) => setFilter(e.target.value)} aria-label="Review status" className={SELECT_CLASS}>
              {FILTERS.map((f) => (
                <option key={f.key} value={f.key}>
                  {f.label}
                  {list ? ` (${countFor(f)})` : ''}
                </option>
              ))}
            </select>
          </label>

          <label className="flex min-w-0 flex-col gap-1.5 md:flex-row md:items-center">
            <Eyebrow className="mr-0.5">Sort</Eyebrow>
            <select value={sort} onChange={(e) => setSort(e.target.value as SortKey)} aria-label="Sort reviews" className={SELECT_CLASS}>
              {SORTS.map((o) => (
                <option key={o.key} value={o.key}>
                  {o.label}
                </option>
              ))}
            </select>
          </label>

          <label className="relative col-span-2 block w-full md:ml-auto md:w-72">
            <span className="sr-only">Search reviews</span>
            <input
              className={`${INPUT_CLASS} h-9 w-full text-[13px] md:h-8`}
              placeholder="Search dataset id, title, DOI"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </label>

          <span className="col-span-2 flex items-center gap-2 text-[13px] text-muted">
            Signed in as <span className="font-bold text-ink">{login}</span>
            <button type="button" className="text-link hover:underline" onClick={onSignOut}>
              Sign out
            </button>
          </span>
        </div>
      </div>

      <div className={cx(PAGE_CLASS, 'flex flex-col gap-4')}>
      {error ? <div className="rounded-md border border-danger bg-danger-tint px-4 py-3 text-sm text-danger-ink">{error}</div> : null}
      {list?.tables_missing ? (
        <div className="rounded-md border border-line bg-surface px-4 py-3 text-sm text-ink-2">
          No reviews yet. Run the <code>primary_paper_search</code> DAG to create them.
        </div>
      ) : null}

      <section className="min-w-0 rounded-md border border-line bg-surface shadow-card" aria-label="Datasets to review">
        <div className="flex flex-wrap items-center gap-x-4 gap-y-2 border-b border-line-2 px-4 py-3">
          <h2 className="m-0 text-[15px] font-bold text-ink">
            {FILTERS.find((f) => f.key === filter)?.label} · <span className="tabular-nums">{list?.total ?? 0}</span>
          </h2>
          {listLoading ? <Spinner /> : null}
        </div>
        <div className="overflow-x-auto">
          <table className={cx('w-full min-w-[760px] border-collapse text-left text-[13px]', listLoading && list && 'opacity-60')}>
            <thead>
              <tr className="border-b border-line-2 text-[11px] uppercase tracking-[0.06em] text-muted">
                {archive === 'all' ? <th className="px-4 py-2 font-bold">Archive</th> : null}
                <th className={cx('py-2 font-bold', archive === 'all' ? 'px-3' : 'px-4')}>Dataset</th>
                <th className="px-3 py-2 font-bold">Status</th>
                <th className="px-3 py-2 font-bold">Paper</th>
                <th className="px-3 py-2 text-right font-bold" title="The model's confidence in its pick, 1-10">Conf.</th>
                <th className="px-3 py-2 font-bold">Called by</th>
                <th className="px-4 py-2 font-bold">On</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-line-2">
              {(list?.items ?? []).map((item) => (
                <ReviewRow
                  key={`${item.source}:${item.dataset_id}`}
                  item={item}
                  showArchive={archive === 'all'}
                  active={!!selected && item.dataset_id === selected.id && item.source === selected.source}
                  onSelect={() => setSelected({ source: item.source, id: item.dataset_id })}
                />
              ))}
              {list && list.items.length === 0 && !listLoading ? (
                <tr>
                  <td colSpan={archive === 'all' ? 7 : 6} className="px-4 py-6 text-sm text-muted">
                    Nothing here.
                  </td>
                </tr>
              ) : null}
            </tbody>
          </table>
        </div>
        {pages > 1 ? (
          <div className="flex items-center justify-between border-t border-line-2 px-4 py-2 text-[13px] text-muted">
            <Button size="sm" variant="ghost" disabled={page === 0} onClick={() => setPage((p) => p - 1)}>
              Previous
            </Button>
            <span className="tabular-nums">
              Page {page + 1} of {pages}
            </span>
            <Button size="sm" variant="ghost" disabled={page + 1 >= pages} onClick={() => setPage((p) => p + 1)}>
              Next
            </Button>
          </div>
        ) : null}
      </section>

      {selected ? (
        <Drawer label={`Review of ${selected.source} ${selected.id}`} onClose={() => setSelected(null)}>
          <ReviewDetailPanel key={`${selected.source}:${selected.id}`} source={selected.source} datasetId={selected.id} onChanged={onChanged} />
        </Drawer>
      ) : null}
      </div>
    </>
  );
}

/** A panel that slides in from the right (full screen on a phone); Escape or the backdrop closes it. */
function Drawer({ label, onClose, children }: { label: string; onClose: () => void; children: React.ReactNode }) {
  const closeRef = useRef<HTMLButtonElement>(null);
  const dialogRef = useRef<HTMLDivElement>(null);
  // The page behind re-renders after every call and hands over a new onClose.
  // Keeping the latest one in a ref lets the set-up below run once per open:
  // focus goes to Close when the drawer opens and is never taken again, so
  // Enter after a call does not close the drawer.
  const onCloseRef = useRef(onClose);
  useEffect(() => {
    onCloseRef.current = onClose;
  });
  useEffect(() => {
    const before = document.activeElement as HTMLElement | null;
    closeRef.current?.focus();
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        onCloseRef.current();
        return;
      }
      // The dialog says it is modal, so Tab stays in it: from the last control
      // to the first and back, never to the table and filters behind.
      if (e.key !== 'Tab' || !dialogRef.current) return;
      const to = tabWrapTarget(dialogRef.current, document.activeElement, e.shiftKey);
      if (to) {
        e.preventDefault();
        to.focus();
      }
    };
    document.addEventListener('keydown', onKey);
    const overflow = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    return () => {
      document.removeEventListener('keydown', onKey);
      document.body.style.overflow = overflow;
      before?.focus?.();
    };
  }, []);
  return (
    <div ref={dialogRef} tabIndex={-1} className="fixed inset-0 z-50 flex justify-end outline-none" role="dialog" aria-modal="true" aria-label={label}>
      <button type="button" aria-label="Close" tabIndex={-1} className="absolute inset-0 bg-navy/40" onClick={onClose} />
      <div className="relative flex h-full w-full max-w-[52rem] flex-col overflow-y-auto overscroll-contain bg-canvas shadow-card sm:border-l sm:border-line">
        <div className="sticky top-0 z-10 flex items-center justify-between border-b border-line bg-canvas/95 px-4 py-2 backdrop-blur">
          <span className="text-[13px] text-muted">{label}</span>
          <button
            ref={closeRef}
            type="button"
            onClick={onClose}
            className="rounded px-2 py-1 text-[13px] font-bold text-ink-2 hover:bg-panel hover:text-ink"
          >
            Close ✕
          </button>
        </div>
        <div className="p-3 sm:p-4">{children}</div>
      </div>
    </div>
  );
}

function Reviewer({ value }: { value: string | null | undefined }) {
  const who = reviewerName(value);
  if (!who) return <span className="text-muted">—</span>;
  const text = who.url ? (
    <a href={who.url} target="_blank" rel="noopener noreferrer" className="text-link hover:underline" onClick={(e) => e.stopPropagation()}>
      {who.name}
    </a>
  ) : (
    <span>{who.name}</span>
  );
  return <span title={who.detail ?? undefined}>{text}</span>;
}

function ReviewRow({
  item,
  active,
  showArchive,
  onSelect,
}: {
  item: ReviewListItem;
  active: boolean;
  showArchive: boolean;
  onSelect: () => void;
}) {
  // Filtered by a call: the row is about the paper that got the call, not the dataset's status.
  const byCall = !!item.called_doi;
  const confirmed = item.status === 'confirmed';
  const paper = byCall
    ? item.called_title || item.called_doi
    : confirmed
      ? item.confirmed_title || item.confirmed_doi
      : item.choice_title || item.choice_doi;
  const called = byCall || ['confirmed', 'rejected', 'unsure'].includes(item.status);
  const calledBy = byCall ? item.called_by : item.reviewed_by;
  const calledAt = byCall ? item.called_at : item.reviewed_at;
  const morePapers = byCall ? (item.called_papers ?? 1) - 1 : 0;
  return (
    <tr
      tabIndex={0}
      aria-selected={active}
      onClick={onSelect}
      onKeyDown={(e) => rowKeyOpens(e) && (e.preventDefault(), onSelect())}
      className={cx('cursor-pointer align-top hover:bg-panel focus:bg-panel focus:outline-none', active && 'bg-panel shadow-[inset_3px_0_0] shadow-accent')}
    >
      {showArchive ? <td className="whitespace-nowrap px-4 py-2.5 text-ink-2">{item.source}</td> : null}
      <td className={cx('max-w-[18rem] py-2.5', showArchive ? 'px-3' : 'px-4')}>
        <span className="block font-mono text-xs text-ink-3">{item.dataset_id}</span>
        <span className="line-clamp-2 font-bold leading-snug text-ink">{item.dataset_title || 'Untitled dataset'}</span>
      </td>
      <td className="px-3 py-2.5">
        <Tag tone={STATUS_TONE[item.status]} className="whitespace-nowrap">{STATUS_LABEL[item.status]}</Tag>
      </td>
      <td className="min-w-[14rem] max-w-[20rem] px-3 py-2.5">
        {paper ? (
          <span className="line-clamp-2 leading-snug text-ink-2">
            {paper}
            {item.choice_year && !confirmed && !byCall ? <span className="text-muted"> ({item.choice_year})</span> : null}
            {morePapers > 0 ? <span className="text-muted"> and {plural(morePapers, 'more paper', 'more papers')}</span> : null}
          </span>
        ) : (
          <span className="text-muted">{plural(item.candidates, 'candidate', 'candidates')}, none picked</span>
        )}
        {byCall && item.called_removed ? (
          <span className="mt-0.5 block text-[11.5px] text-muted">
            {item.called_removed === 1 && morePapers === 0 ? 'Removed from the dataset page' : `${item.called_removed} removed from the dataset page`}
          </span>
        ) : null}
        {item.choice_found_by?.length && item.status === 'proposed' && !byCall ? (
          <span className="mt-0.5 block text-[11.5px] text-muted">
            {item.choice_found_by.map((f) => FOUND_BY_LABEL[f] || f).join(' · ')}
          </span>
        ) : null}
      </td>
      <td className="px-3 py-2.5 text-right tabular-nums text-ink-2">{item.confidence != null ? `${item.confidence}/10` : '—'}</td>
      <td className="px-3 py-2.5">{called ? <Reviewer value={calledBy} /> : <span className="text-muted">—</span>}</td>
      <td className="whitespace-nowrap px-4 py-2.5 text-muted">{called && calledAt ? formatDate(calledAt) : '—'}</td>
    </tr>
  );
}

/* ───────────────────────── Detail ───────────────────────── */

function ReviewDetailPanel({ source, datasetId, onChanged }: { source: string; datasetId: string; onChanged: () => void }) {
  const [detail, setDetail] = useState<ReviewDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const [newDoi, setNewDoi] = useState('');
  const [showAll, setShowAll] = useState(false);
  const panelRef = useRef<HTMLElement>(null);
  // The control that made a call, to hand focus back to once the call is saved.
  // Every button is disabled while a call is in flight, and a called paper's
  // card can move down the list; either drops focus to the page. A control
  // the call itself disabled ("None of these" once the dataset is closed, "Add
  // as primary" once its field is empty) cannot take focus back: the panel's
  // heading takes it, so focus stays inside the drawer.
  const refocus = useRef<HTMLElement | null>(null);
  useEffect(() => {
    const el = refocus.current;
    refocus.current = null;
    const lost = () => !document.activeElement || document.activeElement === document.body;
    if (!el || !lost()) return;
    if (el.isConnected) el.focus({ preventScroll: true });
    if (lost()) document.getElementById('review-detail-title')?.focus({ preventScroll: true });
  });

  useEffect(() => {
    let cancelled = false;
    fetchReview(source, datasetId)
      .then((d) => !cancelled && setDetail(d))
      .catch((e) => !cancelled && setError(e.message));
    return () => {
      cancelled = true;
    };
  }, [datasetId]);

  const run = async (key: string, action: () => Promise<ReviewDetail>) => {
    const focused = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    setBusy(key);
    setError(null);
    try {
      setDetail(await action());
      onChanged();
      return true;
    } catch (e: any) {
      setError(e.message);
      return false;
    } finally {
      setBusy(null);
      refocus.current = focused;
    }
  };

  if (!detail) {
    return (
      <section ref={panelRef} className="scroll-mt-16 rounded-md border border-line bg-surface p-5 shadow-card">
        {error ? <p className="text-sm text-danger-ink">{error}</p> : <span className="flex items-center gap-2 text-sm text-muted"><Spinner /> Loading {datasetId}…</span>}
      </section>
    );
  }

  const { dataset, review } = detail;
  // Papers the search weighed come first; ones only known from earlier calls
  // (find_reuse review, the exclusion list) are folded away.
  const searched = detail.candidates.filter((c) => !c.found_by.every((f) => f === 'find_reuse_review' || f === 'exclusion_list'));
  const known = detail.candidates.filter((c) => !searched.includes(c));
  const hasPrimary = detail.candidates.some((c) => c.review_call === 'primary');
  // "None of these" closes the dataset, so it waits until no paper is called primary or unsure (the API refuses too).
  const unsure = detail.candidates.filter((c) => c.review_call === 'unsure');
  const nonePaperBlocked = hasPrimary
    ? 'A paper is called primary. Clear that call first.'
    : unsure.length
      ? `Still marked unsure: ${unsure
          .slice(0, 3)
          .map((c) => `“${c.title || c.doi}”`)
          .join('; ')}${unsure.length > 3 ? ` and ${unsure.length - 3} more` : ''}. Call ${
          unsure.length === 1 ? 'it' : 'each'
        } primary or not primary, or clear the call, first.`
      : null;

  return (
    <section ref={panelRef} className="flex scroll-mt-16 flex-col gap-4 rounded-md border border-line bg-surface p-5 shadow-card" aria-labelledby="review-detail-title">
      <header className="flex flex-col gap-1.5">
        <div className="flex flex-wrap items-center gap-2">
          <span className="font-mono text-xs text-ink-3">
            {source} {datasetId}
          </span>
          <Tag tone={STATUS_TONE[review.status]} className="whitespace-nowrap">{STATUS_LABEL[review.status]}</Tag>
          {review.reviewed_by ? (
            <span className="text-xs text-muted">
              {/* A later search can put a reviewed dataset back in the queue; its reviewer stays on record. */}
              {['confirmed', 'rejected', 'unsure'].includes(review.status) ? 'by ' : 'earlier call by '}
              <Reviewer value={review.reviewed_by} />, {formatDate(review.reviewed_at)}
            </span>
          ) : null}
          {dataset.url ? (
            <a href={dataset.url} target="_blank" rel="noopener noreferrer" className="ml-auto text-[13px] text-link hover:underline">
              Open on {source}
            </a>
          ) : null}
        </div>
        <h2 id="review-detail-title" tabIndex={-1} className="m-0 text-[19px] font-bold leading-snug text-ink focus:outline-none">
          {dataset.title || 'Untitled dataset'}
        </h2>
        {dataset.authors?.length ? <p className="m-0 text-[13px] text-ink-2">{authorLine(dataset.authors, 8)}</p> : null}
        {dataset.created_at ? <p className="m-0 text-[12.5px] text-muted">Created {formatDate(dataset.created_at)}</p> : null}
        {dataset.description ? (
          <details className="text-[13px] text-ink-2">
            <summary className="cursor-pointer text-link">Description</summary>
            <p className="mt-1 whitespace-pre-line leading-relaxed">{dataset.description}</p>
          </details>
        ) : null}
      </header>

      <div className="rounded-md border border-line-2 bg-panel px-4 py-3">
        <Eyebrow>The model's reasoning</Eyebrow>
        <p className="m-0 mt-1 text-[13.5px] leading-relaxed text-ink-2">{review.reasoning || review.error || 'No reasoning recorded.'}</p>
        <p className="m-0 mt-1.5 text-[12px] text-muted">
          {review.confidence != null ? `Confidence ${review.confidence}/10 (not a reliable signal: wrong picks also score 9–10). ` : ''}
          Searched {formatDate(review.searched_at)}
          {review.model ? ` with ${review.model}` : ''}.
        </p>
      </div>

      {error ? <div className="rounded-md border border-danger bg-danger-tint px-3 py-2 text-sm text-danger-ink">{error}</div> : null}

      <div className="flex flex-col gap-3">
        <Eyebrow>Candidate papers · {searched.length}</Eyebrow>
        {searched.length === 0 ? <p className="m-0 text-sm text-muted">The search found no candidate papers.</p> : null}
        {searched.map((c) => (
          <CandidateCard
            key={c.doi}
            c={c}
            busy={busy}
            onCall={(call, note) => run(`${c.doi}:${call}`, () => setReviewCall(source, datasetId, c.doi, call, note))}
          />
        ))}
        {known.length ? (
          <div>
            <button type="button" className="text-[13px] text-link hover:underline" onClick={() => setShowAll((v) => !v)}>
              {showAll ? 'Hide' : 'Show'} {known.length} paper{known.length === 1 ? '' : 's'} already called before this search
            </button>
            {showAll ? (
              <div className="mt-2 flex flex-col gap-3">
                {known.map((c) => (
                  <CandidateCard
                    key={c.doi}
                    c={c}
                    busy={busy}
                    onCall={(call, note) => run(`${c.doi}:${call}`, () => setReviewCall(source, datasetId, c.doi, call, note))}
                  />
                ))}
              </div>
            ) : null}
          </div>
        ) : null}
      </div>

      <div className="flex flex-col gap-2 border-t border-line-2 pt-4">
        <Eyebrow>The search missed it?</Eyebrow>
        <form
          className="flex flex-wrap gap-2"
          onSubmit={async (e) => {
            e.preventDefault();
            if (!newDoi.trim()) return;
            if (await run('add', () => addReviewPaper(source, datasetId, newDoi.trim()))) setNewDoi('');
          }}
        >
          <label className="min-w-[16rem] flex-1">
            <span className="sr-only">DOI of the primary paper</span>
            <input className={`${INPUT_CLASS} h-9 w-full text-[13px]`} placeholder="DOI or doi.org link of the primary paper" value={newDoi} onChange={(e) => setNewDoi(e.target.value)} />
          </label>
          <Button type="submit" size="sm" disabled={!!busy || !newDoi.trim()}>
            {busy === 'add' ? <Spinner /> : null}
            Add as primary
          </Button>
        </form>
        <div className="flex flex-wrap items-center gap-2">
          <Button
            size="sm"
            variant="ghost"
            disabled={!!busy || !!nonePaperBlocked || review.status === 'rejected'}
            title={nonePaperBlocked ?? 'Call every uncalled paper not primary'}
            onClick={() => run('none', () => markNoPrimaryPaper(source, datasetId))}
          >
            {busy === 'none' ? <Spinner /> : null}
            None of these: no primary paper
          </Button>
          {/* In the page, not only a tooltip: a phone has no hover. */}
          {nonePaperBlocked && review.status !== 'rejected' ? (
            <p className="m-0 basis-full text-[12.5px] text-warn-ink" role="status">
              {nonePaperBlocked}
            </p>
          ) : null}
          <Note>
            The next daily primary_paper_apply run maps a confirmed paper, with its citations. It also removes a paper from the dataset page once
            it is called not primary or unsure.
          </Note>
        </div>
      </div>
    </section>
  );
}

function CandidateCard({
  c,
  busy,
  onCall,
}: {
  c: ReviewCandidate;
  busy: string | null;
  onCall: (call: ReviewCall | null, note?: string) => void;
}) {
  const [note, setNote] = useState(c.review_note || '');
  const [abstractOpen, setAbstractOpen] = useState(false);
  const calls: ReviewCall[] = ['primary', 'not_primary', 'unsure'];

  return (
    <article
      className={cx(
        'rounded-md px-4 py-3',
        c.review_call === 'primary'
          ? 'border-2 border-reuse'
          : c.is_llm_choice
            ? 'border border-accent'
            : 'border border-line-2',
      )}
    >
      <div className="flex flex-wrap items-center gap-1.5">
        {c.is_llm_choice ? <Tag tone="primary">Model's pick</Tag> : null}
        {c.llm_verdict ? (
          <Tag tone={VERDICT_TONE[c.llm_verdict] || 'neutral'} title="The model's verdict on this paper">
            model: {c.llm_verdict}
          </Tag>
        ) : null}
        {c.review_call ? (
          <Tag tone={CALL_TONE[c.review_call]}>
            {CALL_LABEL[c.review_call]}
            {c.reviewed_by ? (
              <>
                {' · '}
                <Reviewer value={c.reviewed_by} />
              </>
            ) : null}
          </Tag>
        ) : null}
        {c.work_type && c.work_type !== 'article' ? <Tag tone="warn">{c.work_type}</Tag> : null}
        {c.removed_at ? (
          <span className="text-xs text-muted" title="The daily primary_paper_apply run removed this paper from the dataset, with its citation links and reuse labels">
            Removed from the dataset page {formatDate(c.removed_at)}
          </span>
        ) : null}
      </div>
      <h3 className="m-0 mt-1.5 text-[15px] font-bold leading-snug text-ink">{c.title || c.doi}</h3>
      <p className="m-0 mt-0.5 text-[13px] text-ink-2">
        {[authorLine(c.authors), c.year, c.venue].filter(Boolean).join(' · ')}
      </p>
      <a href={doiUrl(c.doi)} target="_blank" rel="noopener noreferrer" className="font-mono text-[12px] text-link hover:underline">
        {c.doi}
      </a>

      <div className="mt-2 flex flex-col gap-1">
        {c.found_by.map((f) => (
          <div key={f} className="flex flex-wrap items-baseline gap-1.5 text-[12.5px]">
            <Chip title={FOUND_BY_HINT[f]}>{FOUND_BY_LABEL[f] || f}</Chip>
            <span className="text-muted">{evidenceText(f, c.evidence?.[f])}</span>
          </div>
        ))}
      </div>

      {c.llm_note ? <p className="m-0 mt-2 text-[13px] leading-relaxed text-ink-2">{c.llm_note}</p> : null}
      {c.abstract ? (
        <div className="mt-1">
          <button type="button" className="text-[12.5px] text-link hover:underline" onClick={() => setAbstractOpen((v) => !v)}>
            {abstractOpen ? 'Hide abstract' : 'Abstract'}
          </button>
          {abstractOpen ? <p className="m-0 mt-1 text-[13px] leading-relaxed text-ink-2">{c.abstract}</p> : null}
        </div>
      ) : null}

      <div className="mt-3 flex flex-wrap items-center gap-2">
        {calls.map((call) => {
          const chosen = c.review_call === call;
          return (
            <button
              key={call}
              type="button"
              className={cx(CALL_BUTTON_BASE, chosen ? CALL_BUTTON[call].chosen : CALL_BUTTON[call].idle)}
              aria-pressed={chosen}
              disabled={!!busy}
              onClick={() => onCall(chosen ? null : call, note)}
              title={chosen ? 'Click again to clear this call' : undefined}
            >
              {busy === `${c.doi}:${chosen ? null : call}` ? <Spinner /> : chosen ? <span aria-hidden="true">✓</span> : null}
              {CALL_LABEL[call]}
            </button>
          );
        })}
        <label className="min-w-[12rem] flex-1">
          <span className="sr-only">Note for {c.doi}</span>
          <input className={`${INPUT_CLASS} h-8 w-full text-[12.5px]`} placeholder="Note (optional, saved with the call)" value={note} onChange={(e) => setNote(e.target.value)} />
        </label>
      </div>
    </article>
  );
}
