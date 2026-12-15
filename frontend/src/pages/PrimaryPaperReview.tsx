import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Spinner } from '../components/Loading';
import { Button, ButtonLink, Chip, Eyebrow, INPUT_CLASS, Note, Tag, TagTone, cx } from '../components/ui';
import { doiUrl } from '../utils/doi';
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

/**
 * The view the URL asks for: ?archive=DANDI&status=waiting (a FILTERS key),
 * as linked from the Paper Mapping card. Unknown values fall back.
 */
function viewFromUrl(): { archive: string; filter: string } {
  const q = new URLSearchParams(window.location.search);
  const archive = ARCHIVES.find((a) => a.toLowerCase() === (q.get('archive') || '').toLowerCase()) ?? SOURCE;
  const status = q.get('status') || '';
  return { archive, filter: FILTERS.some((f) => f.key === status) ? status : 'to_review' };
}
const PAGE_SIZE = 50;
const RETURN_TO = '/paper-mapping?tab=review';

const STATUS_LABEL: Record<ReviewStatus, string> = {
  proposed: 'Proposed',
  none_chosen: 'No pick',
  no_candidates: 'No candidates',
  error: 'Search failed',
  unsure: 'Unsure',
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

/** The status filter: each group is a set of statuses. */
const FILTERS: Array<{ key: string; label: string; statuses: ReviewStatus[] }> = [
  { key: 'to_review', label: 'To review', statuses: ['proposed'] },
  // What the Paper Mapping card calls "waiting for admin review".
  { key: 'waiting', label: 'Waiting for review', statuses: ['proposed', 'unsure', 'none_chosen'] },
  { key: 'no_pick', label: 'No pick', statuses: ['none_chosen', 'no_candidates'] },
  { key: 'unsure', label: 'Unsure', statuses: ['unsure'] },
  { key: 'confirmed', label: 'Confirmed', statuses: ['confirmed'] },
  { key: 'rejected', label: 'No primary paper', statuses: ['rejected'] },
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

const CALL_TONE: Record<ReviewCall, TagTone> = { primary: 'reuse', not_primary: 'mention', unsure: 'tan' };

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

export default function PrimaryPaperReview() {
  const { state, signOut, signInDev } = useReviewer();

  if (state.kind === 'checking') {
    return (
      <div className="flex items-center gap-2 py-10 text-sm text-muted">
        <Spinner /> Checking sign-in…
      </div>
    );
  }
  if (state.kind === 'signed_out') {
    return <SignInCard config={state.config} message={state.message} onDevLogin={() => signInDev().catch(() => undefined)} />;
  }
  return <ReviewWorkspace login={state.login} onSignOut={signOut} />;
}

function ReviewWorkspace({ login, onSignOut }: { login: string; onSignOut: () => void }) {
  const [archive] = useState(() => viewFromUrl().archive);
  const [filter, setFilter] = useState(() => viewFromUrl().filter);
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(0);
  const [list, setList] = useState<ReviewList | null>(null);
  const [listLoading, setListLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [reloadKey, setReloadKey] = useState(0);

  const statuses = useMemo(() => FILTERS.find((f) => f.key === filter)?.statuses ?? [], [filter]);

  useEffect(() => setPage(0), [filter, search]);

  useEffect(() => {
    let cancelled = false;
    setListLoading(true);
    const t = window.setTimeout(() => {
      fetchReviews({ source: archive, statuses, search, limit: PAGE_SIZE, offset: page * PAGE_SIZE })
        .then((r) => {
          if (cancelled) return;
          setList(r);
          setError(null);
        })
        .catch((e) => !cancelled && setError(e.message))
        .finally(() => !cancelled && setListLoading(false));
    }, search ? 250 : 0);
    return () => {
      cancelled = true;
      window.clearTimeout(t);
    };
  }, [archive, statuses, search, page, reloadKey]);

  const counts = list?.counts ?? {};
  const countFor = (f: (typeof FILTERS)[number]) =>
    f.statuses.length === 0
      ? Object.values(counts).reduce((a, b) => a + (b || 0), 0)
      : f.statuses.reduce((a, s) => a + (counts[s] || 0), 0);

  const onChanged = useCallback(() => setReloadKey((k) => k + 1), []);
  const pages = Math.max(1, Math.ceil((list?.total ?? 0) / PAGE_SIZE));

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
        <div className="flex flex-wrap gap-1.5" role="group" aria-label="Review status">
          {FILTERS.map((f) => (
            <Button key={f.key} size="sm" variant={filter === f.key ? 'primary' : 'ghost'} aria-pressed={filter === f.key} onClick={() => setFilter(f.key)}>
              {f.label}
              <span className="tabular-nums opacity-70">{list ? countFor(f) : ''}</span>
            </Button>
          ))}
        </div>
        <label className="relative block w-full max-w-xs sm:ml-auto">
          <span className="sr-only">Search reviews</span>
          <input
            className={`${INPUT_CLASS} h-8 w-full text-[13px]`}
            placeholder="Search dataset id, title, DOI"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </label>
        <span className="flex items-center gap-2 text-[13px] text-muted">
          Signed in as <span className="font-bold text-ink">{login}</span>
          <button type="button" className="text-link hover:underline" onClick={onSignOut}>
            Sign out
          </button>
        </span>
      </div>

      {error ? <div className="rounded-md border border-danger bg-danger-tint px-4 py-3 text-sm text-danger-ink">{error}</div> : null}
      {list?.tables_missing ? (
        <div className="rounded-md border border-line bg-surface px-4 py-3 text-sm text-ink-2">
          No reviews yet. Run the <code>primary_paper_search</code> DAG to create them.
        </div>
      ) : null}

      <div className="grid gap-4 lg:grid-cols-[minmax(0,5fr)_minmax(0,7fr)]">
        <section className="min-w-0 rounded-md border border-line bg-surface shadow-card" aria-label="Datasets to review">
          <div className="flex items-center justify-between border-b border-line-2 px-4 py-3">
            <h2 className="m-0 text-[15px] font-bold text-ink">
              {FILTERS.find((f) => f.key === filter)?.label} · <span className="tabular-nums">{list?.total ?? 0}</span>
            </h2>
            {listLoading ? <Spinner /> : null}
          </div>
          <ul className={cx('m-0 list-none divide-y divide-line-2 p-0', listLoading && list && 'opacity-60')}>
            {(list?.items ?? []).map((item) => (
              <ReviewRow key={item.dataset_id} item={item} active={item.dataset_id === selected} onSelect={() => setSelected(item.dataset_id)} />
            ))}
            {list && list.items.length === 0 && !listLoading ? <li className="px-4 py-6 text-sm text-muted">Nothing here.</li> : null}
          </ul>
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

        <div className="min-w-0">
          {selected ? (
            <ReviewDetailPanel key={selected} source={archive} datasetId={selected} onChanged={onChanged} />
          ) : (
            <div className="rounded-md border border-dashed border-line px-4 py-10 text-center text-sm text-muted">
              Pick a dataset to see the papers the search weighed.
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

function ReviewRow({ item, active, onSelect }: { item: ReviewListItem; active: boolean; onSelect: () => void }) {
  const paperTitle = item.confirmed_doi && item.confirmed_doi !== item.choice_doi ? item.confirmed_doi : item.choice_title || item.choice_doi;
  return (
    <li>
      <button
        type="button"
        onClick={onSelect}
        aria-current={active ? 'true' : undefined}
        className={cx('flex w-full flex-col gap-1 px-4 py-3 text-left hover:bg-panel', active && 'bg-panel shadow-[inset_3px_0_0] shadow-accent')}
      >
        <span className="flex items-center gap-2">
          <span className="font-mono text-xs text-ink-3">{item.dataset_id}</span>
          <Tag tone={STATUS_TONE[item.status]}>{STATUS_LABEL[item.status]}</Tag>
          {item.confidence != null && item.status === 'proposed' ? (
            <span className="ml-auto text-xs tabular-nums text-muted" title="The model's confidence in its pick, 1-10">
              confidence {item.confidence}/10
            </span>
          ) : null}
        </span>
        <span className="line-clamp-2 text-[14px] font-bold leading-snug text-ink">{item.dataset_title || 'Untitled dataset'}</span>
        {paperTitle ? (
          <span className="line-clamp-2 text-[13px] leading-snug text-ink-2">
            {item.status === 'confirmed' ? 'Confirmed: ' : 'Pick: '}
            {paperTitle}
            {item.choice_year && item.status !== 'confirmed' ? ` (${item.choice_year})` : ''}
          </span>
        ) : (
          <span className="text-[13px] text-muted">{item.candidates} candidate{item.candidates === 1 ? '' : 's'}, no pick</span>
        )}
        {item.choice_found_by?.length && item.status === 'proposed' ? (
          <span className="flex flex-wrap gap-1">
            {item.choice_found_by.map((f) => (
              <span key={f} className="text-[11.5px] text-muted" title={FOUND_BY_HINT[f]}>
                · {FOUND_BY_LABEL[f] || f}
              </span>
            ))}
          </span>
        ) : null}
      </button>
    </li>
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

  // On narrow screens the detail sits below the list: bring it into view.
  useEffect(() => {
    if (window.matchMedia?.('(max-width: 1023px)').matches) panelRef.current?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }, [datasetId]);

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

  return (
    <section ref={panelRef} className="flex scroll-mt-16 flex-col gap-4 rounded-md border border-line bg-surface p-5 shadow-card" aria-labelledby="review-detail-title">
      <header className="flex flex-col gap-1.5">
        <div className="flex flex-wrap items-center gap-2">
          <span className="font-mono text-xs text-ink-3">
            {source} {datasetId}
          </span>
          <Tag tone={STATUS_TONE[review.status]}>{STATUS_LABEL[review.status]}</Tag>
          {review.reviewed_by ? (
            <span className="text-xs text-muted">
              by {review.reviewed_by}, {formatDate(review.reviewed_at)}
            </span>
          ) : null}
          {dataset.url ? (
            <a href={dataset.url} target="_blank" rel="noopener noreferrer" className="ml-auto text-[13px] text-link hover:underline">
              Open on DANDI
            </a>
          ) : null}
        </div>
        <h2 id="review-detail-title" className="m-0 text-[19px] font-bold leading-snug text-ink">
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
            disabled={!!busy || hasPrimary || review.status === 'rejected'}
            title={hasPrimary ? 'A paper is called primary; clear that call first' : 'Call every uncalled paper not primary'}
            onClick={() => run('none', () => markNoPrimaryPaper(source, datasetId))}
          >
            {busy === 'none' ? <Spinner /> : null}
            None of these: no primary paper
          </Button>
          <Note>A confirmed paper is mapped, with its citations, by the next daily primary_paper_apply run.</Note>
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
            {c.reviewed_by ? ` · ${c.reviewed_by}` : ''}
          </Tag>
        ) : null}
        {c.work_type && c.work_type !== 'article' ? <Tag tone="warn">{c.work_type}</Tag> : null}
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
        {calls.map((call) => (
          <Button
            key={call}
            size="sm"
            variant={c.review_call === call ? 'primary' : 'ghost'}
            aria-pressed={c.review_call === call}
            disabled={!!busy}
            onClick={() => onCall(c.review_call === call ? null : call, note)}
            title={c.review_call === call ? 'Click again to clear this call' : undefined}
          >
            {busy === `${c.doi}:${c.review_call === call ? null : call}` ? <Spinner /> : null}
            {CALL_LABEL[call]}
          </Button>
        ))}
        <label className="min-w-[12rem] flex-1">
          <span className="sr-only">Note for {c.doi}</span>
          <input className={`${INPUT_CLASS} h-8 w-full text-[12.5px]`} placeholder="Note (optional, saved with the call)" value={note} onChange={(e) => setNote(e.target.value)} />
        </label>
      </div>
    </article>
  );
}
