import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { Skeleton, Spinner } from '../components/Loading';
import { AiFoundMark, Button, Eyebrow, HoverCard, HoverRows, INPUT_CLASS, PaperOriginTag, Tab, Tabs, cx } from '../components/ui';
import { paperProvenance } from '../utils/paperProvenance';
import Benchmarks from './Benchmarks';
import PrimaryPaperReview from './PrimaryPaperReview';
import { formatDay, plural } from '../utils/reuseMetrics';
import {
  ARCHIVE_SOURCES,
  datasetDetailPath,
  fetchPaperMappingCitations,
  fetchPaperMappingDatasetDetail,
  fetchPaperMappingDatasets,
  fetchPaperMappingSummary,
  PaperMappingCitation,
  PaperMappingDatasetDetail,
  PaperMappingDatasetRow,
  PaperMappingSourceSummary,
  PaperMappingSummary,
} from '../services/api';
import {
  ClassificationProgress,
  classificationProgress,
  confidenceShort,
  modalityLabel,
  primaryQuote,
  reuseTypeLabel,
  reusedModalities,
  statusBadgeClass,
  statusFillClass,
  statusLabel,
} from '../utils/classification';

type SourceFilter = 'all' | 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';

/** Matches `animate-panel-out` in tailwind.config.js; the panel unmounts after it. */
const PANEL_CLOSE_MS = 220;
type SortKey =
  | 'mapped_papers'
  | 'citation_edges'
  | 'contexts_extracted'
  | 'latest_primary_publication_date'
  | 'latest_citing_publication_date'
  | 'title'
  | 'id'
  | 'source';

function formatDate(value?: string | null): string {
  return formatDay(value) ?? '—';
}

function formatNumber(value?: number | null): string {
  if (typeof value !== 'number') return '0';
  return value.toLocaleString();
}

/**
 * For counts that are null until the DAGs have written dataset_status: an
 * unknown count shows as a dash, not as zero.
 */
function formatCount(value?: number | null): string {
  if (typeof value !== 'number') return '—';
  return value.toLocaleString();
}

function truncate(text?: string | null, max = 160): string {
  if (!text) return '';
  if (text.length <= max) return text;
  return `${text.slice(0, max - 1)}…`;
}

const PAGE_SIZE = 20;

export default function PaperMappingDashboard() {
  // ?tab=review and ?tab=benchmarks open the two reviewer-only tabs.
  const [searchParams] = useSearchParams();
  const tabParam = searchParams.get('tab');
  const tab = tabParam === 'review' || tabParam === 'benchmarks' ? tabParam : 'mapping';
  const [sourceFilter, setSourceFilter] = useState<SourceFilter>('all');
  const [search, setSearch] = useState('');
  const [classificationBucketFilter, setClassificationBucketFilter] = useState<string | null>(null);
  const [sortBy, setSortBy] = useState<SortKey>('mapped_papers');
  const [sortOrder, setSortOrder] = useState<'asc' | 'desc'>('desc');
  const [page, setPage] = useState(1);

  const [summary, setSummary] = useState<PaperMappingSummary | null>(null);
  const [datasets, setDatasets] = useState<PaperMappingDatasetRow[]>([]);
  const [datasetCount, setDatasetCount] = useState(0);
  const [selectedDataset, setSelectedDataset] = useState<PaperMappingDatasetRow | null>(null);
  // The drill-down panel slides in when it mounts (CSS animation) and slides
  // out on close; `selectedDataset` stays set until the slide-out finishes.
  const [panelClosing, setPanelClosing] = useState(false);
  const closeTimer = useRef<number | null>(null);
  const panelRef = useRef<HTMLElement>(null);
  const [datasetDetail, setDatasetDetail] = useState<PaperMappingDatasetDetail | null>(null);
  const [citationsPreview, setCitationsPreview] = useState<PaperMappingCitation[]>([]);
  const [citationsTotal, setCitationsTotal] = useState(0);

  const [loading, setLoading] = useState(true);
  const [detailLoading, setDetailLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const sourceParam = sourceFilter === 'all' ? undefined : sourceFilter;
  const totalPages = Math.max(1, Math.ceil(datasetCount / PAGE_SIZE));

  useEffect(() => {
    setPage(1);
  }, [sourceFilter, search, classificationBucketFilter]);

  const openPanel = useCallback((dataset: PaperMappingDatasetRow) => {
    if (closeTimer.current !== null) {
      window.clearTimeout(closeTimer.current);
      closeTimer.current = null;
    }
    setPanelClosing(false);
    setSelectedDataset(dataset);
  }, []);

  const closePanel = useCallback(() => {
    setPanelClosing(true);
    if (closeTimer.current !== null) window.clearTimeout(closeTimer.current);
    closeTimer.current = window.setTimeout(() => {
      setSelectedDataset(null);
      setPanelClosing(false);
      closeTimer.current = null;
    }, PANEL_CLOSE_MS);
  }, []);

  useEffect(() => () => {
    if (closeTimer.current !== null) window.clearTimeout(closeTimer.current);
  }, []);

  useEffect(() => {
    closePanel();
  }, [classificationBucketFilter, closePanel]);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      setLoading(true);
      setError(null);
      try {
        const [summaryResp, datasetsResp] = await Promise.all([
          fetchPaperMappingSummary({ source: sourceParam }),
          fetchPaperMappingDatasets({
            source: sourceParam,
            search: search || undefined,
            classification_bucket: classificationBucketFilter || undefined,
            sort_by: sortBy,
            sort_order: sortOrder,
            limit: PAGE_SIZE,
            offset: (page - 1) * PAGE_SIZE,
          }),
        ]);
        if (cancelled) return;
        setSummary(summaryResp);
        setDatasets(datasetsResp.datasets);
        setDatasetCount(datasetsResp.count);
      } catch (err: any) {
        if (cancelled) return;
        setError(err?.message || String(err));
      } finally {
        if (!cancelled) setLoading(false);
      }
    }
    load();
    return () => {
      cancelled = true;
    };
  }, [page, search, sortBy, sortOrder, sourceParam, classificationBucketFilter]);

  useEffect(() => {
    let cancelled = false;
    async function loadDetail() {
      if (!selectedDataset) {
        setDatasetDetail(null);
        setCitationsPreview([]);
        return;
      }
      setDetailLoading(true);
      try {
        const [detailResp, citationsResp] = await Promise.all([
          fetchPaperMappingDatasetDetail(selectedDataset.source, selectedDataset.dataset_id),
          fetchPaperMappingCitations({
            source: selectedDataset.source,
            dataset_id: selectedDataset.dataset_id,
            limit: 25,
            offset: 0,
          }),
        ]);
        if (cancelled) return;
        setDatasetDetail(detailResp);
        setCitationsPreview(citationsResp.citations);
        setCitationsTotal(citationsResp.count ?? citationsResp.citations.length);
      } catch (err: any) {
        if (cancelled) return;
        setError(err?.message || String(err));
      } finally {
        if (!cancelled) setDetailLoading(false);
      }
    }
    loadDetail();
    return () => {
      cancelled = true;
    };
  }, [selectedDataset]);

  useEffect(() => {
    if (!selectedDataset || panelClosing) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') closePanel();
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [selectedDataset, panelClosing, closePanel]);

  // A click outside the drill-down slides it out. A click on another dataset
  // row is left to the row, which switches the panel to that dataset.
  useEffect(() => {
    if (!selectedDataset || panelClosing) return;
    const onPointerDown = (e: PointerEvent) => {
      if (e.button !== 0) return;
      const target = e.target;
      if (!(target instanceof Element)) return;
      if (panelRef.current?.contains(target) || target.closest('[data-opens-panel]')) return;
      closePanel();
    };
    document.addEventListener('pointerdown', onPointerDown);
    return () => document.removeEventListener('pointerdown', onPointerDown);
  }, [selectedDataset, panelClosing, closePanel]);

  const classificationBreakdown = useMemo(() => {
    if (!summary) return [];
    return Object.entries(summary.by_classification).sort((a, b) => b[1] - a[1]);
  }, [summary]);

  const toggleSort = (key: SortKey) => {
    if (sortBy === key) {
      setSortOrder((prev) => (prev === 'asc' ? 'desc' : 'asc'));
    } else {
      setSortBy(key);
      setSortOrder(key === 'title' || key === 'id' || key === 'source' ? 'asc' : 'desc');
    }
  };

  // Nothing fetched yet: placeholders. Later loads (filter, sort, page) keep the
  // previous data on screen, dimmed, so the layout doesn't jump.
  const firstLoad = loading && !summary;
  // Applied to everything that shows fetched data, so stale numbers are visibly stale.
  const reloadDim = `transition-opacity ${loading && !firstLoad ? 'opacity-50' : ''}`;

  return (
    <div className="min-h-screen bg-canvas text-ink">
      {/* Page header: continues the masthead's navy. */}
      <section className="bg-navy text-white">
        <div className="mx-auto flex max-w-[1440px] flex-col gap-2 px-4 pb-6 pt-5 sm:px-6 lg:px-8">
          <span className="font-mono text-xs uppercase tracking-[0.08em] text-navy-muted">NeuroD3 · Internal</span>
          <h1 className="m-0 text-[28px] font-bold leading-[1.1] tracking-[-0.005em] sm:text-[36px]">Paper Mapping Dashboard</h1>
          <p className="m-0 max-w-3xl text-[15px] leading-[1.45] text-navy-sub">
            Mapped primary papers, citation enrichment coverage, and whole-paper reuse classifications (Reuse / Mention /
            Neither, with verified quotes) across DANDI, OpenNeuro, CRCNS and SPARC.
          </p>
        </div>
      </section>

      {/* Sub-tabs: the mapping itself, and the two reviewer-only tabs. */}
      <div className="border-b border-line bg-surface">
        <div className="mx-auto max-w-[1440px] px-4 sm:px-6 lg:px-8">
          <Tabs label="Paper mapping views">
            <Tab to="/paper-mapping" active={tab === 'mapping'}>
              Mapping
            </Tab>
            <Tab to="/paper-mapping?tab=review" active={tab === 'review'}>
              Primary paper review
            </Tab>
            <Tab to="/paper-mapping?tab=benchmarks" active={tab === 'benchmarks'}>
              Benchmarks
            </Tab>
          </Tabs>
        </div>
      </div>

      {tab === 'review' ? (
        // The review page draws its own filter band and content width.
        <PrimaryPaperReview />
      ) : tab === 'benchmarks' ? (
        <Benchmarks />
      ) : (
      <>
      {/* Filter band */}
      <div className="border-b border-line bg-surface md:sticky md:top-[var(--masthead-h)] md:z-30">
        <div className="mx-auto flex max-w-[1440px] flex-wrap items-center gap-x-5 gap-y-2.5 px-4 py-2.5 sm:px-6 lg:px-8">
          <div className="flex flex-wrap items-center gap-1.5">
            <Eyebrow className="mr-0.5">Source</Eyebrow>
            {(['all', ...ARCHIVE_SOURCES] as SourceFilter[]).map((option) => (
              <Button
                key={option}
                size="sm"
                variant={sourceFilter === option ? 'primary' : 'ghost'}
                aria-pressed={sourceFilter === option}
                onClick={() => setSourceFilter(option)}
              >
                {option === 'all' ? 'All' : option}
              </Button>
            ))}
          </div>
          <label className="relative ml-auto block w-full max-w-md">
            <span className="sr-only">Search datasets</span>
            <input
              className={`${INPUT_CLASS} h-8 w-full text-[13px]`}
              placeholder="Search dataset id, title, or description"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
            />
          </label>
        </div>
      </div>

      <div className="mx-auto max-w-[1440px] px-4 py-6 sm:px-6 lg:px-8">

        {error ? (
          <div className="mb-6 rounded-md border border-danger bg-danger-tint px-4 py-3 text-sm text-danger-ink">{error}</div>
        ) : null}

        {/* All sources: the five totals. One archive: its funnel card takes the
            cards' place, since the totals would just repeat the funnel's numbers. */}
        {sourceFilter === 'all' ? (
        <div className={`grid gap-4 md:grid-cols-3 lg:grid-cols-5 ${reloadDim}`}>
          <SummaryCard
            loading={firstLoad}
            title="Ingested Datasets"
            value={formatCount(summary?.summary.ingested_datasets)}
            hint={
              typeof summary?.summary.ingested_total === 'number'
                ? `${formatNumber(summary.summary.ingested_total)} ingested, junk removed`
                : 'Run an ingestion DAG to compute'
            }
          />
          <SummaryCard
            loading={firstLoad}
            title="Junk Excluded"
            value={formatCount(summary?.summary.junk_datasets)}
            hint="Test, placeholder and empty uploads; hidden from the dataset list"
          />
          <SummaryCard
            loading={firstLoad}
            title="Datasets With Mapped Papers"
            value={formatNumber(summary?.summary.datasets_with_mapped_papers)}
            hint={
              typeof summary?.summary.ingested_datasets === 'number' && summary.summary.ingested_datasets > 0
                ? `${Math.round((100 * summary.summary.datasets_with_mapped_papers) / summary.summary.ingested_datasets)}% of ingested`
                : undefined
            }
          />
          <SummaryCard title="Distinct Primary Papers" loading={firstLoad} value={formatNumber(summary?.summary.distinct_mapped_primary_papers)} />
          <SummaryCard title="Citation Edges" loading={firstLoad} value={formatNumber(summary?.summary.citation_edges)} />
        </div>
        ) : (
          <section aria-labelledby="source-breakdown-heading">
            <h2 id="source-breakdown-heading" className="sr-only">
              Source Breakdown
            </h2>
            {/* Only the filtered archive: right after a click `summary` is still the
                previous response (all four archives) until the new fetch lands. */}
            {(summary?.by_source || []).filter((entry) => entry.source === sourceFilter).map((entry) => (
              <div key={entry.source} className={`rounded-md border border-line bg-surface p-4 shadow-card ${reloadDim}`}>
                <div className="text-[17px] font-bold text-ink">{entry.source}</div>
                <div className="mt-3 grid gap-x-8 gap-y-2 text-sm text-ink-2 md:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
                  <div className="grid grid-cols-2 gap-2">
                    <DatasetFunnelRows entry={entry} />
                  </div>
                  <div className="grid grid-cols-2 content-start gap-2">
                    <span className="font-medium text-ink">Papers and citations</span>
                    <span />
                    <PrimaryPapersRow entry={entry} />
                    <span>Citation edges</span>
                    <span className="text-right">{formatNumber(entry.citation_edges)}</span>
                    <span>Contexts</span>
                    <span className="text-right">{formatNumber(entry.citations_with_contexts)}</span>
                    <span>Classified edges</span>
                    <span className="text-right">{formatNumber(entry.classified_edges)}</span>
                  </div>
                </div>
              </div>
            ))}
            {!summary?.by_source?.some((entry) => entry.source === sourceFilter) ? (
              loading || !summary ? (
                <SourceCardSkeleton source={sourceFilter} />
              ) : (
                <div className="rounded-md border border-line bg-surface p-4 text-sm text-muted shadow-card">
                  No paper-mapping tables for {sourceFilter} yet. Run its paper-mapping DAG.
                </div>
              )
            ) : null}
          </section>
        )}

        {summary ? (
          <div className={reloadDim}>
            <ClassificationDistribution
              progress={classificationProgress(summary.summary.citation_edges, summary.by_classification)}
            />
          </div>
        ) : firstLoad ? (
          <ClassificationDistributionSkeleton />
        ) : null}

        <div className="mt-6 grid gap-6 lg:grid-cols-[minmax(0,2fr)_minmax(320px,1fr)]">
          {/* min-w-0: on phones the table scrolls inside this card instead of widening the page. */}
          <section className="min-w-0 rounded-md border border-line bg-surface shadow-card">
            <div className="flex items-center justify-between border-b border-line-2 px-4 py-3">
              <div>
                <h2 className="m-0 border-b-[3px] border-line-rule pb-2 text-[17px] font-bold text-ink">Mapped Datasets</h2>
                <p className="text-sm text-muted">
                  {firstLoad ? 'Loading datasets…' : `${formatNumber(datasetCount)} datasets in current view`}
                  {classificationBucketFilter ? (
                    <>
                      {' '}
                      <span className="text-ink-2">
                        · filtered by classification:{' '}
                        <span className="font-medium">{classificationBucketFilter.replace(/_/g, ' ')}</span>
                      </span>
                      <button
                        type="button"
                        onClick={() => setClassificationBucketFilter(null)}
                        className="ml-2 text-link hover:underline"
                      >
                        Clear
                      </button>
                    </>
                  ) : null}
                </p>
              </div>
              {loading ? (
                <span className="flex items-center gap-2 text-sm text-muted">
                  <Spinner />
                  Loading…
                </span>
              ) : null}
            </div>

            <div className="overflow-x-auto">
              <table className="min-w-full divide-y divide-line-2 text-left text-sm">
                <thead className="bg-panel-head text-[11px] font-bold uppercase tracking-[0.06em] text-muted">
                  <tr>
                    <SortableHeader label="Source" active={sortBy === 'source'} order={sortOrder} onClick={() => toggleSort('source')} />
                    <SortableHeader label="Dataset" active={sortBy === 'id'} order={sortOrder} onClick={() => toggleSort('id')} />
                    <SortableHeader label="Title" active={sortBy === 'title'} order={sortOrder} onClick={() => toggleSort('title')} />
                    <SortableHeader
                      label="Mapped Papers"
                      active={sortBy === 'mapped_papers'}
                      order={sortOrder}
                      onClick={() => toggleSort('mapped_papers')}
                    />
                    <SortableHeader
                      label="Citation Edges"
                      active={sortBy === 'citation_edges'}
                      order={sortOrder}
                      onClick={() => toggleSort('citation_edges')}
                    />
                    <SortableHeader
                      label="Contexts"
                      active={sortBy === 'contexts_extracted'}
                      order={sortOrder}
                      onClick={() => toggleSort('contexts_extracted')}
                    />
                  </tr>
                </thead>
                <tbody
                  aria-busy={loading}
                  className={`divide-y divide-line-3 ${reloadDim}`}
                >
                  {firstLoad ? <TableSkeletonRows rows={8} columns={6} /> : null}
                  {datasets.map((dataset) => {
                    const isSelected =
                      selectedDataset?.source === dataset.source && selectedDataset?.dataset_id === dataset.dataset_id;
                    return (
                      <tr
                        key={`${dataset.source}:${dataset.dataset_id}`}
                        data-opens-panel
                        className={`cursor-pointer transition hover:bg-panel-head ${isSelected ? 'bg-reuse-tint' : ''}`}
                        onClick={() => openPanel(dataset)}
                      >
                        <td className="px-4 py-3 align-top">
                          <span className="rounded border border-chip-border bg-chip-bg px-2 py-0.5 text-xs text-chip-text">{dataset.source}</span>
                        </td>
                        <td className="px-4 py-3 align-top font-mono text-xs text-ink-2">{dataset.dataset_id}</td>
                        <td className="px-4 py-3 align-top">
                          <Link
                            to={datasetDetailPath(dataset.source, dataset.dataset_id)}
                            className="font-medium text-ink hover:text-link hover:underline transition-colors"
                            onClick={(e) => e.stopPropagation()}
                          >
                            {truncate(dataset.dataset_title, 80) || 'Untitled dataset'}
                          </Link>
                          <div className="mt-1 text-xs text-muted">{truncate(dataset.dataset_description, 110) || 'No description'}</div>
                        </td>
                        <td className="px-4 py-3 align-top">{formatNumber(dataset.mapped_papers_count)}</td>
                        <td className="px-4 py-3 align-top">{formatNumber(dataset.citation_edges_count)}</td>
                        <td className="px-4 py-3 align-top">{formatNumber(dataset.contexts_extracted_count)}</td>
                      </tr>
                    );
                  })}
                  {!loading && datasets.length === 0 ? (
                    <tr>
                      <td className="px-4 py-6 text-sm text-muted" colSpan={6}>
                        No mapped datasets match the current filters.
                      </td>
                    </tr>
                  ) : null}
                </tbody>
              </table>
            </div>

            <div className="flex items-center justify-between border-t border-line-2 px-4 py-3 text-sm text-ink-2">
              <span>
                Page {page} of {totalPages}
              </span>
              <div className="flex gap-2">
                <button
                  type="button"
                  disabled={page <= 1}
                  onClick={() => setPage((prev) => Math.max(1, prev - 1))}
                  className="h-8 rounded-[5px] border border-line bg-surface px-3 text-[13px] font-bold text-ink-2 hover:bg-panel disabled:cursor-not-allowed disabled:opacity-50"
                >
                  Previous
                </button>
                <button
                  type="button"
                  disabled={page >= totalPages}
                  onClick={() => setPage((prev) => Math.min(totalPages, prev + 1))}
                  className="h-8 rounded-[5px] border border-line bg-surface px-3 text-[13px] font-bold text-ink-2 hover:bg-panel disabled:cursor-not-allowed disabled:opacity-50"
                >
                  Next
                </button>
              </div>
            </div>
          </section>

          {/* Phones: `contents` lets the Snapshot join the single column on its own,
              so the Snapshot (the filter) can sit above the table.
              Desktop: an ordinary sidebar. */}
          <aside className="contents lg:block lg:space-y-6">
            <section className="order-first rounded-md border border-line bg-surface p-4 shadow-card lg:order-none">
              <h2 className="m-0 border-b-[3px] border-line-rule pb-2 text-[17px] font-bold text-ink">Classification Snapshot</h2>
              <p className="mt-1 text-xs text-muted">
                Click a row to show only datasets that have at least one edge in that bucket. Click again to clear.
              </p>
              <div className={`mt-3 space-y-2 text-sm ${reloadDim}`}>
                {firstLoad ? (
                  [0, 1, 2, 3].map((i) => <Skeleton key={i} className="h-9 rounded" />)
                ) : classificationBreakdown.length ? (
                  classificationBreakdown.map(([bucket, count]) => {
                    const active = classificationBucketFilter === bucket;
                    return (
                      <button
                        key={bucket}
                        type="button"
                        onClick={() =>
                          setClassificationBucketFilter((prev) => (prev === bucket ? null : bucket))
                        }
                        className={`flex w-full items-center justify-between rounded px-3 py-2 text-left transition ${
                          active
                            ? 'bg-reuse-tint ring-2 ring-reuse-soft'
                            : 'bg-panel-head hover:bg-panel'
                        }`}
                      >
                        <span className="flex items-center gap-2 text-ink-2">
                          <span className={`inline-block h-2.5 w-2.5 ${statusFillClass(bucket)}`} aria-hidden="true" />
                          {statusLabel(bucket)}
                        </span>
                        <span className="font-medium text-ink">{formatNumber(count)}</span>
                      </button>
                    );
                  })
                ) : (
                  <p className="text-muted">No classification rows yet. Run the paper_reuse_classification DAG after paper mapping.</p>
                )}
              </div>
            </section>
          </aside>
        </div>

        {selectedDataset ? (
        <aside
          ref={panelRef}
          role="dialog"
          aria-modal="false"
          aria-label={`Dataset drill-down: ${selectedDataset.source} ${selectedDataset.dataset_id}`}
          className={`fixed inset-y-0 right-0 z-40 flex w-full max-w-3xl flex-col border-l border-line bg-canvas shadow-pop motion-reduce:animate-none ${
            panelClosing ? 'animate-panel-out' : 'animate-panel-in'
          }`}
        >
          <div className="flex shrink-0 items-start justify-between gap-3 border-b border-line-2 bg-surface px-4 py-3">
            <div>
              <h2 className="m-0 border-b-[3px] border-line-rule pb-2 text-[17px] font-bold text-ink">Dataset Drill-down</h2>
              <p className="text-sm text-muted">
                {selectedDataset.source} {selectedDataset.dataset_id}
              </p>
            </div>
            <button
              type="button"
              onClick={closePanel}
              aria-label="Close drill-down"
              className="rounded px-2 py-1 text-lg leading-none text-muted hover:bg-panel hover:text-ink"
            >
              ✕
            </button>
          </div>
          <div className="flex min-h-0 flex-1 flex-col overflow-y-auto p-4">
            {detailLoading ? (
              <p className="flex items-center gap-2 text-sm text-muted">
                <Spinner />
                Loading dataset detail…
              </p>
            ) : null}
            {!detailLoading && datasetDetail ? (
              <div className="flex min-h-0 flex-1 flex-col gap-6">
                <div className="shrink-0 rounded-[5px] border border-line-2 bg-surface p-4">
                  <div className="flex flex-wrap items-start justify-between gap-3">
                    <div>
                      <div className="text-[11px] font-bold uppercase tracking-[0.06em] text-muted">{datasetDetail.dataset.source}</div>
                      <h3 className="mt-1 text-lg font-bold">
                        <Link
                          to={datasetDetailPath(datasetDetail.dataset.source, datasetDetail.dataset.dataset_id)}
                          className="hover:text-link hover:underline transition-colors"
                        >
                          {datasetDetail.dataset.dataset_title || datasetDetail.dataset.dataset_id}
                        </Link>
                      </h3>
                      <p className="mt-2 max-w-3xl text-sm text-ink-2">
                        {datasetDetail.dataset.dataset_description || 'No description available.'}
                      </p>
                    </div>
                    {datasetDetail.dataset.url ? (
                      <a
                        href={datasetDetail.dataset.url}
                        target="_blank"
                        rel="noreferrer"
                        className="inline-flex h-[38px] items-center rounded-[5px] border border-accent bg-surface px-4 text-sm font-bold text-ink no-underline hover:bg-panel hover:text-ink hover:no-underline"
                      >
                        Open dataset
                      </a>
                    ) : null}
                  </div>
                  <div className="mt-4 grid grid-cols-2 gap-3 sm:grid-cols-4">
                    <MiniStat label="Mapped primary papers" value={formatNumber(datasetDetail.dataset.mapped_papers_count)} />
                    <MiniStat label="Citation edges" value={formatNumber(datasetDetail.dataset.citation_edges_count)} />
                    <MiniStat label="Contexts extracted" value={formatNumber(datasetDetail.dataset.contexts_extracted_count)} />
                    <MiniStat label="Latest citing date" value={formatDate(datasetDetail.dataset.latest_citing_publication_date)} />
                  </div>
                </div>

                <div className="flex min-h-0 flex-1 flex-col gap-6">
                  <section className="shrink-0">
                    <h4 className="mb-3 flex items-baseline gap-3 text-xs font-bold uppercase tracking-[0.06em] text-muted">
                      <span>
                        Primary Papers <span className="font-normal normal-case text-muted">({formatNumber(datasetDetail.primary_papers.length)})</span>
                      </span>
                      {datasetDetail.review_status ? (
                        <Link
                          to={`/paper-mapping?tab=review&archive=${encodeURIComponent(datasetDetail.dataset.source)}&status=all&dataset=${encodeURIComponent(datasetDetail.dataset.dataset_id)}`}
                          className="ml-auto font-normal normal-case tracking-normal text-link hover:underline"
                          title="Open this dataset in the primary paper review (reviewers sign in)"
                        >
                          Review: {datasetDetail.review_status.replace(/_/g, ' ')} →
                        </Link>
                      ) : null}
                    </h4>
                    {/* Own scroller, so a long list does not push Citing Papers out of view. */}
                    <div className="max-h-[20vh] space-y-3 overflow-y-auto overscroll-contain pr-1">
                      {datasetDetail.primary_papers.map((paper) => (
                        <div key={paper.paper_doi} className="rounded-[5px] border border-line-2 bg-surface p-4">
                          <div className="flex flex-wrap items-start justify-between gap-2">
                            <div>
                              <div className="font-medium text-ink">{paper.paper_title || paper.paper_doi}</div>
                              {paperProvenance(paper.doi_source, paper.review_confirmation).chip && (
                                <div className="mt-1">
                                  <PaperOriginTag origin={paperProvenance(paper.doi_source, paper.review_confirmation)} />
                                </div>
                              )}
                              <div className="mt-1 font-mono text-xs text-muted">{paper.paper_doi}</div>
                            </div>
                            <span className="rounded bg-neither-tint px-2 py-1 text-xs font-bold text-neither-ink">
                              {paper.relation_type || 'mapped'}
                            </span>
                          </div>
                          <div className="mt-3 grid grid-cols-2 gap-2 text-sm text-ink-2">
                            <span>Publication date</span>
                            <span className="text-right">{formatDate(paper.publication_date)}</span>
                            <span>Citing papers</span>
                            <span className="text-right">{formatNumber(paper.citing_papers_count)}</span>
                            <span>Contexts on edges</span>
                            <span className="text-right">{formatNumber(paper.citations_with_contexts_count)}</span>
                            <span>Placeholder classifications</span>
                            <span className="text-right">{formatNumber(paper.placeholder_classification_edges_count)}</span>
                          </div>
                        </div>
                      ))}
                      {datasetDetail.primary_papers.length === 0 ? <p className="text-sm text-muted">No primary papers found.</p> : null}
                    </div>
                  </section>

                  {/* Fills the rest of the panel and scrolls on its own, like Primary Papers. */}
                  <section className="flex min-h-[14rem] flex-1 flex-col">
                    <h4 className="text-xs font-bold uppercase tracking-[0.06em] text-muted">
                      Citing Papers <span className="font-normal normal-case text-muted">({formatNumber(citationsTotal)})</span>
                    </h4>
                    <p className="mb-3 mt-1 text-xs text-muted">
                      Showing {formatNumber(citationsPreview.length)} of {formatNumber(citationsTotal)}, classified papers first
                      (Reuse, then other labels), then newest.
                    </p>
                    <div className="min-h-0 flex-1 space-y-3 overflow-y-auto overscroll-contain pr-1">
                      {citationsPreview.map((citation) => {
                        const firstContext = citation.citation_contexts?.[0]?.context;
                        const conf = confidenceShort(citation.confidence);
                        const typeLabel = reuseTypeLabel(citation.reuse_type, citation.reuse_type_other);
                        const modalities = reusedModalities(citation.reused_modalities);
                        const quote = primaryQuote(citation.evidence_quotes);
                        const hallucinated = (citation.hallucinated_quote_count ?? 0) > 0;
                        return (
                          <div key={`${citation.primary_paper_doi}:${citation.citing_paper_doi}`} className="rounded-[5px] border border-line-2 bg-surface p-4">
                            <div className="flex flex-wrap items-start justify-between gap-2">
                              <div>
                                <div className="font-medium text-ink">{citation.citing_paper_title || citation.citing_paper_doi}</div>
                                <div className="mt-1 font-mono text-xs text-muted">{citation.citing_paper_doi}</div>
                              </div>
                              <div className="flex items-center gap-2">
                                <span
                                  className={`rounded px-2 py-1 text-xs font-bold ring-1 ${statusBadgeClass(citation.classification_status)}`}
                                  title={citation.mode ? `${citation.mode} mode, prompt v${citation.prompt_version ?? '?'}` : undefined}
                                >
                                  {statusLabel(citation.classification_status)}
                                </span>
                                {citation.confidence != null && citation.confidence > 0 && (
                                  <span className={`text-xs font-medium ${conf.color}`}>
                                    {conf.text}
                                  </span>
                                )}
                              </div>
                            </div>
                            {(typeLabel || modalities.length > 0 || citation.same_lab === true || citation.source_archive) && (
                              <div className="mt-2 flex flex-wrap items-center gap-1.5">
                                {typeLabel && (
                                  <span className="rounded bg-tan-tint px-2 py-0.5 text-[11px] font-bold text-tan-ink">
                                    {typeLabel}
                                  </span>
                                )}
                                {modalities.map((m) => (
                                  <span key={m} className="rounded border border-chip-border bg-chip-bg px-2 py-0.5 text-[11px] text-chip-text">
                                    {modalityLabel(m)}
                                  </span>
                                ))}
                                {citation.same_lab === true && (
                                  <span className="rounded bg-neither-tint px-2 py-0.5 text-[11px] font-bold text-neither-ink">
                                    Same lab
                                  </span>
                                )}
                                {citation.source_archive && (
                                  <span className="text-[11px] text-muted">via {citation.source_archive}</span>
                                )}
                              </div>
                            )}
                            <div className="mt-3 grid grid-cols-2 gap-2 text-sm text-ink-2">
                              <span>Primary paper</span>
                              <span className="text-right">{truncate(citation.primary_paper_title || citation.primary_paper_doi, 36)}</span>
                              <span>Citation date</span>
                              <span className="text-right">{formatDate(citation.citing_publication_date || citation.citing_publication_date_from_papers)}</span>
                              <span>Full text</span>
                              <span className="text-right">{citation.citing_text_status ? statusLabel(citation.citing_text_status) : '—'}</span>
                              <span>Contexts found</span>
                              <span className="text-right">{formatNumber(citation.citation_contexts?.length || 0)}</span>
                            </div>
                            {quote && (
                              <blockquote
                                className="mt-3 border-l-2 border-line-rule pl-3 text-sm text-ink-2"
                                title={quote.match_type ? `Verified against the paper text (${quote.match_type})` : undefined}
                              >
                                “{truncate(quote.quote, 320)}”
                              </blockquote>
                            )}
                            {citation.reasoning && (
                              <div className="mt-2 text-xs text-muted italic">
                                {truncate(citation.reasoning, 240)}
                              </div>
                            )}
                            {hallucinated && (
                              <div className="mt-1 text-xs text-danger-ink">
                                {citation.hallucinated_quote_count} quote{citation.hallucinated_quote_count === 1 ? '' : 's'} could not be matched word for word
                              </div>
                            )}
                            {!quote && (
                              <div className="mt-3 rounded-[5px] bg-panel p-3 text-sm text-ink-2">
                                {firstContext ? truncate(firstContext, 280) : 'No extracted citation context stored yet.'}
                              </div>
                            )}
                          </div>
                        );
                      })}
                      {citationsPreview.length === 0 ? <p className="text-sm text-muted">No citation rows found for this dataset.</p> : null}
                    </div>
                  </section>
                </div>
              </div>
            ) : null}
          </div>
        </aside>
        ) : null}
      </div>
      </>
      )}
    </div>
  );
}

function percent(share: number): string {
  if (share <= 0) return '0%';
  if (share < 0.001) return '<0.1%';
  return `${(share * 100).toFixed(share < 0.1 ? 1 : 0)}%`;
}

/**
 * Two stacked bars: how many citation edges have been attempted at all, and
 * how the attempted ones split by outcome. One bar over every edge would hide
 * the outcomes while most edges are still unclassified.
 */
function ClassificationDistribution({ progress }: { progress: ClassificationProgress }) {
  const [hovered, setHovered] = useState<string | null>(null);
  const { total, attempted, notYet, attemptedShare, outcomes } = progress;
  const segment = (key: string, share: number, fill: { color?: string; className?: string }, tip: string) => (
    <div
      key={key}
      role="img"
      aria-label={tip}
      title={tip}
      onMouseEnter={() => setHovered(key)}
      onMouseLeave={() => setHovered(null)}
      className={`h-full transition-opacity ${fill.className ?? ''}`}
      style={{
        width: `${share * 100}%`,
        minWidth: share > 0 ? 3 : 0,
        backgroundColor: fill.color,
        opacity: hovered && hovered !== key ? 0.45 : 1,
      }}
    />
  );

  return (
    <section className="mt-4 rounded-md border border-line bg-surface p-4 shadow-card">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="m-0 border-b-[3px] border-line-rule pb-2 text-[17px] font-bold text-ink">Classification Progress</h2>
        <p className="text-sm text-muted">
          <span className="font-bold text-ink">{formatNumber(attempted)}</span> of {formatNumber(total)} citation
          edges attempted ({percent(attemptedShare)}) · {formatNumber(notYet)} not yet classified
        </p>
      </div>

      <div className="mt-3 flex h-3 w-full gap-[2px] overflow-hidden bg-surface" aria-label="Attempted vs not yet classified">
        {segment('attempted', attemptedShare, { className: 'bg-primary' }, `Attempted: ${formatNumber(attempted)} (${percent(attemptedShare)})`)}
        {segment('not_yet', 1 - attemptedShare, { className: 'bg-line' }, `Not yet classified: ${formatNumber(notYet)} (${percent(1 - attemptedShare)})`)}
      </div>

      <h3 className="mt-5 text-[15.5px] font-bold text-ink">Outcome of attempted edges</h3>
      {outcomes.length ? (
        <>
          <div className="mt-2 flex h-6 w-full gap-[2px] overflow-hidden" aria-label="Outcome of attempted edges">
            {outcomes.map((o) =>
              segment(o.key, o.share, { className: o.fill }, `${o.label}: ${formatNumber(o.count)} (${percent(o.share)} of attempted)`),
            )}
          </div>
          <ul className="mt-3 flex flex-wrap gap-x-5 gap-y-2 text-sm">
            {outcomes.map((o) => (
              <li
                key={o.key}
                className="flex items-center gap-2"
                onMouseEnter={() => setHovered(o.key)}
                onMouseLeave={() => setHovered(null)}
              >
                <span className={`inline-block h-2.5 w-2.5 ${o.fill}`} aria-hidden="true" />
                <span className="text-ink-2">{o.label}</span>
                <span className="font-bold text-ink">{formatNumber(o.count)}</span>
                <span className="text-muted">{percent(o.share)}</span>
              </li>
            ))}
          </ul>
        </>
      ) : (
        <p className="mt-2 text-sm text-muted">Nothing classified yet. Run the paper_reuse_classification DAG.</p>
      )}
    </section>
  );
}

function SummaryCard({ title, value, hint, loading = false }: { title: string; value: string; hint?: string; loading?: boolean }) {
  return (
    <div className="rounded-md border border-line bg-surface p-4 shadow-card" aria-busy={loading}>
      <div className="text-[11px] font-bold uppercase tracking-[0.06em] text-muted">{title}</div>
      {loading ? (
        <Skeleton className="mt-2 h-9 w-24 rounded" />
      ) : (
        <div className="mt-2 text-[32px] font-bold leading-[1.05] tabular-nums text-ink">{value}</div>
      )}
      {hint ? <div className="mt-1 text-xs text-muted">{hint}</div> : null}
    </div>
  );
}

/** Where a card note sends a reviewer: the review tab, filtered. */
function reviewLink(source: string, status: string): string {
  return `/paper-mapping?tab=review&archive=${encodeURIComponent(source)}&status=${status}`;
}

/** A short AI note beside a funnel row: the sparkle and a count, a link when it has somewhere to go. */
function AiNote({ text, to, title }: { text: string; to?: string; title: string }) {
  const body = (
    <>
      <AiFoundMark title={title} />
      {text}
    </>
  );
  const cls = 'inline-flex shrink-0 items-center gap-1 text-[12px] leading-none';
  return to ? (
    <Link to={to} title={title} className={cx(cls, 'text-primary hover:underline')}>
      {body}
    </Link>
  ) : (
    <span title={title} className={cx(cls, 'text-muted')}>
      {body}
    </span>
  );
}

/** One funnel row: a dot, a label with its details on hover, an optional AI note, and the count. */
function FunnelRow({
  dot,
  label,
  details,
  note,
  value,
  tone,
}: {
  dot?: string;
  label: string;
  details?: React.ReactNode;
  note?: React.ReactNode;
  value: React.ReactNode;
  tone?: string;
}) {
  return (
    <>
      <span className={cx('flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1', tone)}>
        {dot ? <span className={`inline-block h-2.5 w-2.5 shrink-0 rounded-full ${dot}`} aria-hidden="true" /> : null}
        {details ? <HoverCard label={label}>{details}</HoverCard> : <span>{label}</span>}
        {note}
      </span>
      <span className={cx('text-right', tone)}>{value}</span>
    </>
  );
}

// The four origins of a mapped primary paper (utils/paperProvenance; counted in api/main.py).
const AI_RECOVERED = 'Found by our AI search, confirmed by admin';
const IMPORTED_REVIEW = "Imported from find_reuse's review";
const ADDED_BY_ADMIN = 'Added by admin';
const ORIGIN_ORDER_HINT = 'One with several origins counts once, in the first line that applies.';
const AI_HELP = 'Found by our weekly AI search and confirmed by admin; nothing else put them on the site';

/** The colour of each origin in the funnel bar and its legend. */
const ORIGIN_SWATCH = {
  records: 'bg-reuse',
  imported: 'bg-primary',
  admin: 'bg-primary-soft',
  ai: 'bg-reuse-soft',
};

/**
 * One archive's dataset funnel: ingested (junk removed) split into mapped /
 * no paper found / pending, then junk. Each row keeps one line; its breakdown
 * (by origin, the AI review, junk reasons) is in a hover card. Shows only the
 * dataset count until the DAGs have written dataset_status.
 */
function DatasetFunnelRows({ entry }: { entry: PaperMappingSourceSummary }) {
  if (typeof entry.ingested_datasets !== 'number') {
    return (
      <>
        <span>Datasets</span>
        <span className="text-right">{formatNumber(entry.datasets_with_mapped_papers)}</span>
      </>
    );
  }
  const ingested = entry.ingested_datasets;
  const mapped = entry.datasets_with_mapped_papers;
  const noPaper = entry.no_paper_datasets ?? 0;
  const pending = entry.pending_datasets ?? 0;
  const pct = (n: number) => (ingested > 0 ? `${(100 * n) / ingested}%` : '0%');
  const share = (n: number) => (ingested > 0 ? ` (${Math.round((100 * n) / ingested)}%)` : '');
  const withShare = (n: number) => (
    <>
      {formatNumber(n)}
      <span className="text-muted">{share(n)}</span>
    </>
  );
  const review = entry.ai_review;
  const byAi = entry.datasets_recovered_by_ai ?? 0;
  const imported = entry.datasets_imported_review ?? 0;
  const byAdmin = entry.datasets_added_by_admin ?? 0;
  const reviewed = byAi + imported + byAdmin;
  // Archives the review has touched; elsewhere the hovers say the AI search hasn't run yet.
  const searched = reviewed > 0 || (review ? review.waiting + review.searched_no_paper + review.confirmed_not_mapped > 0 : false);
  const fromRecords = Math.max(0, mapped - reviewed);
  const swatch = (cls: string) => <span className={`mr-1.5 inline-block h-2 w-3 rounded-sm align-middle ${cls}`} aria-hidden="true" />;
  const originRows: Array<[React.ReactNode, React.ReactNode]> = [
    [<>{swatch(ORIGIN_SWATCH.records)}From {entry.source}'s records</>, formatNumber(fromRecords)],
  ];
  // All four lines for an archive the review has touched, zeros included; elsewhere only the two that can apply.
  if (searched || imported > 0) originRows.push([<>{swatch(ORIGIN_SWATCH.imported)}{IMPORTED_REVIEW}</>, formatNumber(imported)]);
  if (searched || byAdmin > 0) originRows.push([<>{swatch(ORIGIN_SWATCH.admin)}{ADDED_BY_ADMIN}</>, formatNumber(byAdmin)]);
  originRows.push([<>{swatch(ORIGIN_SWATCH.ai)}{AI_RECOVERED}</>, formatNumber(byAi)]);
  const mappedParts = [
    imported > 0 ? `${formatNumber(imported)} from an imported review` : '',
    byAdmin > 0 ? `${formatNumber(byAdmin)} added by admin` : '',
    byAi > 0 ? `${formatNumber(byAi)} found by AI` : '',
  ].filter(Boolean);
  const junk = Object.entries(entry.junk_reasons || {});
  return (
    <>
      <span className="font-medium text-ink">Ingested datasets</span>
      <span className="text-right font-medium text-ink">{formatNumber(ingested)}</span>
      <div
        className="col-span-2 flex h-2 overflow-hidden rounded-full bg-line-2"
        role="img"
        aria-label={`${formatNumber(mapped)} mapped${mappedParts.length ? ` (${mappedParts.join(', ')})` : ''}, ${formatNumber(noPaper)} no paper found, ${formatNumber(pending)} pending`}
      >
        <div className={ORIGIN_SWATCH.records} style={{ width: pct(fromRecords) }} />
        {/* Mapped through a review instead of the archive's records, one shade per origin. */}
        <div className={ORIGIN_SWATCH.imported} style={{ width: pct(imported) }} title={`${formatNumber(imported)} imported from find_reuse's review`} />
        <div className={ORIGIN_SWATCH.admin} style={{ width: pct(byAdmin) }} title={`${formatNumber(byAdmin)} added by admin`} />
        <div className={ORIGIN_SWATCH.ai} style={{ width: pct(byAi) }} title={`${formatNumber(byAi)} found by our AI search and confirmed by admin`} />
        <div className="bg-bar" style={{ width: pct(noPaper) }} />
        <div className="bg-mention" style={{ width: pct(pending) }} />
      </div>
      <FunnelRow
        dot="bg-reuse"
        label="Mapped"
        value={withShare(mapped)}
        details={
          <>
            <span className="mb-1.5 block font-medium text-ink">Datasets with a primary paper</span>
            <HoverRows rows={originRows} />
            {reviewed > 0 ? <span className="mt-1.5 block text-muted">{ORIGIN_ORDER_HINT}</span> : null}
            {!searched ? <span className="mt-2 block text-muted">The weekly AI search covers DANDI only so far.</span> : null}
          </>
        }
        // No link: the review tab has no list of exactly these (its Confirmed filter also holds imported and admin-added ones).
        note={byAi > 0 ? <AiNote text={`${plural(byAi, 'dataset', 'datasets')} by AI`} title={AI_HELP} /> : null}
      />
      <FunnelRow
        dot="bg-bar"
        label="No paper found"
        value={withShare(noPaper)}
        details={
          searched && review ? (
            <>
              <span className="mb-1.5 block font-medium text-ink">Where the AI search stands</span>
              <HoverRows
                rows={[
                  ['AI found papers, needs review', formatNumber(review.waiting)],
                  ...(review.confirmed_not_mapped > 0
                    ? ([['Confirmed by admin, mapped on the next run', formatNumber(review.confirmed_not_mapped)]] as Array<[string, string]>)
                    : []),
                  ['AI searched, no primary paper', formatNumber(review.searched_no_paper)],
                  ['Not searched by AI yet', formatNumber(review.not_searched)],
                ]}
              />
            </>
          ) : (
            <>
              <span className="mb-1.5 block font-medium text-ink">Mapping ran; the archive's records name no paper</span>
              <HoverRows rows={[['Not searched by AI yet', formatNumber(review ? review.not_searched : noPaper)]]} />
              <span className="mt-2 block text-muted">The weekly AI search covers DANDI only so far.</span>
            </>
          )
        }
        note={
          review && review.waiting > 0 ? (
            <AiNote
              text={`${formatNumber(review.waiting)} to review →`}
              to={reviewLink(entry.source, 'waiting')}
              title="The AI search proposed a paper, or an admin marked it unsure; reviewers sign in to call it"
            />
          ) : null
        }
      />
      <FunnelRow
        dot="bg-mention"
        label="Pending"
        value={withShare(pending)}
        details={
          <>
            <span className="block text-ink">Not mapped yet: the mapping DAG hasn't reached these.</span>
            {typeof entry.never_published_datasets === 'number' ? (
              <span className="mt-2 block">
                <HoverRows rows={[['Never published (draft only)', formatNumber(entry.never_published_datasets)]]} />
              </span>
            ) : null}
          </>
        }
      />
      <FunnelRow
        label="Junk excluded"
        tone="text-danger-ink"
        value={formatNumber(entry.junk_datasets)}
        details={
          <>
            <span className="mb-1.5 block font-medium text-ink">Test, placeholder and empty uploads, hidden from the dataset list</span>
            {junk.length ? (
              <HoverRows rows={junk.map(([reason, n]) => [reason.replace(/_/g, ' ').replace(/:/g, ': '), formatNumber(n)])} />
            ) : (
              <span className="text-muted">None found in this archive.</span>
            )}
          </>
        }
      />
    </>
  );
}

/** Primary papers: one row, with the split by origin and papers per dataset on hover. */
function PrimaryPapersRow({ entry }: { entry: PaperMappingSourceSummary }) {
  const byAi = entry.papers_recovered_by_ai ?? 0;
  const imported = entry.papers_imported_review ?? 0;
  const byAdmin = entry.papers_added_by_admin ?? 0;
  const reviewed = byAi + imported + byAdmin;
  const buckets = entry.papers_per_dataset || [];
  const showOrigins = reviewed > 0 && typeof entry.papers_from_records === 'number';
  // Shown only when a review put a paper on the site (showOrigins), and then all four lines, zeros included.
  const originRows: Array<[React.ReactNode, React.ReactNode]> = [
    [`From ${entry.source}'s records`, formatNumber(entry.papers_from_records)],
    [IMPORTED_REVIEW, formatNumber(imported)],
    [ADDED_BY_ADMIN, formatNumber(byAdmin)],
    [AI_RECOVERED, formatNumber(byAi)],
  ];
  const details = (
    <>
      {showOrigins && (
        <>
          <span className="mb-1.5 block font-medium text-ink">Where the papers came from</span>
          <HoverRows rows={originRows} />
          <span className="mt-1.5 block text-muted">Each paper counted once; several datasets can share one. {ORIGIN_ORDER_HINT}</span>
        </>
      )}
      {buckets.length > 0 && (
        <>
          <span className={cx('mb-1.5 block font-medium text-ink', showOrigins && 'mt-3')}>Papers per mapped dataset</span>
          <HoverRows
            rows={buckets.map((b) => [
              b.papers === '3+' ? '3 or more papers' : plural(Number(b.papers), 'paper', 'papers'),
              `${plural(b.datasets, 'dataset', 'datasets')}${byAi > 0 && b.recovered_by_ai > 0 ? ` (${formatNumber(b.recovered_by_ai)} by AI)` : ''}`,
            ])}
          />
        </>
      )}
    </>
  );
  return (
    <FunnelRow
      label="Primary papers"
      value={formatNumber(entry.distinct_mapped_primary_papers)}
      details={showOrigins || buckets.length > 0 ? details : undefined}
      note={byAi > 0 ? <AiNote text={`${plural(byAi, 'paper', 'papers')} by AI`} title={`${AI_HELP}. Counted once each: several datasets can share one paper.`} /> : null}
    />
  );
}

function TableSkeletonRows({ rows, columns }: { rows: number; columns: number }) {
  return (
    <>
      {Array.from({ length: rows }, (_, r) => (
        <tr key={r}>
          {Array.from({ length: columns }, (_, c) => (
            <td key={c} className="px-4 py-3 align-top">
              <Skeleton className={`h-4 rounded ${c === 2 ? 'w-48' : 'w-12'}`} />
              {c === 2 ? <Skeleton className="mt-2 h-3 w-64 rounded" /> : null}
            </td>
          ))}
        </tr>
      ))}
    </>
  );
}

/**
 * Same shape as the filtered archive's card (title, funnel column with its
 * bar, papers-and-citations column), so switching archives doesn't collapse
 * the card to one line and grow it back when the summary lands.
 */
function SourceCardSkeleton({ source }: { source: string }) {
  const row = (key: number, wide = false) => (
    <React.Fragment key={key}>
      <Skeleton className={`h-4 rounded ${wide ? 'w-40' : 'w-28'}`} />
      <Skeleton className="h-4 w-14 justify-self-end rounded" />
    </React.Fragment>
  );
  return (
    <div className="rounded-md border border-line bg-surface p-4 shadow-card" aria-busy="true">
      <div className="text-[17px] font-bold text-ink">{source}</div>
      <div className="mt-3 grid gap-x-8 gap-y-2 text-sm md:grid-cols-[minmax(0,1fr)_minmax(0,1fr)]">
        <div className="grid grid-cols-2 gap-2">
          {row(0, true)}
          <Skeleton className="col-span-2 h-2 rounded-full" />
          {[1, 2, 3, 4].map((i) => row(i))}
          <Skeleton className="col-span-2 h-3 w-full rounded" />
        </div>
        <div className="grid grid-cols-2 content-start gap-2">
          {[5, 6, 7, 8, 9].map((i) => row(i))}
        </div>
      </div>
    </div>
  );
}

function ClassificationDistributionSkeleton() {
  return (
    <section className="mt-4 rounded-md border border-line bg-surface p-4 shadow-card" aria-busy="true">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="m-0 border-b-[3px] border-line-rule pb-2 text-[17px] font-bold text-ink">Classification Progress</h2>
        <Skeleton className="h-4 w-72 max-w-full rounded" />
      </div>
      <Skeleton className="mt-3 h-3 w-full rounded" />
      <h3 className="mt-5 text-[15.5px] font-bold text-ink">Outcome of attempted edges</h3>
      <Skeleton className="mt-2 h-6 w-full rounded" />
    </section>
  );
}

function MiniStat({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-[5px] border border-line-2 bg-surface p-3">
      <div className="text-[11px] font-bold uppercase tracking-[0.06em] text-muted">{label}</div>
      <div className="mt-2 text-sm font-bold text-ink">{value}</div>
    </div>
  );
}

function SortableHeader({
  label,
  active,
  order,
  onClick,
}: {
  label: string;
  active: boolean;
  order: 'asc' | 'desc';
  onClick: () => void;
}) {
  return (
    <th className="px-4 py-3 font-bold">
      <button type="button" onClick={onClick} className="inline-flex items-center gap-1 hover:text-ink">
        <span>{label}</span>
        <span className={`text-xs ${active ? 'text-ink' : 'text-muted'}`}>{active ? (order === 'asc' ? '▲' : '▼') : '⇅'}</span>
      </button>
    </th>
  );
}
