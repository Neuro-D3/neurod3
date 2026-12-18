/**
 * API service for fetching neuroscience datasets from the backend.
 */

import type { ReviewConfirmation } from '../utils/paperProvenance';

function inferApiBaseUrl(): string {
  // Preferred: explicit env var (CI / custom deployments)
  const envUrl = process.env.REACT_APP_API_URL;
  if (envUrl && envUrl.trim()) return envUrl.replace(/\/+$/, '');

  // PR preview default: derive `/pr-<N>/api` from current pathname.
  // Example: `/pr-45/app/` -> `/pr-45/api`
  if (typeof window !== 'undefined') {
    const m = window.location.pathname.match(/^(\/pr-\d+)(?=\/)/);
    if (m?.[1]) return `${m[1]}/api`;
  }

  // Local dev fallback (direct API port)
  return 'http://localhost:8000';
}

export const API_BASE_URL = inferApiBaseUrl();

/** The archives in the order every page lists them: filters, count tiles, intros and the footer. */
export const ARCHIVE_SOURCES = ['DANDI', 'OpenNeuro', 'CRCNS', 'SPARC'] as const;

export interface Dataset {
  source: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';
  id: string;
  title: string;
  modality: string | null;
  tags?: string | null;
  papers: number | null;
  paper_dois?: string[] | null;
  paper_titles?: string[] | null;
  /** Distinct citing papers the LLM classified as reusing this dataset's data (REUSE). */
  reuse_count?: number | null;
  url: string;
  description?: string;
  authors?: string[] | null;
  num_subjects?: number | null;
  created_at?: string;
  /** "year" when only the publication year is known (CRCNS): show the year alone. */
  created_at_precision?: string | null;
  updated_at?: string;
}

export interface DatasetsResponse {
  datasets: Dataset[];
  count: number;
}

export interface DatasetStats {
  total: number;
  by_source: Record<string, number>;
  by_modality: Record<string, number>;
}

export interface ApiHealthResponse {
  status: string;
  database: string;
}

/**
 * Where an archive's ingested datasets stand (dataset_status column, written by
 * the ingestion and paper-mapping DAGs). All null until the DAGs have run on a
 * schema that has the column.
 *   ingested_total      every row ingestion wrote
 *   junk_datasets       test / placeholder / empty uploads (dataset_status = 'excluded')
 *   ingested_datasets   ingested_total - junk_datasets: the count the site shows
 *   no_paper_datasets   mapping ran, the archive's metadata named no paper
 *   pending_datasets    not mapped yet
 *   never_published_datasets  DANDI only: draft-only dandisets that are not junk
 */
export interface DatasetFunnel {
  ingested_total: number | null;
  junk_datasets: number | null;
  ingested_datasets: number | null;
  no_paper_datasets: number | null;
  pending_datasets: number | null;
  never_published_datasets?: number | null;
  junk_reasons?: Record<string, number> | null;
}

export interface PaperMappingSourceSummary extends DatasetFunnel {
  source: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';
  datasets_with_mapped_papers: number;
  distinct_mapped_primary_papers: number;
  /**
   * Mapped datasets and distinct papers split by origin: the archive's records,
   * find_reuse's imported review, added by admin, or found by our AI search
   * and confirmed. One with several origins counts once, in that order.
   */
  datasets_from_records?: number | null;
  datasets_imported_review?: number | null;
  datasets_added_by_admin?: number | null;
  datasets_recovered_by_ai?: number | null;
  papers_from_records?: number | null;
  papers_imported_review?: number | null;
  papers_added_by_admin?: number | null;
  papers_recovered_by_ai?: number | null;
  /** Mapped datasets by how many primary papers they have ("1", "2", "3+"). */
  papers_per_dataset?: Array<{ papers: string; datasets: number; recovered_by_ai: number }>;
  /** Where the AI search stands for the archive's no-paper datasets; null without the review table. */
  ai_review?: { waiting: number; searched_no_paper: number; confirmed_not_mapped: number; not_searched: number } | null;
  citation_edges: number;
  citations_with_contexts: number;
  classified_edges: number;
}

export interface PaperMappingSummary {
  summary: DatasetFunnel & {
    datasets_with_mapped_papers: number;
    distinct_mapped_primary_papers: number;
    citation_edges: number;
    citations_with_contexts: number;
    citation_context_count: number;
    classified_edges: number;
    placeholder_classification_edges: number;
  };
  by_source: PaperMappingSourceSummary[];
  by_classification: Record<string, number>;
}

export interface PaperMappingDatasetRow {
  source: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';
  dataset_id: string;
  dataset_title: string | null;
  dataset_description?: string | null;
  modality?: string | null;
  papers_count?: number | null;
  created_at?: string | null;
  updated_at?: string | null;
  url?: string | null;
  mapped_papers_count: number;
  citation_edges_count: number;
  citations_with_contexts_count: number;
  contexts_extracted_count: number;
  latest_primary_publication_date?: string | null;
  latest_citing_publication_date?: string | null;
  classified_edges_count: number;
  placeholder_classification_edges_count: number;
}

export interface PaperMappingDatasetsResponse {
  datasets: PaperMappingDatasetRow[];
  count: number;
}

export interface PaperMappingPrimaryPaper {
  paper_doi: string;
  doi_source?: string | null;
  relation_type?: string | null;
  /** How a paper that came through a review was found, who confirmed it and when (primary_paper_candidates). */
  review_confirmation?: ReviewConfirmation | null;
  resolved_at?: string | null;
  run_id?: string | null;
  paper_title?: string | null;
  authors?: string[] | null;
  openalex_id?: string | null;
  publication_date?: string | null;
  publication_year?: number | null;
  citing_papers_count: number;
  citations_with_contexts_count: number;
  classified_edges_count: number;
  placeholder_classification_edges_count: number;
}

/** One verified quote from the classifier; match_type 'not_found' means it was not in the paper. */
export interface EvidenceQuote {
  quote: string;
  match_type?: string;
  verbatim?: boolean;
  chars?: number;
  offset?: number;
}

/**
 * Whole-paper reuse classification of one (citing paper, dataset) pair, as
 * written by the paper_reuse_classification DAG. classification is
 * REUSE | MENTION | NEITHER (citing mode) or PRIMARY | REUSE | NEITHER (direct
 * mode); the reuse_* / modality / lab / archive fields are set only for REUSE.
 */
export interface ClassificationFields {
  /** classification, else the row status (placeholder, error, no_full_text), else 'unclassified'. */
  classification_status?: string | null;
  classification?: string | null;
  /** 1–10 (the retired excerpt classifier used 1–3). */
  confidence?: number | null;
  status?: string | null;
  reasoning?: string | null;
  classification_model?: string | null;
  classified_at?: string | null;
  mode?: 'citing' | 'direct' | string | null;
  prompt_version?: number | null;
  reuse_type?: string | null;
  reuse_type_other?: string | null;
  reused_modalities?: string[] | null;
  reused_dandi_hosted?: boolean | null;
  same_lab?: boolean | null;
  same_lab_confidence?: number | null;
  source_archive?: string | null;
  evidence_quotes?: EvidenceQuote[] | null;
  hallucinated_quote_count?: number | null;
  error_kind?: string | null;
  /** Whether the citing paper's body was retrieved: full_text | metadata_only | unavailable. */
  citing_text_status?: string | null;
}

export interface PaperMappingCitation extends ClassificationFields {
  source?: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';
  dataset_id?: string;
  primary_paper_doi: string;
  primary_paper_title?: string | null;
  citing_paper_doi: string;
  citing_paper_title?: string | null;
  citing_authors?: string[] | null;
  citing_publication_date?: string | null;
  citing_publication_date_from_papers?: string | null;
  citing_publication_year?: number | null;
  citation_source?: string | null;
  matched_primary_paper_doi?: string | null;
  matched_primary_openalex_id?: string | null;
  citation_contexts?: Array<{ context?: string; method?: string; [key: string]: any }> | null;
  contexts_extracted_at?: string | null;
}

export interface PaperMappingDatasetDetail {
  dataset: PaperMappingDatasetRow;
  primary_papers: PaperMappingPrimaryPaper[];
  citations: PaperMappingCitation[];
  /** The primary-paper review's status, when the weekly search has looked at this dataset. */
  review_status?: string | null;
}

export interface PaperMappingCitationsResponse {
  citations: PaperMappingCitation[];
  count: number;
}

/** One version of a paper that exists under several DOIs (a preprint and its published version, eLife versions). */
export interface WorkVersion {
  doi: string;
  is_preprint: boolean;
  publication_date?: string | null;
}

export interface DatasetDetailPaper {
  /** The work this paper belongs to (normalized title); its versions share it. */
  work_key?: string | null;
  is_preprint?: boolean;
  /** The DOI the work is shown as: the published version. */
  work_doi?: string;
  /** Every version when there are several, oldest first; empty otherwise. */
  work_versions?: WorkVersion[];
  paper_doi: string;
  doi_source?: string | null;
  relation_type?: string | null;
  /** How a paper that came through a review was found, who confirmed it and when (primary_paper_candidates). */
  review_confirmation?: ReviewConfirmation | null;
  paper_title?: string | null;
  authors?: string[] | null;
  openalex_id?: string | null;
  journal?: string | null;
  senior_author_country?: string | null;
  publication_date?: string | null;
  publication_year?: number | null;
  /** Citing DOIs of this DOI. */
  citing_papers_count: number;
  /** Works citing any version of this paper, each once; what the page shows. */
  citing_works_count?: number;
}

/**
 * A tool or specification paper (MNE-BIDS, EEG-BIDS, ...) the dataset's
 * metadata cites. Kept apart from primary papers: not counted anywhere else.
 */
export interface DatasetToolPaper {
  paper_doi: string;
  /** The tool or standard's name, e.g. "MNE-BIDS". */
  tool_label?: string | null;
  paper_title?: string | null;
  authors?: string[] | null;
  publication_year?: number | null;
  /** Papers citing this tool paper for this dataset. */
  citing_papers_count: number;
}

export interface DatasetDetailCitation extends ClassificationFields {
  primary_paper_doi: string;
  primary_paper_title?: string | null;
  citing_paper_doi: string;
  citing_work_key?: string | null;
  citing_is_preprint?: boolean;
  citing_work_doi?: string;
  citing_work_versions?: WorkVersion[];
  citing_paper_title?: string | null;
  citing_authors?: string[] | null;
  citing_journal?: string | null;
  citing_senior_author_country?: string | null;
  citing_publication_date?: string | null;
  citing_publication_year?: number | null;
}

export interface DatasetContributor {
  name: string;
  roles: string[];
}

/** A citing paper that reused the dataset, as the metrics endpoint counts it. */
export interface ReusePaperMetric {
  doi: string;
  title?: string | null;
  first_author?: string | null;
  author_count: number;
  /** The shown (published) version's date. */
  publication_date?: string | null;
  /** The earliest version's date: what the metrics count by. */
  first_date?: string | null;
  /** Every version when the paper has several (e.g. a preprint), oldest first. */
  versions?: WorkVersion[];
  /** Same lab when the classifier said so or an author matches the dataset's or its papers' authors. */
  same_lab: boolean;
  same_lab_basis: Array<'classifier' | 'author_ids' | 'author_names'>;
}

export interface DatasetMetricsYear {
  year: number;
  reuse: number;
  mentions: number;
}

export interface DatasetMetricsCoverage {
  citing_papers: number;
  classified: number;
  no_full_text: number;
  pending: number;
}

export interface TrackedDatasetMetrics {
  source: string;
  dataset_id: string;
  tracked: true;
  published?: string | null;
  /** "year" when only the publication year is known (CRCNS). */
  published_precision?: string | null;
  reuse_count: number;
  independent_reuse_count: number;
  same_lab_reuse_count: number;
  mention_count: number;
  last_reuse: ReusePaperMetric | null;
  per_year: DatasetMetricsYear[];
  undated: { reuse: number; mentions: number };
  coverage: DatasetMetricsCoverage;
  reuse_papers: ReusePaperMetric[];
}

/** GET /api/datasets/{source}/{id}/metrics; archives without paper mapping answer tracked: false. */
export type DatasetMetrics = TrackedDatasetMetrics | { source: string; dataset_id: string; tracked: false };

export interface DatasetDetailResponse {
  dataset: {
    source: string;
    dataset_id: string;
    title: string;
    description?: string | null;
    full_description?: string | null;
    authors?: string[] | null;
    contributors?: DatasetContributor[] | null;
    license?: string | null;
    num_subjects?: number | null;
    modality?: string | null;
    papers?: number | null;
    url?: string | null;
    created_at?: string | null;
    /** "year" when only the publication year is known (CRCNS): show the year alone. */
    created_at_precision?: string | null;
    updated_at?: string | null;
    /** "excluded" marks junk (test / placeholder / empty upload); the reason says why. */
    dataset_status?: string | null;
    dataset_status_reason?: string | null;
  };
  primary_papers: DatasetDetailPaper[];
  citations: DatasetDetailCitation[];
  /** Absent from APIs older than the tool-papers split. */
  tool_papers?: DatasetToolPaper[];
}

/**
 * Fetch datasets from the backend API with optional filters.
 */
export async function fetchDatasets(params?: {
  source?: string;
  modalities?: string[];
  search?: string;
  sort_by?: 'published' | 'papers' | 'reuse' | 'title' | 'id' | 'source' | 'modality';
  sort_order?: 'asc' | 'desc';
  limit?: number;
  offset?: number;
}): Promise<DatasetsResponse> {
  try {
    const queryParams = new URLSearchParams();

    if (params?.source) {
      queryParams.append('source', params.source);
    }
    if (params?.modalities?.length) {
      queryParams.append('modality', params.modalities.join(','));
    }
    if (params?.search) {
      queryParams.append('search', params.search);
    }
    if (params?.sort_by) {
      queryParams.append('sort_by', params.sort_by);
    }
    if (params?.sort_order) {
      queryParams.append('sort_order', params.sort_order);
    }
    if (typeof params?.limit === 'number') {
      queryParams.append('limit', String(params.limit));
    }
    if (typeof params?.offset === 'number') {
      queryParams.append('offset', String(params.offset));
    }

    const url = `${API_BASE_URL}/api/datasets${queryParams.toString() ? `?${queryParams.toString()}` : ''}`;

    const response = await fetch(url);

    if (!response.ok) {
      throw new Error(`Failed to fetch datasets: ${response.statusText}`);
    }

    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while fetching datasets: ${error?.message || error}`);
  }
}

/**
 * Fetch dataset statistics from the backend API.
 */
export async function fetchDatasetStats(params?: { source?: string; modalities?: string[]; search?: string }): Promise<DatasetStats> {
  try {
    const queryParams = new URLSearchParams();
    if (params?.source) queryParams.append('source', params.source);
    if (params?.modalities?.length) queryParams.append('modality', params.modalities.join(','));
    if (params?.search) queryParams.append('search', params.search);

    const url = `${API_BASE_URL}/api/datasets/stats${queryParams.toString() ? `?${queryParams.toString()}` : ''}`;

    const response = await fetch(url);

    if (!response.ok) {
      throw new Error(`Failed to fetch dataset stats: ${response.statusText}`);
    }

    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while fetching dataset stats: ${error?.message || error}`);
  }
}

/**
 * Check API health and database connectivity.
 */
export async function checkApiHealth(): Promise<ApiHealthResponse> {
  try {
    const url = `${API_BASE_URL}/api/health`;

    const response = await fetch(url);

    if (!response.ok) {
      throw new Error(`API health check failed: ${response.statusText}`);
    }

    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while checking API health: ${error?.message || error}`);
  }
}

export async function fetchPaperMappingSummary(params?: {
  source?: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';
}): Promise<PaperMappingSummary> {
  try {
    const queryParams = new URLSearchParams();
    if (params?.source) queryParams.append('source', params.source);
    const url = `${API_BASE_URL}/api/paper-mapping/summary${queryParams.toString() ? `?${queryParams.toString()}` : ''}`;
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`Failed to fetch paper mapping summary: ${response.statusText}`);
    }
    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while fetching paper mapping summary: ${error?.message || error}`);
  }
}

export async function fetchPaperMappingDatasets(params?: {
  source?: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';
  search?: string;
  /** Same bucket labels as summary by_classification (e.g. REUSE, MENTION, NEITHER, placeholder). */
  classification_bucket?: string;
  sort_by?:
    | 'mapped_papers'
    | 'citation_edges'
    | 'contexts_extracted'
    | 'latest_primary_publication_date'
    | 'latest_citing_publication_date'
    | 'title'
    | 'id'
    | 'source';
  sort_order?: 'asc' | 'desc';
  limit?: number;
  offset?: number;
}): Promise<PaperMappingDatasetsResponse> {
  try {
    const queryParams = new URLSearchParams();
    if (params?.source) queryParams.append('source', params.source);
    if (params?.search) queryParams.append('search', params.search);
    if (params?.classification_bucket) {
      queryParams.append('classification_bucket', params.classification_bucket);
    }
    if (params?.sort_by) queryParams.append('sort_by', params.sort_by);
    if (params?.sort_order) queryParams.append('sort_order', params.sort_order);
    if (typeof params?.limit === 'number') queryParams.append('limit', String(params.limit));
    if (typeof params?.offset === 'number') queryParams.append('offset', String(params.offset));
    const url = `${API_BASE_URL}/api/paper-mapping/datasets${queryParams.toString() ? `?${queryParams.toString()}` : ''}`;
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`Failed to fetch paper mapping datasets: ${response.statusText}`);
    }
    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while fetching paper mapping datasets: ${error?.message || error}`);
  }
}

export async function fetchPaperMappingDatasetDetail(
  source: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC',
  datasetId: string
): Promise<PaperMappingDatasetDetail> {
  try {
    const url = `${API_BASE_URL}/api/paper-mapping/datasets/${encodeURIComponent(source)}/${encodeURIComponent(datasetId)}`;
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`Failed to fetch paper mapping dataset detail: ${response.statusText}`);
    }
    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while fetching paper mapping dataset detail: ${error?.message || error}`);
  }
}

/** Build the in-app route to a dataset detail page (source is lowercased for clean URLs). */
export const datasetDetailPath = (source: string, id: string) =>
  `/datasets/${encodeURIComponent(source.toLowerCase())}/${encodeURIComponent(id)}`;

export async function fetchDatasetDetail(source: string, datasetId: string): Promise<DatasetDetailResponse> {
  try {
    const url = `${API_BASE_URL}/api/datasets/${encodeURIComponent(source.toLowerCase())}/${encodeURIComponent(datasetId)}`;
    const response = await fetch(url);
    if (!response.ok) {
      if (response.status === 404) throw new Error('Dataset not found');
      throw new Error(`Failed to fetch dataset detail: ${response.statusText}`);
    }
    return response.json();
  } catch (error: any) {
    throw new Error(error?.message || 'Network error while fetching dataset detail');
  }
}

export async function fetchDatasetMetrics(source: string, datasetId: string): Promise<DatasetMetrics> {
  try {
    const url = `${API_BASE_URL}/api/datasets/${encodeURIComponent(source.toLowerCase())}/${encodeURIComponent(datasetId)}/metrics`;
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`Failed to fetch dataset metrics: ${response.statusText}`);
    }
    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while fetching dataset metrics: ${error?.message || error}`);
  }
}

export async function fetchPaperMappingCitations(params?: {
  source?: 'CRCNS' | 'DANDI' | 'OpenNeuro' | 'SPARC';
  dataset_id?: string;
  limit?: number;
  offset?: number;
}): Promise<PaperMappingCitationsResponse> {
  try {
    const queryParams = new URLSearchParams();
    if (params?.source) queryParams.append('source', params.source);
    if (params?.dataset_id) queryParams.append('dataset_id', params.dataset_id);
    if (typeof params?.limit === 'number') queryParams.append('limit', String(params.limit));
    if (typeof params?.offset === 'number') queryParams.append('offset', String(params.offset));
    const url = `${API_BASE_URL}/api/paper-mapping/citations${queryParams.toString() ? `?${queryParams.toString()}` : ''}`;
    const response = await fetch(url);
    if (!response.ok) {
      throw new Error(`Failed to fetch paper mapping citations: ${response.statusText}`);
    }
    return response.json();
  } catch (error: any) {
    throw new Error(`Network error while fetching paper mapping citations: ${error?.message || error}`);
  }
}
