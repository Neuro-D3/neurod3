/**
 * Reviewer sign-in and the primary-paper review API.
 *
 * Sign-in is GitHub OAuth run by the API (api/auth.py). The API sends the
 * browser back here with `#auth_token=...` (or `#auth_error=...`) in the URL
 * fragment; `consumeAuthFragment` keeps the token and clears the fragment.
 * Every review call sends it as a bearer token. The API checks the GitHub
 * login against its allowlist on every request.
 */
import { API_BASE_URL } from './api';

const TOKEN_KEY = 'd3.reviewToken';

export interface AuthConfig {
  github: boolean;
  dev_login: boolean;
}

export interface AuthResult {
  token: string | null;
  error: string | null;
  /** GitHub login the API refused (auth_error=not_allowed). */
  login: string | null;
}

export class ReviewApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

/**
 * The token when the browser's storage refused it (blocked, or full): kept for
 * this page only, so a sign-in still works until the tab is closed or reloaded.
 */
let memoryToken: string | null = null;

export function getToken(): string | null {
  if (memoryToken) return memoryToken;
  try {
    return window.localStorage.getItem(TOKEN_KEY);
  } catch {
    return null;
  }
}

export function setToken(token: string | null) {
  memoryToken = null;
  try {
    if (token) window.localStorage.setItem(TOKEN_KEY, token);
    else window.localStorage.removeItem(TOKEN_KEY);
  } catch {
    memoryToken = token;
  }
}

/** Reads and clears `#auth_token` / `#auth_error` left by the API's sign-in redirect. */
export function consumeAuthFragment(): AuthResult {
  const empty = { token: null, error: null, login: null };
  if (typeof window === 'undefined' || !window.location.hash) return empty;
  const params = new URLSearchParams(window.location.hash.slice(1));
  const token = params.get('auth_token');
  const error = params.get('auth_error');
  if (!token && !error) return empty;
  window.history.replaceState(null, '', window.location.pathname + window.location.search);
  if (token) setToken(token);
  return { token, error, login: params.get('login') };
}

/** Where the "Sign in with GitHub" button sends the browser. */
export function githubSignInUrl(returnTo: string): string {
  return `${API_BASE_URL}/api/auth/github/login?return_to=${encodeURIComponent(returnTo)}`;
}

/** A call to the API as the signed-in reviewer. Throws ReviewApiError with the API's own message. */
export async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const token = getToken();
  const headers: Record<string, string> = { Accept: 'application/json' };
  if (init?.body) headers['Content-Type'] = 'application/json';
  if (token) headers.Authorization = `Bearer ${token}`;
  let response: Response;
  try {
    response = await fetch(`${API_BASE_URL}${path}`, { ...init, headers: { ...headers, ...(init?.headers || {}) } });
  } catch (error: any) {
    throw new ReviewApiError(0, `Network error: ${error?.message || error}`);
  }
  if (!response.ok) {
    let detail = response.statusText;
    try {
      const body = await response.json();
      if (body?.detail) detail = typeof body.detail === 'string' ? body.detail : JSON.stringify(body.detail);
    } catch {
      // not JSON
    }
    throw new ReviewApiError(response.status, detail);
  }
  return response.json();
}

export const fetchAuthConfig = () => request<AuthConfig>('/api/auth/config');
export const fetchMe = () => request<{ login: string; reviewer: boolean }>('/api/auth/me');
export const devLogin = () => request<{ auth_token: string; login: string }>('/api/auth/dev-login', { method: 'POST' });

/* ───────────────────────── Review data ───────────────────────── */

export type ReviewStatus =
  | 'proposed'
  | 'none_chosen'
  | 'no_candidates'
  | 'error'
  | 'unsure'
  | 'confirmed'
  | 'rejected';

export type ReviewCall = 'primary' | 'not_primary' | 'unsure';

export interface ReviewListItem {
  /** The archive (DANDI, OpenNeuro, ...). */
  source: string;
  dataset_id: string;
  dataset_title: string | null;
  status: ReviewStatus;
  choice_doi: string | null;
  choice_title: string | null;
  choice_year: number | null;
  choice_found_by: string[] | null;
  confirmed_doi: string | null;
  confirmed_title?: string | null;
  confidence: number | null;
  candidates: number;
  searched_at: string | null;
  reviewed_by: string | null;
  reviewed_at: string | null;
  /**
   * Set only when the list is filtered by a call: the latest paper with that
   * call, who made it and when, how many of the dataset's papers have it, and
   * how many of those have been removed from the dataset page.
   */
  called_doi?: string | null;
  called_title?: string | null;
  called_by?: string | null;
  called_at?: string | null;
  called_papers?: number | null;
  called_removed?: number | null;
}

export interface ReviewList {
  tables_missing: boolean;
  counts: Partial<Record<ReviewStatus, number>>;
  /** Datasets with at least one paper called primary / not_primary / unsure. */
  call_counts?: Partial<Record<ReviewCall, number>>;
  /** Reviews per archive, over every status. */
  archive_counts?: Record<string, number>;
  total: number;
  items: ReviewListItem[];
}

export interface ReviewCandidate {
  id: number;
  doi: string;
  title: string | null;
  authors: string[] | null;
  year: number | null;
  venue: string | null;
  work_type: string | null;
  abstract: string | null;
  found_by: string[];
  evidence: Record<string, any>;
  llm_verdict: 'primary' | 'related' | 'unrelated' | null;
  llm_note: string | null;
  is_llm_choice: boolean;
  review_call: ReviewCall | null;
  reviewed_by: string | null;
  reviewed_at: string | null;
  review_note: string | null;
  /** When the daily apply run took this paper off the site (its call was no longer primary). */
  removed_at?: string | null;
}

export interface ReviewDetail {
  source: string;
  dataset_id: string;
  dataset: {
    title?: string | null;
    url?: string | null;
    description?: string | null;
    authors?: string[] | null;
    created_at?: string | null;
    dataset_status?: string | null;
  };
  review: {
    status: ReviewStatus;
    choice_doi: string | null;
    confidence: number | null;
    reasoning: string | null;
    model: string | null;
    memory: Record<string, any> | null;
    warnings: string[] | null;
    error: string | null;
    searched_at: string | null;
    reviewed_by: string | null;
    reviewed_at: string | null;
    review_note: string | null;
    applied_at?: string | null;
  };
  candidates: ReviewCandidate[];
}

const base = '/api/reviews/primary-papers';
const one = (source: string, id: string) => `${base}/${encodeURIComponent(source)}/${encodeURIComponent(id)}`;

export function fetchReviews(params: {
  source?: string;
  statuses?: ReviewStatus[];
  /** Only datasets with a paper that has this call. */
  call?: ReviewCall | null;
  search?: string;
  sort?: 'status' | 'confidence' | 'reviewed' | 'dataset';
  limit?: number;
  offset?: number;
}): Promise<ReviewList> {
  const q = new URLSearchParams();
  q.set('source', params.source || 'DANDI');
  if (params.statuses?.length) q.set('status', params.statuses.join(','));
  if (params.call) q.set('call', params.call);
  if (params.search?.trim()) q.set('search', params.search.trim());
  if (params.sort && params.sort !== 'status') q.set('sort', params.sort);
  if (params.limit) q.set('limit', String(params.limit));
  if (params.offset) q.set('offset', String(params.offset));
  return request<ReviewList>(`${base}?${q.toString()}`);
}

export const fetchReview = (source: string, id: string) => request<ReviewDetail>(one(source, id));

export const setReviewCall = (source: string, id: string, doi: string, call: ReviewCall | null, note?: string) =>
  request<ReviewDetail>(`${one(source, id)}/calls`, { method: 'POST', body: JSON.stringify({ doi, call, note }) });

export const addReviewPaper = (source: string, id: string, doi: string, note?: string) =>
  request<ReviewDetail>(`${one(source, id)}/candidates`, { method: 'POST', body: JSON.stringify({ doi, note }) });

export const markNoPrimaryPaper = (source: string, id: string, note?: string) =>
  request<ReviewDetail>(`${one(source, id)}/no-primary-paper`, { method: 'POST', body: JSON.stringify({ note }) });
