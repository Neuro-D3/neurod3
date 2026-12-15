/**
 * Where a dataset's primary paper came from: the archive's own records (the
 * pipeline), or an AI proposal that a person confirmed.
 *
 * `doi_source` comes from the archive's paper map. Two sources are AI-found
 * and person-confirmed: find_reuse's review (its model proposed, its reviewers
 * confirmed) and our review tab (our weekly AI search proposed, a reviewer
 * confirmed). The API adds `review_confirmation` (who and when) for those.
 */

export interface ReviewConfirmation {
  reviewed_by?: string | null;
  reviewed_at?: string | null;
  found_by?: string[] | null;
}

export interface PaperProvenance {
  /** Proposed by an AI and confirmed by admin. */
  aiFound: boolean;
  /** One sentence for a tooltip. */
  text: string;
}

export const AI_SOURCES = new Set(['primary_paper_review', 'find_reuse_review']);

const PIPELINE_TEXT: Record<string, string> = {
  relatedResource: "Linked in the archive's record of the dataset",
  description: "DOI written in the dataset's description",
  openneuro_metadata: "Listed in the dataset's OpenNeuro metadata",
  title_search: 'Found by a search for the dataset title',
  crcns_about_page: "Listed on the dataset's CRCNS page",
  sparc_external_publications: "Listed in the dataset's SPARC publications",
};

const LINKAGE_TEXT: Record<string, string> = {
  names_dataset_id: 'a paper naming the dataset ID',
  author_title_search: 'an author and title search',
  llm_memory: "the model's memory",
  reviewer_added: 'added by hand',
};

function day(value?: string | null): string | null {
  if (!value) return null;
  const d = new Date(value);
  return Number.isNaN(d.getTime()) ? null : d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric' });
}

export function paperProvenance(
  doiSource?: string | null,
  conf?: ReviewConfirmation | null,
): PaperProvenance {
  const src = doiSource || '';
  if (src === 'primary_paper_review') {
    const how = (conf?.found_by || []).map((f) => LINKAGE_TEXT[f]).filter(Boolean);
    const reviewer = conf?.reviewed_by ? `by ${conf.reviewed_by}` : 'by admin';
    const when = day(conf?.reviewed_at);
    if (conf?.found_by?.length === 1 && conf.found_by[0] === 'reviewer_added') {
      return { aiFound: false, text: `Added by hand ${reviewer}${when ? ` on ${when}` : ''}` };
    }
    return {
      aiFound: true,
      text: `Found by our AI search${how.length ? ` (${how.join(', ')})` : ''}, confirmed ${reviewer}${when ? ` on ${when}` : ''}`,
    };
  }
  if (src === 'find_reuse_review') {
    return { aiFound: true, text: "Proposed by find_reuse's AI, confirmed by bendichter in find_reuse's review" };
  }
  return { aiFound: false, text: PIPELINE_TEXT[src] || "From the archive's own records" };
}
