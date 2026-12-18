/**
 * Where a dataset's primary paper came from. Four origins, the same four the
 * Paper Mapping card counts (api/main.py, _primary_paper_origin):
 *
 *   records          the archive's own records (the pipeline)
 *   ai_search        our weekly AI search found it and a reviewer confirmed it
 *   imported_review  confirmed in find_reuse's review, imported from its file
 *   added_by_admin   a reviewer put it there; our search did not find it
 *
 * Only `ai_search` is called AI-found. `doi_source` (the archive's paper map)
 * says a paper came through a review, not how it was found: a DOI a reviewer
 * typed in and every paper from find_reuse's file carry a review source too.
 * How it was found is `found_by`, which the API sends in `review_confirmation`
 * with who confirmed the paper and when.
 */
import { isImportedReviewer } from './reviewers';

export interface ReviewConfirmation {
  /** The candidate's call now: null once cleared. Absent from an older API. */
  review_call?: string | null;
  reviewed_by?: string | null;
  reviewed_at?: string | null;
  found_by?: string[] | null;
}

export type PaperOrigin = 'records' | 'ai_search' | 'imported_review' | 'added_by_admin';

/**
 * The order in which the Paper Mapping card counts a dataset or paper that has
 * several origins: the first that applies (api/main.py, ORIGIN_*). A paper
 * with several versions takes its origin the same way.
 */
export const ORIGIN_ORDER: PaperOrigin[] = ['records', 'imported_review', 'added_by_admin', 'ai_search'];

export interface PaperProvenance {
  origin: PaperOrigin;
  /** Found by our AI search and confirmed by admin (origin ai_search). */
  aiFound: boolean;
  /** The chip beside the paper; null for the archive's own records. */
  chip: string | null;
  /** One sentence for a tooltip. */
  text: string;
}

/** found_by values our weekly search writes (api/main.py, AI_SEARCH_LINKAGES). */
const AI_SEARCH_LINKAGES = new Set(['names_dataset_id', 'author_title_search', 'llm_memory']);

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
};

export const ORIGIN_CHIP: Record<Exclude<PaperOrigin, 'records'>, string> = {
  ai_search: 'AI-found',
  imported_review: 'Imported review',
  added_by_admin: 'Added by admin',
};

/** A paper that is still mapped but no longer called primary: the next apply run takes it off. */
const LEAVING = 'No longer called primary: it comes off this page at the next daily update';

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
  // The API sends the candidate's call; undefined means it did not say.
  const call = conf?.review_call;
  if (src === 'find_reuse_review') {
    // The file confirms the paper until a reviewer here says otherwise; clearing a call changes nothing.
    const overruled = call === 'not_primary' || call === 'unsure';
    // A reviewer here called it primary again: the file's confirmation stays, and theirs is added.
    const who = !overruled && conf?.reviewed_by && !isImportedReviewer(conf.reviewed_by) ? conf.reviewed_by : null;
    const when = who ? day(conf?.reviewed_at) : null;
    const again = who ? `; confirmed again by ${who}${when ? ` on ${when}` : ''}` : '';
    return {
      origin: 'imported_review',
      aiFound: false,
      chip: ORIGIN_CHIP.imported_review,
      text: `Confirmed by bendichter in find_reuse's review and imported from it${overruled ? `. ${LEAVING}` : again}`,
    };
  }
  if (src === 'primary_paper_review') {
    const foundBy = conf?.found_by || [];
    const when = day(conf?.reviewed_at);
    const on = when ? ` on ${when}` : '';
    const how = foundBy.map((f) => LINKAGE_TEXT[f]).filter(Boolean);
    const leaving = call !== undefined && call !== 'primary';
    if (foundBy.some((f) => AI_SEARCH_LINKAGES.has(f))) {
      const found = `Found by our AI search${how.length ? ` (${how.join(', ')})` : ''}`;
      return {
        origin: 'ai_search',
        aiFound: true,
        chip: ORIGIN_CHIP.ai_search,
        text: leaving ? `${found}. ${LEAVING}` : `${found}, confirmed by ${conf?.reviewed_by || 'admin'}${on}`,
      };
    }
    // Nothing shows our search found it: a DOI a reviewer typed in, a paper
    // known only from find_reuse's review, or a paper with no candidate row.
    const who = conf?.reviewed_by || null;
    const typedIn = foundBy.includes('reviewer_added');
    const notFound = 'our AI search did not find it';
    const said = typedIn
      ? `Added by hand by ${who || 'admin'}${on}; ${notFound}`
      : `Confirmed by ${who || 'admin'}${on} in the primary paper review; ${notFound}`;
    return {
      origin: 'added_by_admin',
      aiFound: false,
      chip: who ? `${ORIGIN_CHIP.added_by_admin} · ${who}` : ORIGIN_CHIP.added_by_admin,
      text: leaving ? `${typedIn ? 'Added by hand' : 'Confirmed in the primary paper review'}; ${notFound}. ${LEAVING}` : said,
    };
  }
  return { origin: 'records', aiFound: false, chip: null, text: PIPELINE_TEXT[src] || "From the archive's own records" };
}

/**
 * The note under a dataset's papers: what each origin tag on its primary
 * papers means. Null when every primary paper is from the archive's records.
 */
export function provenanceNote(papers: PaperProvenance[]): string | null {
  const has = (origin: PaperOrigin) => papers.some((p) => p.origin === origin);
  const parts: string[] = [];
  if (has('ai_search')) parts.push('AI-found: found by our AI search and confirmed by admin.');
  if (has('imported_review')) parts.push("Imported review: confirmed in find_reuse's review, with no AI claim.");
  if (has('added_by_admin')) parts.push('Added by admin: added or confirmed by a reviewer; our AI search did not find it.');
  if (!parts.length) return null;
  const lead = has('records')
    ? "Untagged primary papers come from the archive's records."
    : "No primary paper was found for this dataset in the archive's records.";
  return [lead, ...parts, 'Hover a tag for who and when.'].join(' ');
}
