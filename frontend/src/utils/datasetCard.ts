import type { DatasetDetailResponse, TrackedDatasetMetrics } from '../services/api';
import { reuseTypeLabel } from './classification';
import { PAPER_LABELS } from './datasetPapers';
import type { DatasetPaperItem, PaperLabel } from './datasetPapers';
import { plural } from './reuseMetrics';

type DatasetRecord = DatasetDetailResponse['dataset'];

/** Citation rows the dataset detail endpoint returns at most (its LIMIT in api/main.py). */
export const CITATION_LINKS_LOADED = 250;

/** "DANDI:000070", "OpenNeuro:ds000001": the archive-qualified identifier. */
export function qualifiedId(source: string, datasetId: string): string {
  return `${source}:${datasetId}`;
}

/** Year of an ISO-ish date, or null. */
export function yearOf(date: string | null | undefined): number | null {
  const m = /^(\d{4})/.exec(date ?? '');
  return m ? Number(m[1]) : null;
}

/**
 * The command that fetches the dataset, for archives with a command-line
 * client; otherwise null and the page shows the archive link instead.
 */
export function downloadCommand(source: string, datasetId: string): string | null {
  // The command is meant to be pasted into a shell, so it is only built for an id
  // in the archive's own format; anything else falls back to the dataset link.
  switch (source) {
    case 'DANDI':
      return /^\d{6}$/.test(datasetId) ? `dandi download DANDI:${datasetId}` : null;
    case 'OpenNeuro':
      return /^ds\d{6}$/.test(datasetId) ? `openneuro-py download --dataset ${datasetId}` : null;
    default:
      return null;
  }
}

/** The libraries that read the archive's files; shown as chips. */
export function archiveLibraries(source: string): string[] {
  switch (source) {
    case 'DANDI':
      return ['dandi', 'pynwb'];
    case 'OpenNeuro':
      return ['openneuro-py', 'pybids'];
    case 'SPARC':
      return ['sparc-me'];
    default:
      return [];
  }
}

/** "Churchland, Mark; Cunningham, John P.; …" from the authors list, at most `max` names. */
function citationAuthors(authors: string[], max = 8): string {
  if (!authors.length) return '';
  const names = authors.slice(0, max).join('; ');
  return authors.length > max ? `${names}; et al.` : names;
}

/**
 * A plain-text data citation in the DataCite style:
 * Authors (Year) Title [Data set]. Archive. URL
 */
export function citationText(ds: DatasetRecord): string {
  const authors = citationAuthors(ds.authors ?? []);
  const year = yearOf(ds.created_at);
  const parts = [
    authors ? `${authors}${year ? ` (${year})` : ''}` : year ? `(${year})` : '',
    `${ds.title} [Data set]`,
    `${ds.source} Archive`,
    ds.url ?? '',
  ].filter(Boolean);
  return parts.join('. ').replace(/\.\./g, '.');
}

/** "dcite:ContactPerson" -> "Contact Person". */
export function roleLabel(raw: string): string {
  return raw.replace(/^dcite:/, '').replace(/([a-z])([A-Z])/g, '$1 $2');
}

/**
 * Contributors with a role other than author, grouped by role in the order
 * the roles first appear, each name once per role (archives repeat roles,
 * e.g. "Funder, Sponsor, Funder").
 */
export function contributorRoles(
  contributors: DatasetRecord['contributors'],
): Array<{ role: string; names: string[] }> {
  const byRole = new Map<string, string[]>();
  (contributors ?? []).forEach((c) => {
    (c.roles ?? []).forEach((raw) => {
      const role = roleLabel(raw);
      if (/^author$/i.test(role)) return;
      const names = byRole.get(role) ?? [];
      if (!names.includes(c.name)) byRole.set(role, [...names, c.name]);
    });
  });
  return Array.from(byRole.entries()).map(([role, names]) => ({ role, names }));
}

/** How much of the people list the masthead shows before "Show all people". */
export const PEOPLE_LIMITS = { authors: 12, namesPerRole: 3, roles: 6 } as const;

export interface PeopleView {
  authors: string[];
  /** Authors past the limit, for "and N others". */
  hiddenAuthors: number;
  /** Each shown role with its shown names and how many more it has. */
  roles: Array<{ role: string; names: string[]; more: number }>;
  /** Roles past the limit. */
  hiddenRoles: number;
  /** Anything hidden at all, so the page knows to offer "Show all". */
  truncated: boolean;
  /** Distinct people across authors and contributors. */
  people: number;
}

/**
 * The masthead's people, cut to PEOPLE_LIMITS unless `all`: the first 12
 * authors, and the first 3 names of each of the first 6 roles. Archives can
 * list hundreds of contributors (DANDI:000026 has 183 role names), which
 * otherwise push the dataset id several screens down on a phone.
 */
export function peopleView(
  authors: string[],
  roles: Array<{ role: string; names: string[] }>,
  all: boolean,
  limits: { authors: number; namesPerRole: number; roles: number } = PEOPLE_LIMITS,
): PeopleView {
  const people = new Set([...authors, ...roles.flatMap((r) => r.names)]).size;
  const shownAuthors = all ? authors : authors.slice(0, limits.authors);
  const shownRoles = (all ? roles : roles.slice(0, limits.roles)).map((r) => {
    const names = all ? r.names : r.names.slice(0, limits.namesPerRole);
    return { role: r.role, names, more: r.names.length - names.length };
  });
  const hiddenAuthors = authors.length - shownAuthors.length;
  const hiddenRoles = roles.length - shownRoles.length;
  return {
    authors: shownAuthors,
    hiddenAuthors,
    roles: shownRoles,
    hiddenRoles,
    truncated: hiddenAuthors > 0 || hiddenRoles > 0 || shownRoles.some((r) => r.more > 0),
    people,
  };
}

export interface ReuseTypeRow {
  key: string;
  label: string;
  independent: number;
  sameLab: number;
  /** No lab call yet (e.g. before /metrics answers): never counted as independent. */
  unknown: number;
}

/**
 * How this dataset's reuse papers used it, by reuse type, split by lab with
 * the same rule as the paper list (paperLab). Only labelled reuse citations
 * count; one per paper.
 */
export function reuseTypeBreakdown(
  papers: DatasetPaperItem[],
  sameLabByDoi: Map<string, boolean>,
): ReuseTypeRow[] {
  const rows = new Map<string, ReuseTypeRow>();
  papers.forEach((p) => {
    if (p.label !== 'REUSE' || !p.citation) return;
    const key = (p.citation.reuse_type || '').trim().toUpperCase() || 'UNKNOWN';
    const label = key === 'UNKNOWN' ? 'Not classified' : reuseTypeLabel(p.citation.reuse_type, null) ?? key;
    const row = rows.get(key) ?? { key, label, independent: 0, sameLab: 0, unknown: 0 };
    const lab = paperLab(p, sameLabByDoi);
    if (lab === true) row.sameLab += 1;
    else if (lab === false) row.independent += 1;
    else row.unknown += 1;
    rows.set(key, row);
  });
  const total = (r: ReuseTypeRow) => r.independent + r.sameLab + r.unknown;
  return Array.from(rows.values()).sort((a, b) => total(b) - total(a) || a.label.localeCompare(b.label));
}

/**
 * Takeaways speak about how the data is used only once enough citing papers
 * are classified: at least half of them, and at least this many unless every
 * citing paper is classified. Below that a share like "1 of 1" reads as a
 * finding when it is one paper out of 99.
 */
export const TAKEAWAY_MIN_CLASSIFIED = 10;

export function enoughClassified(metrics: TrackedDatasetMetrics): boolean {
  const { classified, citing_papers: citing } = metrics.coverage;
  if (classified === 0 || classified * 2 < citing) return false;
  return classified >= TAKEAWAY_MIN_CLASSIFIED || classified >= citing;
}

/**
 * Short, true statements derived from the metrics, for the Takeaways part of
 * the notes card. They add to the Impact tiles rather than repeat them.
 * Empty when nothing is classified yet (the card says so).
 *
 * - First reuse counts another lab's only: the dataset's own lab using its
 *   data is not news. With an undated reuse it is the earliest dated one. Reuse dated before the release (OpenNeuro's release is
 *   the first upload, which can follow papers that used the data) says so.
 * - The split names every classified paper (reuse, mention, neither), and is
 *   held back while too few are classified (enoughClassified).
 */
export function takeaways(ds: DatasetRecord, metrics: TrackedDatasetMetrics | null): string[] {
  const out: string[] = [];
  if (!metrics) return out;
  const reuse = metrics.reuse_count;
  const mentions = metrics.mention_count;
  const { classified, citing_papers: citing } = metrics.coverage;
  if (classified === 0) return out;
  const enough = enoughClassified(metrics);

  const releaseYear = yearOf(metrics.published ?? ds.created_at);
  const independent = metrics.reuse_papers.filter((p) => !p.same_lab).map((p) => yearOf(p.first_date));
  const independentYears = independent.filter((y): y is number => y !== null);
  if (independentYears.length && releaseYear !== null) {
    const first = Math.min(...independentYears);
    const gap = first - releaseYear;
    // An undated reuse could be older than every dated one, so "first" would overclaim.
    const lead =
      independentYears.length < independent.length
        ? 'Earliest dated reuse by another lab'
        : enough
          ? 'First reuse by another lab'
          : 'Earliest reuse by another lab found so far';
    out.push(
      gap < 0
        ? `${lead} came in ${first}, before the dataset's public release in ${releaseYear}.`
        : gap === 0
          ? `${lead} came in ${first}, the year of release.`
          : `${lead} came in ${first}, ${plural(gap, 'year', 'years')} after release.`,
    );
  } else if (reuse > 0 && metrics.reuse_papers.length > 0 && metrics.reuse_papers.every((p) => p.same_lab)) {
    out.push(
      reuse === 1
        ? 'The one reuse found so far is by the dataset’s own lab.'
        : `All ${reuse} reuses found so far are by the dataset’s own lab.`,
    );
  }

  if (!enough) {
    out.push(
      `Only ${classified.toLocaleString('en-US')} of ${plural(citing, 'citing paper', 'citing papers')} classified so far: too few to say how the data is used.`,
    );
    return out;
  }
  // Classified papers that are neither reuse nor mention: labelled Neither, or
  // the dataset's own primary paper citing another of its papers.
  const neither = Math.max(0, classified - reuse - mentions);
  const n = (x: number) => x.toLocaleString('en-US');
  const parts = [`${n(reuse)} reused the data`, `${n(mentions)} mentioned it`];
  if (neither) parts.push(`${n(neither)} did neither`);
  out.push(
    `Of ${plural(classified, 'classified citing paper', 'classified citing papers')}: ` +
      `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}.`,
  );
  return out;
}

/**
 * What to know before trusting the numbers: coverage gaps, how labels are
 * made, and the dataset's own status. Always at least the two fixed notes.
 */
export function caveats(
  ds: DatasetRecord,
  metrics: TrackedDatasetMetrics | null,
  metricsTracked: boolean,
  citationsShown: number,
): string[] {
  const out: string[] = [];
  if (ds.dataset_status === 'excluded') {
    out.push('Flagged as a test, placeholder or empty upload; hidden from the dataset list and archive counts.');
  }
  if (!metricsTracked) {
    out.push(`Reuse metrics are not tracked for ${ds.source} yet: no citing papers have been mapped for this archive.`);
  }
  if (metrics) {
    const c = metrics.coverage;
    if (c.no_full_text > 0 || c.pending > 0) {
      const gaps = [
        c.no_full_text > 0 ? `${c.no_full_text.toLocaleString('en-US')} had no full text to classify` : '',
        c.pending > 0 ? `${c.pending.toLocaleString('en-US')} still to classify` : '',
      ].filter(Boolean);
      out.push(`Impact counts are lower bounds: of ${plural(c.citing_papers, 'citing paper', 'citing papers')}, ${gaps.join(' and ')}.`);
    }
    const undated = metrics.undated.reuse + metrics.undated.mentions;
    if (undated > 0) {
      out.push(
        undated === 1
          ? '1 labelled paper has no publication date and is not in the per-year chart.'
          : `${undated.toLocaleString('en-US')} labelled papers have no publication date and are not in the per-year chart.`,
      );
    }
    // The detail endpoint returns at most CITATION_LINKS_LOADED rows (api/main.py), one per
    // primary paper and citing paper pair, so a citing paper can take several of them.
    if (citationsShown >= CITATION_LINKS_LOADED) {
      out.push(
        `The paper list and How It Is Reused come from the first ${CITATION_LINKS_LOADED} citation links, one per citing paper and primary paper it cites, so they can hold fewer papers than that. The counts above include every link.`,
      );
    }
  }
  out.push('Reuse and mention labels are assigned by a language model from each citing paper’s full text. Its supporting quotes are checked against the text, and any that do not match are flagged.');
  out.push('Citing papers come from OpenAlex, which indexes most but not all of the literature.');
  return out;
}

/** Counts `values` into `bins` equal-width buckets between its min and max, for a column's mini-histogram. */
export function histogram(values: number[], bins = 6): number[] {
  const nums = values.filter((v) => Number.isFinite(v));
  if (!nums.length) return [];
  const min = Math.min(...nums);
  const max = Math.max(...nums);
  const counts = new Array(bins).fill(0);
  nums.forEach((v) => {
    const i = max === min ? 0 : Math.min(bins - 1, Math.floor(((v - min) / (max - min)) * bins));
    counts[i] += 1;
  });
  return counts;
}

/** "2013 to 2018": the range a column spans; the value alone when there is one. */
export function rangeLabel(values: number[]): string {
  const nums = values.filter((v) => Number.isFinite(v));
  if (!nums.length) return '—';
  const min = Math.min(...nums);
  const max = Math.max(...nums);
  return min === max ? `${min}` : `${min} to ${max}`;
}

/** How the papers split by label, in the filter chips' order, labels with no papers left out. */
export function roleShares(papers: DatasetPaperItem[]): Array<{ label: PaperLabel; share: number; count: number }> {
  const total = papers.length || 1;
  return PAPER_LABELS.map((label) => {
    const count = papers.filter((p) => p.label === label).length;
    return { label, count, share: count / total };
  }).filter((r) => r.count > 0);
}

/**
 * A reuse paper's lab: true for the dataset's own lab, false for a
 * different lab, undefined when unknown (or not a reuse paper). The metrics'
 * call (shared authors or the classifier) wins, so the tag agrees with the
 * Independent count; without it only the classifier's "same lab" is trusted.
 */
export function paperLab(paper: DatasetPaperItem, sameLabByDoi: Map<string, boolean>): boolean | undefined {
  if (paper.label !== 'REUSE') return undefined;
  return sameLabByDoi.get(paper.doi) ?? (paper.citation?.same_lab === true ? true : undefined);
}

/** Reuse papers by lab, with the ones we can't place counted apart. */
export function labSplit(
  papers: DatasetPaperItem[],
  sameLabByDoi: Map<string, boolean>,
): { independent: number; sameLab: number; unknown: number } {
  const out = { independent: 0, sameLab: 0, unknown: 0 };
  papers.forEach((p) => {
    if (p.label !== 'REUSE') return;
    const lab = paperLab(p, sameLabByDoi);
    if (lab === true) out.sameLab += 1;
    else if (lab === false) out.independent += 1;
    else out.unknown += 1;
  });
  return out;
}
