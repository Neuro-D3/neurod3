import type { DatasetDetailResponse, TrackedDatasetMetrics } from '../services/api';
import type { DatasetPaperItem } from './datasetPapers';
import {
  caveats,
  citationText,
  contributorRoles,
  downloadCommand,
  enoughClassified,
  histogram,
  labSplit,
  paperLab,
  peopleView,
  rangeLabel,
  reuseTypeBreakdown,
  roleShares,
  takeaways,
} from './datasetCard';

const dataset: DatasetDetailResponse['dataset'] = {
  source: 'DANDI',
  dataset_id: '000070',
  title: 'Neural population dynamics during reaching',
  authors: ['Churchland, Mark', 'Cunningham, John P.'],
  contributors: [
    { name: 'Churchland, Mark', roles: ['dcite:Author', 'dcite:DataCollector'] },
    { name: 'Sharda, Saksham', roles: ['dcite:Maintainer'] },
  ],
  url: 'https://dandiarchive.org/dandiset/000070',
  created_at: '2021-05-05',
  num_subjects: 2,
};

const metrics: TrackedDatasetMetrics = {
  source: 'DANDI',
  dataset_id: '000070',
  tracked: true,
  published: '2021-05-05',
  reuse_count: 3,
  independent_reuse_count: 2,
  same_lab_reuse_count: 1,
  mention_count: 11,
  last_reuse: { doi: '10.1/x', first_author: 'Ali Farashi', author_count: 3, first_date: '2023-11-01', same_lab: false, same_lab_basis: [] },
  per_year: [
    { year: 2021, reuse: 0, mentions: 3 },
    { year: 2022, reuse: 1, mentions: 2 },
    { year: 2023, reuse: 2, mentions: 2 },
  ],
  undated: { reuse: 0, mentions: 0 },
  coverage: { citing_papers: 20, classified: 14, no_full_text: 6, pending: 0 },
  reuse_papers: [],
};

function paper(doi: string, label: DatasetPaperItem['label'], reuseType?: string, sameLab?: boolean): DatasetPaperItem {
  return {
    doi,
    label,
    title: doi,
    authors: [],
    journal: null,
    date: null,
    country: null,
    versions: [],
    isPreprint: false,
    citation: label === 'REUSE' ? ({ primary_paper_doi: 'p', citing_paper_doi: doi, classification: 'REUSE', reuse_type: reuseType, same_lab: sameLab } as any) : undefined,
  };
}

describe('citationText', () => {
  it('reads authors (year) title [Data set]. Archive. URL', () => {
    expect(citationText(dataset)).toBe(
      'Churchland, Mark; Cunningham, John P. (2021). Neural population dynamics during reaching [Data set]. DANDI Archive. https://dandiarchive.org/dandiset/000070',
    );
  });
  it('copes without authors or a date', () => {
    expect(citationText({ ...dataset, authors: null, created_at: null })).toBe(
      'Neural population dynamics during reaching [Data set]. DANDI Archive. https://dandiarchive.org/dandiset/000070',
    );
  });
});

describe('downloadCommand', () => {
  it('knows the DANDI and OpenNeuro clients and nothing else', () => {
    expect(downloadCommand('DANDI', '000070')).toBe('dandi download DANDI:000070');
    expect(downloadCommand('OpenNeuro', 'ds000001')).toBe('openneuro-py download --dataset ds000001');
    expect(downloadCommand('CRCNS', 'pvc-1')).toBeNull();
  });
  it('builds no shell command for an id outside the archive format', () => {
    expect(downloadCommand('DANDI', '000070; rm -rf ~')).toBeNull();
    expect(downloadCommand('DANDI', '$(id)')).toBeNull();
    expect(downloadCommand('OpenNeuro', 'ds000001\necho hi')).toBeNull();
    expect(downloadCommand('OpenNeuro', '000001')).toBeNull();
  });
});

describe('contributorRoles', () => {
  it('groups non-author roles by role, with the dcite prefix dropped and words split', () => {
    expect(contributorRoles(dataset.contributors)).toEqual([
      { role: 'Data Collector', names: ['Churchland, Mark'] },
      { role: 'Maintainer', names: ['Sharda, Saksham'] },
    ]);
  });
  it('lists each name once per role and keeps every role', () => {
    const roles = contributorRoles([
      { name: 'Simons Foundation', roles: ['dcite:Funder', 'dcite:Sponsor', 'dcite:Funder'] },
      { name: 'EPSRC', roles: ['dcite:Funder'] },
      { name: 'A', roles: ['dcite:ContactPerson'] },
      { name: 'B', roles: ['dcite:DataCurator'] },
      { name: 'C', roles: ['dcite:Methodology'] },
      { name: 'D', roles: ['dcite:Software'] },
    ]);
    expect(roles).toEqual([
      { role: 'Funder', names: ['Simons Foundation', 'EPSRC'] },
      { role: 'Sponsor', names: ['Simons Foundation'] },
      { role: 'Contact Person', names: ['A'] },
      { role: 'Data Curator', names: ['B'] },
      { role: 'Methodology', names: ['C'] },
      { role: 'Software', names: ['D'] },
    ]);
  });
});

describe('peopleView', () => {
  const authors = Array.from({ length: 15 }, (_, i) => `Author ${i}`);
  const roles = Array.from({ length: 8 }, (_, i) => ({ role: `Role ${i}`, names: ['Author 0', `X${i}`, `Y${i}`, `Z${i}`, `W${i}`] }));
  it('shows 12 authors and the first 3 names of the first 6 roles', () => {
    const v = peopleView(authors, roles, false);
    expect(v.authors).toHaveLength(12);
    expect(v.hiddenAuthors).toBe(3);
    expect(v.roles).toHaveLength(6);
    expect(v.roles[0]).toEqual({ role: 'Role 0', names: ['Author 0', 'X0', 'Y0'], more: 2 });
    expect(v.hiddenRoles).toBe(2);
    expect(v.truncated).toBe(true);
    // 15 authors + 4 new names in each of 8 roles ('Author 0' is counted once)
    expect(v.people).toBe(15 + 8 * 4);
  });
  it('shows everything when asked, and says nothing is hidden for a short list', () => {
    const v = peopleView(authors, roles, true);
    expect(v.authors).toHaveLength(15);
    expect(v.roles).toHaveLength(8);
    expect(v.roles.every((r) => r.more === 0)).toBe(true);
    expect(v.truncated).toBe(false);
    expect(peopleView(['A'], [{ role: 'Funder', names: ['B'] }], false).truncated).toBe(false);
  });
});

describe('reuseTypeBreakdown', () => {
  it('counts reuse papers by type, split by lab, biggest first', () => {
    const rows = reuseTypeBreakdown(
      [paper('a', 'REUSE', 'TOOL_DEMO', false), paper('b', 'REUSE', 'TOOL_DEMO', true), paper('c', 'REUSE', 'BENCHMARK'), paper('d', 'MENTION')],
      new Map([['c', false]]),
    );
    expect(rows).toEqual([
      // 'a' has no metrics call and the classifier only said "not same lab": unknown, not independent.
      { key: 'TOOL_DEMO', label: 'Tool demo', independent: 0, sameLab: 1, unknown: 1 },
      { key: 'BENCHMARK', label: 'Benchmark', independent: 1, sameLab: 0, unknown: 0 },
    ]);
  });
  it('prefers the metrics same-lab call over the classifier', () => {
    const rows = reuseTypeBreakdown([paper('a', 'REUSE', 'SIMULATION', false)], new Map([['a', true]]));
    expect(rows[0]).toMatchObject({ independent: 0, sameLab: 1, unknown: 0 });
  });
  it('agrees with the paper list before /metrics answers', () => {
    const papers = [paper('a', 'REUSE', 'SIMULATION', false), paper('b', 'REUSE', 'SIMULATION')];
    const [row] = reuseTypeBreakdown(papers, new Map());
    const split = labSplit(papers, new Map());
    expect({ independent: row.independent, sameLab: row.sameLab, unknown: row.unknown }).toEqual(split);
  });
});

describe('takeaways', () => {
  const reusePaper = (first_date: string | null, same_lab: boolean) => ({
    doi: `10.1/${first_date}-${same_lab}`,
    author_count: 2,
    first_date,
    same_lab,
    same_lab_basis: same_lab ? (['author_names'] as const).slice() : [],
  });
  // 14 of 20 citing papers classified: enough to speak about use.
  const covered = {
    ...metrics,
    reuse_papers: [reusePaper('2022-03-01', true), reusePaper('2023-05-01', false), reusePaper('2023-11-01', false)],
  };

  it('gives the first reuse by another lab and the full split', () => {
    expect(takeaways(dataset, covered)).toEqual([
      'First reuse by another lab came in 2023, 2 years after release.',
      'Of 14 classified citing papers: 3 reused the data and 11 mentioned it.',
    ]);
  });
  it('names the classified papers that did neither', () => {
    const withNeither = { ...covered, mention_count: 6 };
    expect(takeaways(dataset, withNeither)).toContain(
      'Of 14 classified citing papers: 3 reused the data, 6 mentioned it and 5 did neither.',
    );
  });
  it('holds back the split while too few citing papers are classified', () => {
    // dandi/000253: 1 of 99 classified, that one a reuse.
    const thin = {
      ...metrics,
      reuse_count: 1,
      mention_count: 0,
      coverage: { citing_papers: 99, classified: 1, no_full_text: 13, pending: 85 },
      reuse_papers: [reusePaper('2022-09-07', false)],
    };
    expect(takeaways(dataset, thin)).toEqual([
      'Earliest reuse by another lab found so far came in 2022, 1 year after release.',
      'Only 1 of 99 citing papers classified so far: too few to say how the data is used.',
    ]);
  });
  it('needs at least ten classified papers and at least half of them', () => {
    const coverage = (classified: number, citing: number) => ({
      ...covered,
      coverage: { citing_papers: citing, classified, no_full_text: 0, pending: citing - classified },
    });
    expect(enoughClassified(coverage(9, 10))).toBe(false);
    expect(enoughClassified(coverage(10, 20))).toBe(true);
    expect(enoughClassified(coverage(10, 21))).toBe(false);
    // Every citing paper classified: enough, however few (dandi/000362: 1 of 1).
    expect(enoughClassified(coverage(1, 1))).toBe(true);
    expect(enoughClassified(coverage(0, 0))).toBe(false);
  });
  it('gives the split for a small dataset whose citing papers are all classified', () => {
    const small = {
      ...covered,
      reuse_count: 1,
      mention_count: 0,
      coverage: { citing_papers: 1, classified: 1, no_full_text: 0, pending: 0 },
      reuse_papers: [reusePaper(null, false)],
    };
    expect(takeaways(dataset, small)).toEqual(['Of 1 classified citing paper: 1 reused the data and 0 mentioned it.']);
  });
  it('says when every reuse is by the dataset’s own lab', () => {
    const own = { ...covered, reuse_count: 1, reuse_papers: [reusePaper('2023-09-30', true)] };
    expect(takeaways(dataset, own)[0]).toBe('The one reuse found so far is by the dataset’s own lab.');
    const own2 = { ...own, reuse_count: 2, reuse_papers: [reusePaper('2023-09-30', true), reusePaper('2024-01-01', true)] };
    expect(takeaways(dataset, own2)[0]).toBe('All 2 reuses found so far are by the dataset’s own lab.');
  });
  it('says so when another lab reused the data before its public release', () => {
    const early = { ...covered, reuse_papers: [reusePaper('2019-06-01', false)] };
    expect(takeaways(dataset, early)[0]).toBe(
      "First reuse by another lab came in 2019, before the dataset's public release in 2021.",
    );
    const same = { ...covered, reuse_papers: [reusePaper('2021-08-01', false)] };
    expect(takeaways(dataset, same)[0]).toBe('First reuse by another lab came in 2021, the year of release.');
  });
  it('says earliest dated when a reuse by another lab has no date', () => {
    // Fully classified, two independent reuses: one from 2023, one undated (it could be older).
    const mixed = { ...covered, reuse_count: 2, reuse_papers: [reusePaper('2023-05-01', false), reusePaper(null, false)] };
    expect(takeaways(dataset, mixed)[0]).toBe('Earliest dated reuse by another lab came in 2023, 2 years after release.');
    // An undated same-lab reuse does not qualify it.
    const sameLabUndated = { ...covered, reuse_papers: [reusePaper('2023-05-01', false), reusePaper(null, true)] };
    expect(takeaways(dataset, sameLabUndated)[0]).toBe('First reuse by another lab came in 2023, 2 years after release.');
  });
  it('leaves out first reuse when the only reuse has no date', () => {
    const undated = { ...covered, reuse_count: 1, reuse_papers: [reusePaper(null, false)] };
    expect(takeaways(dataset, undated)).toEqual(['Of 14 classified citing papers: 1 reused the data, 11 mentioned it and 2 did neither.']);
  });
  it('says so when nothing has been reused', () => {
    const none = { ...metrics, reuse_count: 0, independent_reuse_count: 0, same_lab_reuse_count: 0, last_reuse: null, per_year: [] };
    expect(takeaways(dataset, none)).toEqual(['Of 14 classified citing papers: 0 reused the data, 11 mentioned it and 3 did neither.']);
  });
  it('is empty without metrics or before anything is classified', () => {
    expect(takeaways(dataset, null)).toEqual([]);
    expect(takeaways(dataset, { ...metrics, coverage: { ...metrics.coverage, classified: 0 } })).toEqual([]);
  });
});

describe('caveats', () => {
  it('agrees the undated-papers note with its count', () => {
    const one = { ...metrics, undated: { reuse: 1, mentions: 0 } };
    expect(caveats(dataset, one, true, 20)).toContain('1 labelled paper has no publication date and is not in the per-year chart.');
    const two = { ...metrics, undated: { reuse: 1, mentions: 1 } };
    expect(caveats(dataset, two, true, 20)).toContain('2 labelled papers have no publication date and are not in the per-year chart.');
  });
  it('names the coverage gap and the fixed notes', () => {
    const notes = caveats(dataset, metrics, true, 20);
    expect(notes[0]).toBe('Impact counts are lower bounds: of 20 citing papers, 6 had no full text to classify.');
    expect(notes[notes.length - 1]).toBe('Citing papers come from OpenAlex, which indexes most but not all of the literature.');
    expect(notes.some((n) => /subject/.test(n))).toBe(false);
  });
  it('says the list is cut at 250 citation links, not papers', () => {
    const notes = caveats(dataset, metrics, true, 250);
    expect(notes.some((n) => /first 250 citation links/.test(n) && !/citing papers;/.test(n))).toBe(true);
    expect(caveats(dataset, metrics, true, 249).some((n) => /250/.test(n))).toBe(false);
  });
  it('explains untracked archives and junk status first', () => {
    const notes = caveats({ ...dataset, source: 'CRCNS', dataset_status: 'excluded' }, null, false, 0);
    expect(notes[0]).toMatch(/^Flagged as a test/);
    expect(notes[1]).toMatch(/not tracked for CRCNS/);
  });
});

describe('histogram and rangeLabel', () => {
  it('bins values between min and max', () => {
    expect(histogram([1, 2, 3, 10], 3)).toEqual([3, 0, 1]);
    expect(histogram([], 3)).toEqual([]);
    expect(histogram([5, 5], 3)).toEqual([2, 0, 0]);
  });
  it('labels the range', () => {
    expect(rangeLabel([2013, 2018, 2015])).toBe('2013 to 2018');
    expect(rangeLabel([2013])).toBe('2013');
    expect(rangeLabel([])).toBe('—');
  });
});

describe('roleShares', () => {
  it('splits by label in the chip order and leaves empty labels out', () => {
    const shares = roleShares([paper('a', 'MENTION'), paper('b', 'PRIMARY'), paper('c', 'MENTION'), paper('d', 'MENTION')]);
    expect(shares).toEqual([
      { label: 'PRIMARY', count: 1, share: 0.25 },
      { label: 'MENTION', count: 3, share: 0.75 },
    ]);
  });
});

describe('paperLab and labSplit', () => {
  const papers = [paper('a', 'REUSE', 'X', false), paper('b', 'REUSE', 'X', true), paper('c', 'REUSE'), paper('d', 'MENTION')];
  it("trusts the metrics' call first, then only the classifier's same lab", () => {
    const metricsCall = new Map([['a', false]]);
    expect(paperLab(papers[0], metricsCall)).toBe(false);
    expect(paperLab(papers[1], metricsCall)).toBe(true);
    // The classifier's "not same lab" alone isn't enough to call it independent.
    expect(paperLab(papers[0], new Map())).toBeUndefined();
    expect(paperLab(papers[3], metricsCall)).toBeUndefined();
  });
  it('counts reuse papers by lab, unknowns apart', () => {
    expect(labSplit(papers, new Map([['a', false], ['c', false]]))).toEqual({ independent: 2, sameLab: 1, unknown: 0 });
    expect(labSplit(papers, new Map())).toEqual({ independent: 0, sameLab: 1, unknown: 2 });
  });
});
