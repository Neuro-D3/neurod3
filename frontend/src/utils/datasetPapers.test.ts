import type { DatasetDetailCitation, DatasetDetailPaper } from '../services/api';
import { buildPaperList, buildToolPaperList, countByLabel } from './datasetPapers';

function primary(doi: string, date: string, extra: Partial<DatasetDetailPaper> = {}): DatasetDetailPaper {
  return { paper_doi: doi, paper_title: `Primary ${doi}`, publication_date: date, citing_papers_count: 10, ...extra };
}

function citing(
  doi: string,
  classification: string | null,
  date: string | null,
  extra: Partial<DatasetDetailCitation> = {},
): DatasetDetailCitation {
  return {
    primary_paper_doi: '10.1/p1',
    citing_paper_doi: doi,
    citing_paper_title: `Citing ${doi}`,
    citing_publication_date: date,
    classification,
    ...extra,
  };
}

describe('buildPaperList', () => {
  it('lists primary papers, then reuse, then mentions, newest first within each', () => {
    const items = buildPaperList(
      [primary('10.1/p1', '2014-11-04'), primary('10.1/p2', '2017-05')],
      [
        citing('10.1/m-old', 'MENTION', '2021-06-10'),
        citing('10.1/r-old', 'REUSE', '2022-12-14'),
        citing('10.1/m-new', 'MENTION', '2025-11-01'),
        citing('10.1/r-new', 'REUSE', '2023-11-24'),
      ],
    );
    expect(items.map((i) => [i.label, i.doi])).toEqual([
      ['PRIMARY', '10.1/p2'],
      ['PRIMARY', '10.1/p1'],
      ['REUSE', '10.1/r-new'],
      ['REUSE', '10.1/r-old'],
      ['MENTION', '10.1/m-new'],
      ['MENTION', '10.1/m-old'],
    ]);
  });

  it('lists a citing paper once, under its strongest label across primary papers', () => {
    const items = buildPaperList([], [
      citing('10.1/a', 'MENTION', '2023-01-01', { primary_paper_doi: '10.1/p1' }),
      citing('10.1/a', 'REUSE', '2023-01-01', { primary_paper_doi: '10.1/p2', reuse_type: 'ML_TRAINING' }),
      citing('10.1/b', 'NEITHER', '2023-01-01', { primary_paper_doi: '10.1/p1' }),
      citing('10.1/b', 'MENTION', '2023-01-01', { primary_paper_doi: '10.1/p2' }),
    ]);
    expect(items.map((i) => [i.doi, i.label])).toEqual([['10.1/a', 'REUSE'], ['10.1/b', 'MENTION']]);
    expect(items[0].citation?.reuse_type).toBe('ML_TRAINING');
  });

  it('leaves out neither, unclassified and failed citing papers', () => {
    const items = buildPaperList([], [
      citing('10.1/n', 'NEITHER', null),
      citing('10.1/u', null, null),
      citing('10.1/e', null, null, { status: 'error' }),
    ]);
    expect(items).toEqual([]);
  });

  it('does not repeat a primary paper that also turns up as a citing paper', () => {
    const items = buildPaperList([primary('10.1/p1', '2017-05')], [citing('10.1/p1', 'MENTION', '2017-05')]);
    expect(items.map((i) => [i.doi, i.label])).toEqual([['10.1/p1', 'PRIMARY']]);
  });

  it('keeps what the list rows show', () => {
    const [p, r] = buildPaperList(
      [primary('10.1/p1', '', { publication_date: null, publication_year: 2014, openalex_id: 'W1', citing_papers_count: 7 })],
      [citing('10.1/r', 'reuse', '2023-11-24', { citing_authors: ['Sajjad Farashi'], citing_journal: 'BMC Neurol' })],
    );
    expect([p.date, p.citingCount, p.openalexId]).toEqual(['2014', 7, 'W1']);
    expect([r.label, r.authors, r.journal]).toEqual(['REUSE', ['Sajjad Farashi'], 'BMC Neurol']);
  });

  it('lists a preprint and its published version once, as the published one', () => {
    const versions = [
      { doi: '10.1101/2023.05.08.539865', is_preprint: true, publication_date: '2023-05-10' },
      { doi: '10.1111/psyp.14478', is_preprint: false, publication_date: '2023-11-08' },
    ];
    const shared = { citing_work_key: 't:medication', citing_work_doi: '10.1111/psyp.14478', citing_work_versions: versions };
    const items = buildPaperList([], [
      citing('10.1101/2023.05.08.539865', 'REUSE', '2023-05-10', { ...shared, citing_is_preprint: true, reuse_type: 'NOVEL_ANALYSIS' }),
      citing('10.1111/psyp.14478', null, '2023-11-08', { ...shared, citing_is_preprint: false, citing_journal: 'Psychophysiology' }),
    ]);
    expect(items).toHaveLength(1);
    const [paper] = items;
    // Shown as the published version, labelled and explained by the version that was classified.
    expect([paper.doi, paper.label, paper.journal, paper.date, paper.isPreprint]).toEqual(
      ['10.1111/psyp.14478', 'REUSE', 'Psychophysiology', '2023-11-08', false]);
    expect(paper.citation?.reuse_type).toBe('NOVEL_ANALYSIS');
    expect(paper.versions.map((v) => v.doi)).toEqual(['10.1101/2023.05.08.539865', '10.1111/psyp.14478']);
  });

  it('marks a paper only known as a preprint', () => {
    const [paper] = buildPaperList([], [citing('10.1101/430858', 'MENTION', '2018', { citing_is_preprint: true })]);
    expect([paper.label, paper.isPreprint, paper.versions]).toEqual(['MENTION', true, []]);
  });

  it("groups primary papers by work too, showing the API's count of citing works", () => {
    // 3 + 7 citing DOIs, but papers citing both versions are one citing work.
    const items = buildPaperList([
      primary('10.1101/2020.01.01.111111', '2020-01', {
        work_key: 't:data', work_doi: '10.1038/data', citing_papers_count: 3, citing_works_count: 8, is_preprint: true,
      }),
      primary('10.1038/data', '2020-06', { work_key: 't:data', work_doi: '10.1038/data', citing_papers_count: 7, citing_works_count: 8 }),
    ], []);
    expect(items.map((i) => [i.doi, i.citingCount])).toEqual([['10.1038/data', 8]]);
  });

  it('leaves out a citing paper that is a version of a primary paper', () => {
    const items = buildPaperList(
      [primary('10.1038/data', '2020-06', { work_key: 't:data' })],
      [citing('10.1101/2020.01.01.111111', 'MENTION', '2020-01', { citing_work_key: 't:data' })],
    );
    expect(items.map((i) => i.label)).toEqual(['PRIMARY']);
  });

  it('counts by label', () => {
    const items = buildPaperList([primary('10.1/p1', '2017')], [citing('10.1/r', 'REUSE', null), citing('10.1/m', 'MENTION', null)]);
    expect(countByLabel(items)).toEqual({ PRIMARY: 1, REUSE: 1, MENTION: 1 });
  });
});

describe('buildToolPaperList', () => {
  it('is empty when the API sends no tool papers', () => {
    expect(buildToolPaperList(undefined)).toEqual([]);
    expect(buildToolPaperList([])).toEqual([]);
  });

  it('lists each DOI once, most cited first, then by name', () => {
    const items = buildToolPaperList([
      { paper_doi: '10.1038/sdata.2016.44', tool_label: 'BIDS', citing_papers_count: 3 },
      { paper_doi: '10.21105/joss.01896', tool_label: 'MNE-BIDS', paper_title: 'MNE-BIDS: Organizing data', authors: ['Appelhoff, S.'], publication_year: 2019, citing_papers_count: 517 },
      { paper_doi: '10.21105/JOSS.01896', tool_label: 'MNE-BIDS', citing_papers_count: 517 },
      { paper_doi: '10.1038/s41597-019-0104-8', tool_label: 'EEG-BIDS', citing_papers_count: 3 },
    ]);
    expect(items.map((t) => t.tool)).toEqual(['MNE-BIDS', 'BIDS', 'EEG-BIDS']);
    expect(items[0]).toEqual({
      doi: '10.21105/joss.01896',
      tool: 'MNE-BIDS',
      title: 'MNE-BIDS: Organizing data',
      authors: ['Appelhoff, S.'],
      year: 2019,
      citingCount: 517,
    });
  });

  it('names a tool paper by its title or DOI when it has no tool name', () => {
    const [byTitle, byDoi] = buildToolPaperList([
      { paper_doi: '10.1/a', paper_title: 'A toolbox', citing_papers_count: 2 },
      { paper_doi: '10.1/b', citing_papers_count: 1 },
    ]);
    expect(byTitle.tool).toBe('A toolbox');
    expect(byDoi.tool).toBe('10.1/b');
  });
});

describe('buildPaperList provenance', () => {
  const paper = (doi: string, source: string, extra: Record<string, unknown> = {}) =>
    ({ paper_doi: doi, work_key: 'w1', work_doi: '10.1/pub', doi_source: source, citing_papers_count: 0, ...extra }) as any;

  const aiConf = { review_confirmation: { reviewed_by: 'nate', found_by: ['llm_memory'] } };

  it('marks a paper only our AI search found', () => {
    const [p] = buildPaperList([paper('10.1/pub', 'primary_paper_review', aiConf)], []);
    expect(p.provenance?.aiFound).toBe(true);
    expect(p.provenance?.text).toContain('confirmed by nate');
  });

  it("a paper from find_reuse's review is an imported review, not AI-found", () => {
    const [p] = buildPaperList([paper('10.1/pub', 'find_reuse_review')], []);
    expect(p.provenance?.origin).toBe('imported_review');
    expect(p.provenance?.aiFound).toBe(false);
  });

  it('a DOI a reviewer typed in is added by admin', () => {
    const [p] = buildPaperList(
      [paper('10.1/pub', 'primary_paper_review', { review_confirmation: { reviewed_by: 'nate', found_by: ['reviewer_added'] } })],
      [],
    );
    expect(p.provenance?.origin).toBe('added_by_admin');
    expect(p.provenance?.chip).toBe('Added by admin · nate');
  });

  it('a paper the pipeline also found (another version) is the records\', whatever the other version is', () => {
    const [p] = buildPaperList([paper('10.1/pub', 'find_reuse_review'), paper('10.1101/pre', 'relatedResource')], []);
    expect(p.provenance?.origin).toBe('records');
    const [q] = buildPaperList([paper('10.1/pub', 'primary_paper_review', aiConf), paper('10.1101/pre', 'description')], []);
    expect(q.provenance?.origin).toBe('records');
  });

  it('with two review versions the origin is the one the card would count, whichever is shown', () => {
    // The published version came from our search; its preprint from find_reuse's file.
    // The card counts that dataset as imported, so the page must not call the paper AI-found.
    const [p] = buildPaperList([paper('10.1101/pre', 'find_reuse_review'), paper('10.1/pub', 'primary_paper_review', aiConf)], []);
    expect(p.doi).toBe('10.1/pub');
    expect(p.provenance?.origin).toBe('imported_review');
    expect(p.provenance?.aiFound).toBe(false);
    const [q] = buildPaperList([paper('10.1101/pre', 'primary_paper_review', aiConf), paper('10.1/pub', 'find_reuse_review')], []);
    expect(q.provenance?.origin).toBe('imported_review');
    // Added by admin comes before AI search too.
    const typed = { review_confirmation: { reviewed_by: 'nate', found_by: ['reviewer_added'] } };
    const [r] = buildPaperList([paper('10.1/pub', 'primary_paper_review', aiConf), paper('10.1101/pre', 'primary_paper_review', typed)], []);
    expect(r.provenance?.origin).toBe('added_by_admin');
    // Two versions both found by the search stay AI-found.
    const [s] = buildPaperList([paper('10.1/pub', 'primary_paper_review', aiConf), paper('10.1101/pre', 'primary_paper_review', aiConf)], []);
    expect(s.provenance?.origin).toBe('ai_search');
  });
});
