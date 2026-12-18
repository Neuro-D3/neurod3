import { paperProvenance, provenanceNote } from './paperProvenance';

describe('paperProvenance', () => {
  it('marks a review-tab confirmation our search found as AI-found, with linkage, reviewer and day', () => {
    const p = paperProvenance('primary_paper_review', {
      reviewed_by: 'NathanielRose',
      reviewed_at: '2026-12-15T02:30:00+00:00',
      found_by: ['names_dataset_id', 'llm_memory'],
    });
    expect(p.origin).toBe('ai_search');
    expect(p.aiFound).toBe(true);
    expect(p.chip).toBe('AI-found');
    expect(p.text).toBe(
      "Found by our AI search (a paper naming the dataset ID, the model's memory), confirmed by NathanielRose on 15 Dec 2026",
    );
  });

  it.each([['names_dataset_id'], ['author_title_search'], ['llm_memory']])('%s alone is enough to be AI-found', (linkage) => {
    expect(paperProvenance('primary_paper_review', { reviewed_by: 'nate', found_by: [linkage] }).aiFound).toBe(true);
  });

  it('a paper the search found and a reviewer also typed in is still AI-found', () => {
    const p = paperProvenance('primary_paper_review', { reviewed_by: 'nate', found_by: ['reviewer_added', 'author_title_search'] });
    expect(p.origin).toBe('ai_search');
    expect(p.text).toBe('Found by our AI search (an author and title search), confirmed by nate');
  });

  it('makes no AI claim without the confirmation details', () => {
    // B7: this used to read "Found by our AI search, confirmed by admin" with nothing to back it.
    const p = paperProvenance('primary_paper_review', null);
    expect(p).toEqual({
      origin: 'added_by_admin',
      aiFound: false,
      chip: 'Added by admin',
      text: 'Confirmed by admin in the primary paper review; our AI search did not find it',
    });
    expect(paperProvenance('primary_paper_review', { found_by: [] }).aiFound).toBe(false);
    expect(paperProvenance('primary_paper_review', { found_by: null }).aiFound).toBe(false);
  });

  it('a DOI a reviewer typed in is added by admin, with the reviewer named on the chip', () => {
    const p = paperProvenance('primary_paper_review', {
      reviewed_by: 'ben',
      reviewed_at: '2026-12-16T10:00:00+00:00',
      found_by: ['reviewer_added'],
    });
    expect(p.origin).toBe('added_by_admin');
    expect(p.aiFound).toBe(false);
    expect(p.chip).toBe('Added by admin · ben');
    expect(p.text).toBe('Added by hand by ben on 16 Dec 2026; our AI search did not find it');
  });

  it("a paper known only from find_reuse's review and confirmed in the tab is added by admin, not AI-found", () => {
    const p = paperProvenance('primary_paper_review', { reviewed_by: 'nate', found_by: ['find_reuse_review'] });
    expect(p.origin).toBe('added_by_admin');
    expect(p.chip).toBe('Added by admin · nate');
    expect(p.text).toBe('Confirmed by nate in the primary paper review; our AI search did not find it');
  });

  it('a paper no longer called primary keeps its origin and says it is leaving, not that it is confirmed', () => {
    const leaving = 'No longer called primary: it comes off this page at the next daily update';
    for (const review_call of ['not_primary', 'unsure', null]) {
      const typed = paperProvenance('primary_paper_review', { review_call, reviewed_by: null, reviewed_at: null, found_by: ['reviewer_added'] });
      expect(typed.origin).toBe('added_by_admin');
      expect(typed.chip).toBe('Added by admin');
      expect(typed.text).toBe(`Added by hand; our AI search did not find it. ${leaving}`);
      const found = paperProvenance('primary_paper_review', { review_call, reviewed_by: null, reviewed_at: null, found_by: ['llm_memory'] });
      expect(found.origin).toBe('ai_search');
      expect(found.text).toBe(`Found by our AI search (the model's memory). ${leaving}`);
      expect(found.text).not.toMatch(/confirmed/);
      const known = paperProvenance('primary_paper_review', { review_call, found_by: ['find_reuse_review'] });
      expect(known.text).toBe(`Confirmed in the primary paper review; our AI search did not find it. ${leaving}`);
    }
  });

  it('a call of primary, or an API that does not send the call, reads as confirmed', () => {
    const called = paperProvenance('primary_paper_review', { review_call: 'primary', reviewed_by: 'nate', found_by: ['llm_memory'] });
    expect(called.text).toBe("Found by our AI search (the model's memory), confirmed by nate");
    const unsaid = paperProvenance('primary_paper_review', { reviewed_by: null, found_by: ['llm_memory'] });
    expect(unsaid.text).toBe("Found by our AI search (the model's memory), confirmed by admin");
  });

  it("an imported paper a reviewer here overruled says it is leaving; a cleared call changes nothing", () => {
    const base = "Confirmed by bendichter in find_reuse's review and imported from it";
    expect(paperProvenance('find_reuse_review', { review_call: 'not_primary' }).text).toBe(
      `${base}. No longer called primary: it comes off this page at the next daily update`,
    );
    expect(paperProvenance('find_reuse_review', { review_call: 'unsure' }).text).toContain('No longer called primary');
    expect(paperProvenance('find_reuse_review', { review_call: null }).text).toBe(base);
    expect(paperProvenance('find_reuse_review', { review_call: 'primary' }).text).toBe(base);
  });

  it('an imported paper a reviewer here confirmed again names both, and keeps its chip', () => {
    const base = "Confirmed by bendichter in find_reuse's review and imported from it";
    const p = paperProvenance('find_reuse_review', {
      review_call: 'primary',
      reviewed_by: 'NathanielRose',
      reviewed_at: '2026-12-18T09:00:00+00:00',
      found_by: ['find_reuse_review'],
    });
    expect(p.text).toBe(`${base}; confirmed again by NathanielRose on 18 Dec 2026`);
    expect(p.chip).toBe('Imported review');
    expect(p.origin).toBe('imported_review');
    expect(p.aiFound).toBe(false);
    // Without a date, and from an API that does not send the call.
    expect(paperProvenance('find_reuse_review', { review_call: 'primary', reviewed_by: 'nate' }).text).toBe(
      `${base}; confirmed again by nate`,
    );
    expect(paperProvenance('find_reuse_review', { reviewed_by: 'nate' }).text).toBe(`${base}; confirmed again by nate`);
    // The imported call itself is not a second confirmation.
    expect(
      paperProvenance('find_reuse_review', { review_call: 'primary', reviewed_by: 'find_reuse review (e9989ab)', reviewed_at: '2026-12-14T00:00:00+00:00' }).text,
    ).toBe(base);
    // A paper overruled here says it is leaving, not who confirmed it.
    expect(paperProvenance('find_reuse_review', { review_call: 'not_primary', reviewed_by: 'nate' }).text).toBe(
      `${base}. No longer called primary: it comes off this page at the next daily update`,
    );
  });

  it("find_reuse's reviewed papers are an imported review with no AI claim", () => {
    // B7: these used to carry the AI-found chip; most were not model picks.
    const p = paperProvenance('find_reuse_review');
    expect(p.origin).toBe('imported_review');
    expect(p.aiFound).toBe(false);
    expect(p.chip).toBe('Imported review');
    expect(p.text).toBe("Confirmed by bendichter in find_reuse's review and imported from it");
    expect(p.text).not.toMatch(/AI/);
    // Whatever the candidate row says: the file is what put the paper on the site.
    expect(paperProvenance('find_reuse_review', { reviewed_by: 'nate', found_by: ['llm_memory'] }).aiFound).toBe(false);
  });

  it('pipeline sources are the records, with no chip', () => {
    expect(paperProvenance('relatedResource')).toEqual({
      origin: 'records',
      aiFound: false,
      chip: null,
      text: "Linked in the archive's record of the dataset",
    });
    expect(paperProvenance('description').aiFound).toBe(false);
    expect(paperProvenance(null).text).toBe("From the archive's own records");
    // A review call on a paper the archive itself names changes nothing.
    expect(paperProvenance('relatedResource', { reviewed_by: 'nate', found_by: ['llm_memory'] }).origin).toBe('records');
  });

  it('a bad date is left out', () => {
    const p = paperProvenance('primary_paper_review', { reviewed_by: 'nate', reviewed_at: 'not a date', found_by: ['llm_memory'] });
    expect(p.text).toBe("Found by our AI search (the model's memory), confirmed by nate");
  });
});

describe('provenanceNote', () => {
  const records = paperProvenance('relatedResource');
  const ai = paperProvenance('primary_paper_review', { reviewed_by: 'nate', found_by: ['llm_memory'] });
  const imported = paperProvenance('find_reuse_review');
  const admin = paperProvenance('primary_paper_review', { reviewed_by: 'nate', found_by: ['reviewer_added'] });

  it('says nothing when every paper is from the records', () => {
    expect(provenanceNote([])).toBeNull();
    expect(provenanceNote([records, records])).toBeNull();
  });

  it('explains only the tags that are shown', () => {
    expect(provenanceNote([imported])).toBe(
      "No primary paper was found for this dataset in the archive's records. " +
        "Imported review: confirmed in find_reuse's review, with no AI claim. Hover a tag for who and when.",
    );
    expect(provenanceNote([ai])).toBe(
      "No primary paper was found for this dataset in the archive's records. " +
        'AI-found: found by our AI search and confirmed by admin. Hover a tag for who and when.',
    );
    expect(provenanceNote([admin])).toMatch(/^No primary paper was found.*Added by admin: added or confirmed by a reviewer/);
  });

  it('says the untagged papers are the records when origins are mixed', () => {
    const note = provenanceNote([records, ai, imported, admin]) || '';
    expect(note.startsWith("Untagged primary papers come from the archive's records.")).toBe(true);
    expect(note).toContain('AI-found:');
    expect(note).toContain('Imported review:');
    expect(note).toContain('Added by admin:');
    // An imported paper is never described as AI-found.
    expect(provenanceNote([records, imported])).not.toContain('AI-found');
  });
});
