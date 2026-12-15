import { paperProvenance } from './paperProvenance';

describe('paperProvenance', () => {
  it('marks a review-tab confirmation as AI-found, with linkage, reviewer and day', () => {
    const p = paperProvenance('primary_paper_review', {
      reviewed_by: 'NathanielRose',
      reviewed_at: '2026-12-15T02:30:00+00:00',
      found_by: ['names_dataset_id', 'llm_memory'],
    });
    expect(p.aiFound).toBe(true);
    expect(p.text).toBe(
      "Found by our AI search (a paper naming the dataset ID, the model's memory), confirmed by NathanielRose on 15 Dec 2026",
    );
  });

  it('works without the confirmation details', () => {
    expect(paperProvenance('primary_paper_review', null)).toEqual({
      aiFound: true,
      text: 'Found by our AI search, confirmed by a reviewer',
    });
  });

  it('a DOI a reviewer typed in is not AI-found', () => {
    const p = paperProvenance('primary_paper_review', { reviewed_by: 'ben', found_by: ['reviewer_added'] });
    expect(p.aiFound).toBe(false);
    expect(p.text).toBe('Added by hand by ben');
  });

  it("marks find_reuse's reviewed picks as AI-found", () => {
    expect(paperProvenance('find_reuse_review').aiFound).toBe(true);
  });

  it('pipeline sources are not AI-found', () => {
    expect(paperProvenance('relatedResource')).toEqual({ aiFound: false, text: "Linked in the archive's record of the dataset" });
    expect(paperProvenance('description').aiFound).toBe(false);
    expect(paperProvenance(null).text).toBe("From the archive's own records");
  });
});
