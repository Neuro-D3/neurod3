import { isImportedReviewer, reviewerName } from './reviewers';

describe('reviewerName', () => {
  it("shows find_reuse's review as bendichter, keeping the source", () => {
    expect(reviewerName('find_reuse review (e9989ab)')).toEqual({
      name: 'bendichter',
      url: 'https://github.com/bendichter',
      detail: 'Called in find_reuse review (e9989ab)',
    });
  });

  it('links GitHub logins', () => {
    expect(reviewerName('NathanielRose')?.url).toBe('https://github.com/NathanielRose');
  });

  it('names the exclusion list without a link', () => {
    expect(reviewerName('D3 exclusion list (paper_resolution.EXCLUDED_PRIMARY_PAPERS)')?.url).toBeNull();
  });

  it('is null when nobody called it', () => {
    expect(reviewerName(null)).toBeNull();
  });
});

describe('isImportedReviewer', () => {
  it("is true only for find_reuse's imported review", () => {
    expect(isImportedReviewer('find_reuse review (e9989ab)')).toBe(true);
    expect(isImportedReviewer('  find_reuse review (abc1234) ')).toBe(true);
    expect(isImportedReviewer('NathanielRose')).toBe(false);
    expect(isImportedReviewer('D3 exclusion list (paper_resolution.EXCLUDED_PRIMARY_PAPERS)')).toBe(false);
    expect(isImportedReviewer(null)).toBe(false);
  });
});
