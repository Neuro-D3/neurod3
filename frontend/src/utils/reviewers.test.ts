import { reviewerName } from './reviewers';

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
