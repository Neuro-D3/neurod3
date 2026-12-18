/**
 * Who made a review call, for display. Calls imported from find_reuse's
 * review are Ben Dichter's (the stored value keeps the source and commit,
 * shown as a tooltip); calls made in the review tab are GitHub logins.
 */
export interface ReviewerName {
  name: string;
  /** GitHub profile, when the name is a GitHub login. */
  url: string | null;
  /** Where the call came from, when the name alone doesn't say. */
  detail: string | null;
}

const FIND_REUSE_REVIEWER = 'bendichter';

/** Whether a stored reviewer value is find_reuse's imported review, not a login from the review tab. */
export function isImportedReviewer(value?: string | null): boolean {
  return (value || '').trim().startsWith('find_reuse review');
}

export function reviewerName(value?: string | null): ReviewerName | null {
  const v = (value || '').trim();
  if (!v) return null;
  if (isImportedReviewer(v)) {
    return { name: FIND_REUSE_REVIEWER, url: `https://github.com/${FIND_REUSE_REVIEWER}`, detail: `Called in ${v}` };
  }
  if (v.startsWith('D3 exclusion list')) {
    return { name: 'D3 exclusion list', url: null, detail: v };
  }
  // GitHub logins: letters, digits and single hyphens.
  const isLogin = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,38})$/.test(v);
  return { name: v, url: isLogin ? `https://github.com/${v}` : null, detail: null };
}
