/**
 * Small rules of the primary-paper review page, kept apart from React so they
 * can be tested on their own.
 */

/**
 * The page to show for a list of `total` items. When the list shrank and the
 * current page no longer exists (the last review on it was just cleared), this
 * is the last page that does.
 */
export function clampPage(page: number, total: number, pageSize: number): number {
  const last = Math.max(0, Math.ceil(total / pageSize) - 1);
  return Math.min(Math.max(0, page), last);
}

/**
 * Whether a key pressed in a list row opens its review: Enter or Space, and
 * only with the row itself focused. A key pressed on a link inside the row
 * bubbles up to the row too; that one belongs to the link.
 */
export function rowKeyOpens(e: { key: string; target: unknown; currentTarget: unknown }): boolean {
  return e.target === e.currentTarget && (e.key === 'Enter' || e.key === ' ');
}

const FOCUSABLE = [
  'a[href]',
  'button:not([disabled])',
  'input:not([disabled]):not([type="hidden"])',
  'select:not([disabled])',
  'textarea:not([disabled])',
  'summary',
  '[tabindex]',
].join(', ');

const isShown = (el: HTMLElement) => el.getClientRects().length > 0;

/** What Tab can reach inside `container`, in order. */
export function tabStops(container: HTMLElement, shown: (el: HTMLElement) => boolean = isShown): HTMLElement[] {
  return Array.from(container.querySelectorAll<HTMLElement>(FOCUSABLE)).filter(
    (el) => el.tabIndex >= 0 && !el.hasAttribute('inert') && shown(el),
  );
}

/**
 * Keeps Tab inside an open dialog. Given where focus is and whether Shift is
 * held, returns the element to focus when the browser's own Tab would leave
 * `container`, and null when it would stay inside (the browser then moves
 * focus itself).
 */
export function tabWrapTarget(
  container: HTMLElement,
  active: Element | null,
  shift: boolean,
  shown: (el: HTMLElement) => boolean = isShown,
): HTMLElement | null {
  const stops = tabStops(container, shown);
  if (!stops.length) return container;
  const first = stops[0];
  const last = stops[stops.length - 1];
  if (!active || !container.contains(active)) return shift ? last : first;
  if (shift) return active === first || active === container ? last : null;
  return active === last ? first : null;
}

/** How a candidate paper was found: the "linkage". Shared by the review tab and the benchmarks tab. */
export const FOUND_BY_LABEL: Record<string, string> = {
  names_dataset_id: 'Names the dataset ID',
  author_title_search: 'Author + title search',
  llm_memory: "Model's memory",
  find_reuse_review: 'find_reuse review',
  exclusion_list: 'Exclusion list',
  reviewer_added: 'Added by a reviewer',
};

/**
 * Where GitHub sends a reviewer back after sign-in on a reviewer-only tab:
 * the page they are on when it is that tab (so an open dataset or run
 * survives the sign-in), else the tab itself.
 */
export function signInReturnTo(tab: string, location: { pathname: string; search: string }): string {
  const onThisTab = new URLSearchParams(location.search).get('tab') === tab;
  return onThisTab ? location.pathname + location.search : `/paper-mapping?tab=${tab}`;
}
