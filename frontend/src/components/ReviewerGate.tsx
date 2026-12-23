import React, { useCallback, useEffect, useState } from 'react';
import { Spinner } from './Loading';
import { Button, ButtonLink, Note } from './ui';
import {
  AuthConfig,
  consumeAuthFragment,
  devLogin,
  fetchAuthConfig,
  fetchMe,
  getToken,
  githubSignInUrl,
  ReviewApiError,
  setToken,
} from '../services/review';
import { signInReturnTo } from '../utils/reviewPage';

/**
 * The sign-in gate of the reviewer-only tabs (Primary paper review,
 * Benchmarks). Nothing inside is rendered, and so nothing is fetched, until
 * the API accepts the reviewer: a GitHub sign-in on its allowlist.
 */

/** The page's content width, as on the Paper Mapping and dataset pages. */
export const PAGE_CLASS = 'mx-auto max-w-[1440px] px-4 py-6 sm:px-6 lg:px-8';

type AuthState =
  | { kind: 'checking' }
  | { kind: 'signed_out'; config: AuthConfig | null; message?: string }
  | { kind: 'signed_in'; login: string };

function useReviewer() {
  const [state, setState] = useState<AuthState>({ kind: 'checking' });

  const check = useCallback(async (message?: string) => {
    let config: AuthConfig | null = null;
    try {
      config = await fetchAuthConfig();
    } catch {
      config = null;
    }
    if (!getToken()) {
      setState({ kind: 'signed_out', config, message });
      return;
    }
    try {
      const me = await fetchMe();
      setState({ kind: 'signed_in', login: me.login });
    } catch (e) {
      const err = e as ReviewApiError;
      if (err.status === 401) setToken(null);
      setState({ kind: 'signed_out', config, message: err.status === 401 ? 'Your sign-in expired. Sign in again.' : err.message });
    }
  }, []);

  useEffect(() => {
    const result = consumeAuthFragment();
    let message: string | undefined;
    if (result.error === 'not_allowed') message = `GitHub user ${result.login || ''} is not on the reviewer list. Ask Nate to add you.`;
    else if (result.error) message = `GitHub sign-in did not finish (${result.error}). Try again.`;
    check(message);
  }, [check]);

  const signOut = useCallback(() => {
    setToken(null);
    check();
  }, [check]);

  const signInDev = useCallback(async () => {
    const r = await devLogin();
    setToken(r.auth_token);
    check();
  }, [check]);

  return { state, signOut, signInDev };
}

function SignInCard({
  tab,
  about,
  config,
  message,
  onDevLogin,
}: {
  tab: string;
  about: string;
  config: AuthConfig | null;
  message?: string;
  onDevLogin: () => void;
}) {
  return (
    <section className="mx-auto max-w-xl rounded-md border border-line bg-surface p-6 shadow-card">
      <h2 className="m-0 border-b-[3px] border-line-rule pb-2 text-[17px] font-bold text-ink">Reviewers only</h2>
      <p className="mt-3 text-sm leading-relaxed text-ink-2">{about} Sign in with a GitHub account on the reviewer list to see it.</p>
      {message ? <div className="mt-3 rounded-md border border-warn bg-warn-tint px-3 py-2 text-sm text-warn-ink">{message}</div> : null}
      <div className="mt-4 flex flex-wrap gap-2">
        {config?.github ? <ButtonLink href={githubSignInUrl(signInReturnTo(tab, window.location))}>Sign in with GitHub</ButtonLink> : null}
        {config?.dev_login ? (
          <Button variant="secondary" onClick={onDevLogin}>
            Sign in (local development)
          </Button>
        ) : null}
      </div>
      {config && !config.github && !config.dev_login ? <Note className="mt-3">Sign-in is not configured on this server.</Note> : null}
      {!config ? <Note className="mt-3">Could not reach the API.</Note> : null}
    </section>
  );
}

export function ReviewerGate({
  tab,
  about,
  children,
}: {
  /** The `?tab=` value of the tab being gated. */
  tab: string;
  /** One sentence on what the tab is, shown on the sign-in card. */
  about: string;
  children: (reviewer: { login: string; signOut: () => void }) => React.ReactNode;
}) {
  const { state, signOut, signInDev } = useReviewer();

  if (state.kind === 'checking') {
    return (
      <div className={PAGE_CLASS}>
        <div className="flex items-center gap-2 py-10 text-sm text-muted">
          <Spinner /> Checking sign-in…
        </div>
      </div>
    );
  }
  if (state.kind === 'signed_out') {
    return (
      <div className={PAGE_CLASS}>
        <SignInCard tab={tab} about={about} config={state.config} message={state.message} onDevLogin={() => signInDev().catch(() => undefined)} />
      </div>
    );
  }
  return <>{children({ login: state.login, signOut })}</>;
}
