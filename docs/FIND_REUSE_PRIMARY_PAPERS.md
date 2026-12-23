# How find_reuse picks primary papers, and what we can import

How Ben's pipeline ([catalystneuro/find_reuse](https://github.com/catalystneuro/find_reuse),
read at commit b36e033, December 2026) decides which paper is a DANDI
dataset's primary paper. That decision matters because every paper citing a
primary paper becomes a candidate reuse of the dataset: a wrong primary paper
pulls in hundreds of unrelated citing papers (as 000336 did here).

Summary: DANDI's own links come first; where there are none, an LLM names a
paper from memory; then a person reviews every LLM pick. The review rejected
70% of the picks. Only the reviewed list is safe to import.

## The four steps

### 1. DANDI's own links (`src/indirect_pipeline/dandi_primary_papers.py`)

Same idea as our `utils/paper_resolution.py`:

- `relatedResource` entries with relation `IsDescribedBy`, `IsPublishedIn`,
  `IsSupplementTo` or `Describes` (we added `Describes` in
  fix/dandi-preprint-primary).
- Failing that, DOIs found in the dataset's description.
- `config/primary_paper_overrides.json`: hand corrections per dataset
  (`replace` or `remove`, each with a reason), e.g. 000253 links the Siegle 2021
  Allen survey, which pulled in 54 papers about other Allen data.

### 2. Description DOIs are checked by an LLM (`src/indirect_pipeline/validate_description_dois.py`)

A DOI scraped from the description is kept only if a model says the
description presents it as the paper reporting this dataset. The model chooses
`describes`, `background` (cited for context, a method, or a paper that used
the data) or `unclear`; anything but `describes` is dropped. Ben notes two
background DOIs had added 835 wrong citing links before this check.

Results are cached in `.description_doi_cache/` (59 entries in the copy we
have, model `deepseek/deepseek-v4-flash-0731`).

**We have no such check**: our resolver keeps every description DOI.

### 3. An LLM names a paper for datasets with no link (`src/direct_pipeline/find_missing_papers.py`)

For every DANDI dataset that holds data and has no paper from step 1:

1. **Input**: the dataset name, the first 2,000 characters of the description,
   up to 15 contributor names, and up to 5 `relatedResource` entries.
2. **Prompt**: "identify the most likely primary publication", looking for
   titles or authors in the text, "well-known datasets you recognize from the
   contributor names", and DOIs in the text. The model answers JSON: `found`,
   `doi`, `title`, `authors`, `journal`, `year`, `confidence` 1-10, `reasoning`.
3. **No search**: the model answers from what it remembers. Nothing is looked
   up before it answers.
4. **Kept** when `found` is true and `confidence` >= 6.
5. **DOI check**: the DOI must resolve in Crossref or OpenAlex. This checks
   only that the DOI exists, not that it is the paper the model named.
6. **DOI recovery**: if the DOI does not resolve, the model's title is searched
   in Europe PMC, then OpenAlex, then Crossref, and the first hit with a DOI is
   taken. Only the Crossref search checks that the titles overlap.
7. **Cache**: `.missing_paper_cache.json`, re-asked only when the dataset's
   draft changes.

`src/direct_pipeline/merge_paper_sources.py` then adds each kept pick to the
corpus as `relation: llm_identified`, `source: llm`, with the model's
confidence and reasoning.

**Model**: not recorded in the outputs. The repo default was
`google/gemini-3-flash-preview` from March to May 2026 and is now
`deepseek/deepseek-v4-flash-0731` (`src/shared/llm_utils.py`), temperature
0.1, through OpenRouter.

### 4. A person reviews every LLM pick (`primary_paper_confirmation/`)

- `python -m src.review.build_primary_candidates` makes one card per dataset
  with every candidate paper: the LLM pick (with `name_matches`: whether the
  title the model gave is the title the DOI resolves to), and any paper the
  direct pathway classified `PRIMARY` (a paper naming the dataset ID as the
  authors' own deposit), with its quotes.
- `python -m src.review.run_primary_review`: a review page; the reviewer calls
  each paper `primary`, `not_primary` or `unsure`, and can add a paper by DOI.
  Saved in `confirmed_primary_papers.json` (checked into the repo).
- `scripts/rediscover_citing_papers.py` applies it: every `llm_identified`
  relation is removed, each paper called `primary` is added as
  `relation: confirmed`, and a dataset left with no paper is dropped.

## What the review found

163 datasets reviewed (repo state of 2026-10-26):

| Candidate | Called primary | Not primary | Unsure |
|---|---|---|---|
| LLM pick (159) | 38 | 112 | 9 |
| ...where the model's title matched the DOI's title (48) | 36 | 9 | 3 |
| ...where it did not (111) | 2 | 103 | 6 |
| Direct-pathway PRIMARY paper, not picked by the LLM (53) | 42 | 11 | 0 |

- 86 datasets ended with at least one confirmed primary paper (89 papers; 9 of
  them added by DOI by the reviewer).
- Most rejected picks are made-up DOIs: the model gave a plausible title, and
  the DOI resolved to a different paper. The DOI check in step 3 cannot catch
  this.
- When the LLM pick and the direct pathway agreed, 12 of 13 were confirmed.

## What this means for us

The results file we were given
(`dandi_reuse_results/output/all_dandiset_papers_refreshed.json`) still has the
raw `llm_identified` picks, so it is from before the review was applied.
Against staging (our tables on 2026-12-04):

| Ben's LLM-pick datasets with no primary paper on staging | Datasets | Ben's citing links on them |
|---|---|---|
| Review confirmed the LLM pick | 30 | 2,224 |
| Review confirmed a different paper | 42 | 1,350 (through the wrong paper) |
| Review confirmed no paper | 73 | 4,975 |

So importing the raw picks would bring in about 6,300 citing links through
papers Ben's own review rejected.

What we take instead: `primary_paper_confirmation/confirmed_primary_papers.json`,
the papers called `primary`. That is 89 papers on 86 datasets, 75 of which had
no primary paper on staging.

How it is wired in:

- `airflow/dags/utils/confirmed_primary_papers.py` holds those calls, pinned to
  find_reuse commit e9989ab (2026-10-26). `unsure` and `not_primary` calls are
  left out.
- The DANDI resolver adds them as primary papers with source
  `find_reuse_review` and relation `confirmed`, after DANDI's own links, so they
  can always be told apart and filtered.
- `deploy/gcp/staging/dandi-primary-fix.sh` maps only the dandisets missing one
  of these papers; the mapping run finds their citing papers, and re-running
  the classification import attaches Ben's judgements where they exist.

Open questions:

- Our own weekly search with a review page (below) will replace the
  checked-in list with a table of review calls (phase 2b).
- Whether to add a description-DOI check like step 2 to our resolver.

## Our weekly search (`primary_paper_search` DAG)

The same question, asked the other way round: search for real papers first,
then let the model choose among them, so it cannot invent a DOI. Code:
`airflow/dags/primary_paper_search.py` (DAG), `utils/primary_paper_search.py`
(search and choice), `utils/primary_paper_reviews.py` (tables).

For each real dataset whose metadata names no paper (`dataset_status =
'no_paper'`), Sundays 06:00 UTC, DANDI only by default (`archives` param):

1. **Candidates**, each recorded with how it was found (`found_by`):
   - `names_dataset_id`: Europe PMC full-text search for the dataset's URL or
     ID next to the archive's name;
   - `author_title_search`: OpenAlex search on the dataset title (a quoted paper
     title in it, if any), once per lead author, limited to 6 years before to 2
     years after the dataset was created;
   - `llm_memory`: find_reuse's from-memory prompt. Kept only when the DOI
     resolves to the title the model gave; otherwise that title is searched,
     and dropped if not found.
2. Each candidate is looked up in OpenAlex (title, authors, year, venue,
   abstract); corrections, errata, retraction notices and peer-review items
   are dropped. They are recognised by OpenAlex's type or by a notice's own
   wording at the start of the title ("Author Correction:", "Correction to:",
   "Erratum", "Decision letter:"). A first word alone is never enough: real
   papers start with "Correction of motion artifacts" or "Decision-making".
3. The model (`openai/gpt-5.6-luna`, reasoning `medium`) sees the dataset and
   the candidates and returns a verdict per candidate (primary / related /
   unrelated), its choice (or none), a 1-10 confidence and a reason.

Nothing becomes a primary paper here. Each dataset gets a row in
`primary_paper_reviews` and its candidates in `primary_paper_candidates`, for a
person to call primary, not_primary or unsure. A paper called not_primary is
never proposed again for that dataset. find_reuse's 163 reviews and the
resolver's `EXCLUDED_PRIMARY_PAPERS` are loaded as calls on the first run.
Each known call is loaded once. A call a reviewer later changes or clears is
not put back by the next weekly run, and a cleared paper stays in the
dataset's list, uncalled, across searches. When a known call lands on a paper
the search had already found, the dataset's status follows it, as after a
call in the tab.

A dataset is searched again only if it changed in the archive, the last search
failed, or `PROMPT_VERSION` was bumped; never once confirmed.

"No papers found" (`no_candidates`) means every search answered and found
nothing. When Europe PMC or OpenAlex does not answer (timeouts, 429s or 5xx
until the retries run out, a dropped connection, an HTML error page, a
rejected key), or the model does not answer the from-memory question, the
dataset is saved as `error` ("Search failed", with the reason; `error_kind`
`lookup_failed` for the two services) and searched again on the next run, and
the model is not asked to choose from an incomplete list. A spent OpenAlex
quota (`quota_exhausted`) also fails the batch, because the next dataset
would hit it too. A 404 for one DOI, or a request the service refuses for
good (400, 410, 414, 422), is an answer: that paper is skipped and the search
goes on. Nothing gives up on a dataset whose search fails every week; it
stays under "Search failed" until someone looks at the reason.

A later search never undoes a person's review. The dataset's status follows the
calls on its papers: confirmed with a primary call, unsure with an unsure call,
and "no primary paper" stays as the reviewer left it. It goes back to waiting
only when the search finds a paper nobody has called. The reviewer's name, date
and note are kept either way.

### Benchmark against the manual review

The primary-paper benchmark (`airflow/dags/evals/primary_paper/`, DAG
`primary_paper_benchmark`, or `python -m evals.primary_paper`) runs the search
on the 163 reviewed datasets with the reviewers' calls hidden and nothing
excluded, and scores each dataset's pick. It takes a list of models and gives
each a confusion matrix, precision, recall and F1; all models choose among
the same search results. Runs are stored in `eval_runs` / `eval_results`;
the review tables are only read. See `airflow/dags/evals/README.md`. Runs
are shown on the site under Paper Mapping → "Benchmarks", behind the
reviewer sign-in.

A pick no reviewer has judged is "needs review": it counts neither as right
nor as wrong until a person judges it (a judgment is stored in
`eval_judgments`, or the call is made in the review tab), and precision is
reported with the range it can end in.

The run of 2026-12-23 (model `openai/gpt-5.6-luna`, 163 datasets, $0.41,
8 minutes at 8 at a time):

| | Right paper | Wrong paper | Needs review | Missed | Correctly none |
|---|---|---|---|---|---|
| Reviewers confirmed a paper (86) | 72 | 1 | 5 | 8 | |
| Reviewers confirmed none (77) | | 3 | 33 | | 41 |

- Precision 94.7% on the 76 judged picks (72 right, 4 wrong); between 63.2%
  and 96.5% once the 38 unjudged picks are judged. Recall 83.7% (72 of 86),
  F1 88.9%. No search failed.
- find_reuse's from-memory picks, for comparison, were confirmed on 38 of
  159 (24%).
- The 4 wrong picks (000050, 000362, 000950, 001440) are papers the reviewers
  rejected. The weekly search cannot propose them: it leaves out every
  rejected paper. The benchmark hides the rejections on purpose.
- Of the 14 datasets where the confirmed paper was not picked, the search
  never found it for 8 and found it without picking it for 6.
- The 5 unjudged picks on a dataset with a confirmed paper are mostly another
  version of that paper: the reviewers confirmed a preprint and the search
  picked the published article (001211, 001435), a conference abstract of
  the same work (001776) or a repository copy (001635). 000978 is a
  different paper.
- Linkage of the 72 right picks (a paper can have several): named the dataset
  ID 50, author + title search 50, model's memory 40. Of the 38 unjudged
  picks, 16 were named from the model's memory.
- Confidence does not separate right from wrong: 93 of the 114 picks are
  rated 10, including 3 of the 4 wrong ones. Every proposal needs a person.
- The model's answers differ between runs: against the run of 2026-12-14 the
  pick changed on 9 of the 163 datasets, and every headline score stayed the
  same. A gap of a point or two between two models means nothing.

## Reviewing the proposals (Paper Mapping → "Primary paper review")

The review tab is a sub-tab of the Paper Mapping dashboard
(`/paper-mapping?tab=review`). All of it sits behind GitHub sign-in: nothing
is shown or fetched until the API accepts the reviewer.

- **List:** datasets by status, with the model's pick, its confidence and how
  the pick was found (the linkage). The statuses: AI pick (the model chose a
  paper, nobody has called it), AI picked none (it found papers and chose
  none), reviewer unsure, no papers found, confirmed, no primary paper and
  search failed. "Needs review" adds up the first three. "Not primary
  papers" lists instead every dataset with a paper someone called not
  primary, whatever the dataset's status: the paper, who called it and when,
  and whether it has been removed from the dataset page.
- **Detail:** the dataset (people, date, description, DANDI link), the model's
  reasoning, and every candidate with its title, authors, venue, DOI link,
  linkage and the evidence behind it, the model's verdict and note, and the
  abstract.
- **Calls:** Primary (blue) / Not primary (red) / Unsure (amber) per paper,
  with an optional note; clicking a call again clears it. "Add as primary"
  takes a DOI the search missed. "None of these" calls every uncalled paper
  not primary and closes the dataset as "no primary paper". It is refused
  while a paper is called primary or unsure, and names the papers still
  marked unsure: a dataset with an open question stays in the queue.
- **Dataset status from the calls:** any paper called primary → confirmed;
  else any unsure → unsure; every paper called not primary → no primary paper;
  otherwise it stays as the search left it.

### Sign-in

GitHub OAuth, run by the API (`api/auth.py`, no extra packages). After GitHub
sign-in the API checks the login against `REVIEW_ALLOWED_GITHUB_USERS` and
sends the browser back with a signed 12-hour session token in the URL
fragment; the frontend sends it as a bearer token. The allowlist is checked
on every request, so removing a login takes effect at once. Reviewer
endpoints: `/api/reviews/primary-papers/...` (`api/primary_paper_review.py`).

API settings: `GITHUB_CLIENT_ID`, `GITHUB_CLIENT_SECRET`, `AUTH_SECRET`,
`REVIEW_ALLOWED_GITHUB_USERS`, `API_PUBLIC_URL` (for the callback URL),
`FRONTEND_URL`. Locally they come from `.env` (see `.env.example`);
`AUTH_DEV_LOGIN_USER` adds a no-GitHub sign-in for local work only.
`AUTH_SECRET` has no default: sign-in is off until it is set. On staging they
are Terraform variables; see "Review tab sign-in (GitHub)" in
`deploy/gcp/staging/DEPLOY.md`.

A GitHub OAuth app allows one callback URL, so local and staging each need
their own app. Callback: `<API_PUBLIC_URL>/api/auth/github/callback`.

### What the site says about where a paper came from

A mapped primary paper has one of four origins. The dataset page shows a chip
for the last three, and the Paper Mapping card counts each on its own line:

| Origin | How it is known | Chip |
|---|---|---|
| The archive's records | any other `doi_source` | none |
| Imported review | `doi_source` `find_reuse_review`: confirmed in find_reuse's review file | Imported review |
| Added by admin | `doi_source` `primary_paper_review`, and the candidate's `found_by` has none of our search's linkages: a DOI a reviewer typed in (`reviewer_added`), or a paper known only from find_reuse's review | Added by admin · reviewer |
| Found by our AI search | `doi_source` `primary_paper_review`, and `found_by` has `names_dataset_id`, `author_title_search` or `llm_memory` | AI-found |

Only the last is called AI-found. `doi_source` says a paper came through a
review, not how it was found, so the AI claim is decided from `found_by`
(API: `_primary_paper_origin` and `_attach_review_confirmations` in
`api/main.py`; frontend: `utils/paperProvenance.ts`). find_reuse's papers
carry no AI claim: of its 89 confirmed papers 38 were model picks, 42 came
from its direct pathway and 9 were added by DOI, and the file does not say
which is which.

On the card, a dataset (or a paper mapped to several datasets) with more than
one origin counts once, under the first of the four in the order above. So
"by AI" means our search found it and nothing else put it on the site. The
dataset page picks a paper's chip the same way when its versions (a preprint
and its published version) have different origins.

A paper that is still mapped but no longer called primary keeps its chip
until the next `primary_paper_apply` run takes it off; its tooltip says it is
leaving instead of who confirmed it.

### From a confirmation to citations (`primary_paper_apply` DAG)

The DANDI resolver (`utils/paper_resolution.py`) adds the papers a reviewer
called primary in the tab (doi_source `primary_paper_review`), next to
find_reuse's confirmed list. A not_primary or unsure call in the tab also
overrides that list: only a paper called primary is on the site. The
exclusion list still wins over both.

The daily mapping run only maps new datasets, so `primary_paper_apply`
(daily 07:00 UTC, paused at creation) finds confirmed datasets whose confirmed
paper is not in `dandi_paper_map` yet, runs `dandi_paper_mapping` on exactly
those, stamps `applied_at`, and then, with `classify` on, runs
`paper_reuse_classification` on the same datasets (`max_edges_per_run`, 500
by default).

What gets stamped:

- A dataset whose confirmed paper is now in the map, or whose paper the
  resolver refuses for good (the exclusion list), is stamped and not retried;
  confirming again retries it.
- A dataset whose paper is still missing, for example because DANDI's API
  failed during the mapping run, is left for the next daily run. After
  `MAX_APPLY_ATTEMPTS` (5) runs in a row it is stamped anyway and logged as an
  error; a new call on the dataset starts the count again.
- The stamp is the time the run chose its datasets, not the time it finished,
  so a paper confirmed while the run was mapping is applied by the next run.

### Taking a paper off the site again

A mapping run only adds papers, so the same DAG removes the ones the reviews
no longer confirm, before it maps (`remove_unconfirmed`;
`utils.primary_paper_reviews.papers_to_unmap` and `unmap_papers`):

- **Which papers:** rows of `dandi_paper_map` whose doi_source is
  `primary_paper_review` or `find_reuse_review`, on a dataset that has a
  review row, that the resolver would no longer return. For a paper confirmed
  in the tab that is any call other than primary, a cleared call included.
  For a paper from find_reuse's list it is a not_primary or unsure call;
  clearing the imported call changes nothing, because the list still confirms
  it. A paper the archive's own metadata names is never removed here.
- **What is deleted:** the mapping, its citation links and their reuse
  labels (the delete order of `utils/dandi_primary_fix.py`). The candidate
  row and its call stay, so the search never proposes the paper again.
- **The record:** one row per removal in `primary_paper_removals`: the paper,
  the call, who made it and when, when it was removed and by which run, and
  how many citation links and labels went with it. The review tab shows
  "Removed from the dataset page" on the paper.
- **The dataset:** left with no paper, it goes back to unmapped (`papers`
  NULL) and the mapping run that follows settles it as having none. Confirming
  the paper again maps it again, and its citations are fetched and classified
  afresh.
- A paper confirmed again between `select` and `remove_unconfirmed` is left
  alone.

DANDI only for now: the other archives' resolvers don't read the review
table.
