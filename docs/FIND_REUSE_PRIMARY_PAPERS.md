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
   abstract); corrections, errata and peer-review items are dropped.
3. The model (`openai/gpt-5.6-luna`, reasoning `medium`) sees the dataset and
   the candidates and returns a verdict per candidate (primary / related /
   unrelated), its choice (or none), a 1-10 confidence and a reason.

Nothing becomes a primary paper here. Each dataset gets a row in
`primary_paper_reviews` and its candidates in `primary_paper_candidates`, for a
person to call primary, not_primary or unsure. A paper called not_primary is
never proposed again for that dataset. find_reuse's 163 reviews and the
resolver's `EXCLUDED_PRIMARY_PAPERS` are loaded as calls on the first run.

A dataset is searched again only if it changed in the archive, the last search
failed, or `PROMPT_VERSION` was bumped; never once confirmed.

### Scored against find_reuse's review (2026-12-14)

`python -m utils.primary_paper_eval` runs the search on the 163 reviewed
datasets (nothing excluded, nothing written) and compares the choice with the
reviewer's calls:

| Outcome | Datasets |
|---|---|
| Chose a paper the reviewer confirmed | 72 |
| Chose a different paper where the reviewer confirmed one | 5 |
| Chose a paper the reviewer rejected | 4 |
| Chose a paper the reviewer never saw (needs review) | 36 |
| Chose none where the reviewer confirmed one | 8 |
| Chose none where the reviewer confirmed none | 38 |

- On the 86 datasets with a confirmed paper, our choice matched it on 72
  (84%). find_reuse's from-memory picks were confirmed on 38 of 159 (24%).
- Of the 5 "different paper" cases, 3 picked another version of the confirmed
  paper (the published version of a confirmed preprint, or a repository copy),
  1 picked a conference abstract of the same work, and 1 (000978) picked a
  different paper.
- The confirmed paper was among our candidates for 78 of the 86.
- Linkage of the 72 matches (a paper can have several): named the dataset ID
  50, author + title search 49, model's memory 39.
- Confidence does not separate right from wrong: almost every choice is 9-10,
  including the 4 known-wrong ones. Every proposal needs a person.
- The model's answers can differ between runs on hard cases (000713 chose none
  in one run and Siegle 2021, the paper for 000021, in another).
- Cost $0.41 for the 163 datasets (about $0.0025 each); 21 minutes at 8 at a
  time.
