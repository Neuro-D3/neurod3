# Evals

Benchmarks: how well a part of the pipeline does against answers a person
gave. One folder per benchmark. A benchmark never writes to the tables the
site reads.

| Benchmark | Folder | Airflow DAG | Scored against |
|---|---|---|---|
| Primary-paper search | `primary_paper/` | `primary_paper_benchmark` | The manual review of 163 DANDI datasets (find_reuse's review: 89 papers called primary, 123 not primary, 9 unsure) |
| Reuse classification | `reuse_classification/` | `reuse_classification_benchmark_test` | 648 paper-dataset pairs find_reuse's reviewers judged (451 reuse, 197 not) |

Both are started by hand; each run costs money.

Runs are shown on the site under Paper Mapping → **Benchmarks**
(`/paper-mapping?tab=benchmarks`), behind the same GitHub sign-in as the review
tab: each benchmark's runs, and for the primary-paper search a run's confusion
matrix, scores and every dataset's result. The tab only reads
(`api/benchmarks.py`); it cannot start a run.

## Primary-paper search

Runs the real search (`utils/primary_paper_search.py`) on the datasets of the
manual review with the reviewers' calls hidden, then scores each dataset's
pick.

```bash
# inside the Airflow container, from /opt/airflow/dags
python -m evals.primary_paper                              # the pipeline's own model
python -m evals.primary_paper --models vendor/a,vendor/b   # compare models
python -m evals.primary_paper --limit 10 --no-write        # a quick look, nothing stored
python -m evals.primary_paper --rescore                    # score stored runs again; no AI calls
```

or trigger `primary_paper_benchmark` in Airflow with a `models` list.

Each dataset lands in one cell of the confusion matrix:

| | Right paper | Wrong paper | Needs review | Missed | Correctly none |
|---|---|---|---|---|---|
| **Reviewers confirmed a paper** | picked it (TP) | picked a paper they rejected (FP and FN) | picked a paper nobody judged | picked none (FN) | |
| **Reviewers confirmed none** | | picked a paper they rejected (FP) | picked a paper nobody judged | | picked none (TN) |

- **Precision** = TP / (TP + FP): of the picks a person has judged, the share
  that are right. A pick nobody has judged is *needs review*: it counts for
  neither side until someone judges it, and the run reports the range
  precision can end in (`precision_min` to `precision_max`).
- **Recall** = TP / datasets with a confirmed paper.
- **F1** from those two.

The answer key (`primary_paper/answer_key.py`) is the review file, plus calls
made in the site's review tab, plus judgments made on benchmark picks
(`eval_judgments`). When a pick is judged, `--rescore` updates every stored
run; no search is run again. A judgment only scores the benchmark: it never
puts a paper on a dataset page.

Every model in a run chooses among the same search results (the searches that
do not involve a model run once per dataset), so the scores compare the models.
The same model still gives a different answer on about one dataset in nine
between runs, so a gap of a point or two between models means nothing.

## Storage

`store.py` holds the tables every benchmark shares:

| Table | One row per |
|---|---|
| `eval_runs` | run of one model: settings, cost, the metrics as JSON |
| `eval_results` | item in a run (a dataset here): the answer, its outcome, details as JSON |
| `eval_judgments` | a person's call on an answer the answer key did not cover |

The reuse-classification benchmark predates these and keeps its own tables
(`reuse_benchmark_runs`, `reuse_benchmark_results`).

## Adding a benchmark

1. Make a folder here with an `__init__.py` that names the benchmark.
2. Put the answer key and its scoring in plain modules with no Airflow import,
   so they can be unit-tested and run from the command line.
3. Store runs with `store.start_run` / `save_result` / `finish_run` under your
   benchmark's name.
4. If Airflow should start it, add one `*_dag.py` file. List every other
   module of the folder in `airflow/dags/.airflowignore`: Airflow reads
   everything under `dags/` that is not ignored.
5. Tests go in `test_*.py` in the same folder:
   `python -m pytest /opt/airflow/dags/evals`.
