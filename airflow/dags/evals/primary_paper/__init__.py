"""
Primary-paper benchmark: the AI search for a dataset's primary paper
(utils/primary_paper_search.py), scored against the manual review.

    answer_key.py   the reviewers' calls the search is scored against
    scoring.py      one outcome per dataset, the confusion matrix, precision and recall
    runner.py       runs the search for one or more models and stores the result
    primary_paper_benchmark_dag.py   the same run, started from Airflow
"""

BENCHMARK = "primary_paper"
