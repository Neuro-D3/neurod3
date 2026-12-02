"""
Import a paper-text cache made elsewhere (e.g. Ben's run) into ours.

Both are paper-text-fetcher caches: one JSON file per DOI with `doi`, `text`,
`source`, `cached_at` and, in newer files, `has_full_text`. This copies the
full-text entries we lack into our cache (fetcher_cache_dir(): locally
airflow/output/paper_text_fetcher, on staging the GCS bucket mounted there):

- added:     we have no entry for the DOI
- replaced:  ours is metadata only (an abstract or a landing page)
- skipped:   ours already has full text (never overwritten), the imported
             entry is metadata only (the fetcher ignores those after 7 days
             anyway), macOS "._" files, unreadable files, entries without a DOI (or with
             one that is not a string)

Entries are written through the fetcher's own TextCache.put, so they get the
current file name and format, and each write is atomic. Re-running finds
nothing left to do. Lists by default; --apply writes.

The cache is data, not code: airflow/output/ is git-ignored and never
committed.

    cd /opt/airflow/dags && python -m utils.import_paper_cache /path/to/.paper_cache            # list
    cd /opt/airflow/dags && python -m utils.import_paper_cache /path/to/.paper_cache --apply    # import
"""

import argparse
import json
from collections import Counter
from pathlib import Path
from typing import Callable, Dict, List, Optional

from utils.paper_fulltext import fetcher_cache_dir

OUTCOMES = ("added", "replaced", "already_full", "metadata_only", "macos_junk", "unreadable", "no_doi", "write_failed")


def _entries(source: Path) -> List[Path]:
    """Every file directly in `source`, sorted (subfolders are not caches)."""
    return sorted(p for p in source.iterdir() if p.is_file())


def _is_full(entry: dict) -> bool:
    flag = entry.get("has_full_text")
    if flag is not None:
        return bool(flag)
    from paper_text_fetcher.validation import is_full_text

    return bool(is_full_text(entry.get("text"), entry.get("source", "")))


def import_cache(
    source: Path,
    target: Path,
    *,
    apply: bool = False,
    label: Optional[str] = None,
    report: Callable[[str], None] = print,
    step_percent: int = 5,
) -> Dict[str, int]:
    """
    Import `source` into `target`; returns a count per outcome (OUTCOMES).
    Without `apply`, counts what would happen and writes nothing. Reports
    progress as a percentage of `source`'s files every `step_percent`.
    """
    from paper_text_fetcher.cache import TextCache

    label = label or str(source)
    # No expiry when judging our entries: an old metadata entry is still
    # metadata, and an old full-text one must not be overwritten.
    cache = TextCache(target, enabled=True, metadata_ttl_days=None)
    files = _entries(source)
    total = len(files)
    counts: Counter = Counter({k: 0 for k in OUTCOMES})
    next_report = step_percent

    def progress(done: int) -> None:
        nonlocal next_report
        pct = 100 if total == 0 else done * 100 // total
        if pct < next_report and done != total:
            return
        while next_report <= pct:
            next_report += step_percent
        report(
            f"Iterated through {pct}% of {label} ({done:,} of {total:,} files): "
            f"{counts['added']:,} {'added' if apply else 'to add'}, "
            f"{counts['replaced']:,} {'replaced' if apply else 'to replace'}, "
            f"{counts['already_full']:,} already full text"
        )

    for done, path in enumerate(files, start=1):
        counts[_outcome(path, cache, apply)] += 1
        progress(done)
    if total == 0:
        progress(0)
    return dict(counts)


def _outcome(path: Path, cache, apply: bool) -> str:
    if path.name.startswith("._"):
        return "macos_junk"
    if path.suffix != ".json":
        return "unreadable"
    try:
        with open(path, "r", encoding="utf-8") as f:
            entry = json.load(f)
    except (OSError, ValueError):
        return "unreadable"
    if not isinstance(entry, dict) or not isinstance(entry.get("text"), str):
        return "unreadable"
    doi = entry.get("doi")
    doi = doi.strip().lower() if isinstance(doi, str) else ""
    if not doi:
        return "no_doi"
    if not _is_full(entry):
        return "metadata_only"

    # Read ours as the very last step before writing, so the window in which a
    # running DAG could store full text we then overwrite is one cache read
    # long. The cache has no compare-and-swap (and gcsfuse no hard links for a
    # no-clobber write), so the window cannot be closed; inside it the worst
    # case is the DAG's full text replaced by Ben's full text for the same DOI.
    ours = cache.get(doi)
    if ours is not None and ours[2]:
        return "already_full"
    outcome = "replaced" if ours is not None else "added"
    if apply and not cache.put(doi, entry["text"], entry.get("source") or "imported", True):
        return "write_failed"
    return outcome


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("source", type=Path, help="folder of the cache to import (its JSON files)")
    parser.add_argument("--target", type=Path, default=None, help="our cache folder (default: fetcher_cache_dir())")
    parser.add_argument("--apply", action="store_true", help="write (default: list only)")
    parser.add_argument("--label", default=None, help="name for the progress lines (default: the source path)")
    args = parser.parse_args(argv)

    if not args.source.is_dir():
        raise SystemExit(f"ERROR: {args.source} is not a folder")
    target = args.target or fetcher_cache_dir()
    print(f"{'Importing' if args.apply else 'Listing (no writes)'}: {args.source} -> {target}", flush=True)
    counts = import_cache(args.source, target, apply=args.apply, label=args.label,
                          report=lambda line: print(line, flush=True))
    print("result:", json.dumps(counts))
    if counts["write_failed"]:
        raise SystemExit(f"ERROR: {counts['write_failed']} write(s) failed; run again to retry them")
    if not args.apply:
        print("list only; run with --apply to import")


if __name__ == "__main__":
    main()
