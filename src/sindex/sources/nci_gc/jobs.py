from __future__ import annotations

import json
from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

import requests

from .constants import (
    ALL_STUDY_FIELDS,
    GRAPHQL_HEADERS,
    GRAPHQL_URL,
)
from .normalize import slim_nci_gc_record


def harvest_gc_studies_to_ndjson(
    save_folder: str | None = None,
    filename: str | None = None,
    batch_size: int = 1000,
) -> int:
    """
    Harvest all NCI General Commons Study nodes and write them to an NDJSON file.

    This function:
      1. Queries the General Commons GraphQL API in paginated batches.
      2. Writes one raw Study JSON record per line to an NDJSON file.

    Args:
        save_folder:
            Directory where the NDJSON file will be written. If None, writes
            to the current working directory.
        filename:
            Optional output filename. If None, defaults to:
                "nci_gc_studies_<YYYY-MM-DD>.ndjson"
        batch_size:
            Number of Study records to request per GraphQL page (max 10000).

    Returns:
        The number of Study records written to the NDJSON file.
    """
    # 1. Handle output path and dynamic naming
    folder_path = Path(save_folder) if save_folder else Path(".")
    folder_path.mkdir(parents=True, exist_ok=True)

    if filename is None:
        today_str = date.today().isoformat()
        filename = f"nci_gc_studies_{today_str}.ndjson"

    out_path = folder_path / filename

    query = f"""
    query getAllStudies($first: Int, $offset: Int) {{
      studies(first: $first, offset: $offset) {{
        {ALL_STUDY_FIELDS}
      }}
    }}
    """

    print("Harvesting NCI General Commons Study nodes...")

    written = 0
    offset = 0

    # 2. Paginate through GraphQL API and stream directly to NDJSON
    with out_path.open("w", encoding="utf-8") as f:
        while True:
            resp = requests.post(
                GRAPHQL_URL,
                headers=GRAPHQL_HEADERS,
                json={
                    "query": query,
                    "variables": {"first": batch_size, "offset": offset},
                },
                timeout=60,
            )
            resp.raise_for_status()
            body = resp.json()

            if "errors" in body:
                raise RuntimeError(f"GraphQL errors: {body['errors']}")

            batch = (body.get("data") or {}).get("studies") or []
            if not batch:
                break

            for study in batch:
                f.write(json.dumps(study, ensure_ascii=False) + "\n")
                written += 1

            print(f"Written {written} study records...", end="\r", flush=True)

            if len(batch) < batch_size:
                break
            offset += batch_size

    # 3. Print final summary
    print()
    print(f"\nDone. Wrote {written} entries to {out_path}")
    return written


def collapse_studies_by_phs(raw_studies: list[dict]) -> tuple[list[dict], int, int]:
    """
    Merge multiple raw Study nodes sharing the same phs_accession into one record.

    Returns:
        (merged_studies, umbrella_count, missing_phs_count)
    """
    grouped: dict[str, list[dict]] = defaultdict(list)
    missing_phs = 0

    for rec in raw_studies:
        acc = rec.get("phs_accession")
        if acc:
            grouped[acc].append(rec)
        else:
            missing_phs += 1

    merged_studies: list[dict] = []
    umbrella_count = 0

    for acc, records in grouped.items():
        if len(records) == 1:
            merged_studies.append(records[0])
            continue

        umbrella_count += 1
        merged: dict[str, Any] = {"phs_accession": acc, "sub_study_count": len(records)}
        for key in records[0].keys():
            if key == "phs_accession":
                continue
            values = list(
                dict.fromkeys(
                    r.get(key) for r in records if r.get(key) not in (None, "")
                )
            )
            if not values:
                merged[key] = None
            elif len(values) == 1:
                merged[key] = values[0]
            else:
                merged[key] = values

        merged_studies.append(merged)

    return merged_studies, umbrella_count, missing_phs


def collapse_gc_studies_to_ndjson(
    src_folder: str | Path,
    dst_folder: str | Path,
    overwrite: bool = False,
) -> dict:
    """
    Read raw NCI General Commons NDJSON files from `src_folder`, collapse records
    sharing the same `phs_accession`, and write the results to `dst_folder`.
    """
    src = Path(src_folder)
    dst = Path(dst_folder)
    dst.mkdir(parents=True, exist_ok=True)

    files = sorted(src.glob("*.ndjson"))

    studies_start = 0
    studies_end = 0
    umbrellas_merged = 0
    missing_phs = 0
    files_processed = 0

    for in_path in files:
        out_name = in_path.name.replace(".ndjson", "-collapsed.ndjson")
        out_path = dst / out_name

        if out_path.exists() and not overwrite:
            print(f"[SKIP] {out_path.name} already exists (overwrite=False)")
            continue

        raw_records: list[dict] = []
        with in_path.open("r", encoding="utf-8") as in_f:
            for line in in_f:
                line = line.strip()
                if line:
                    raw_records.append(json.loads(line))

        merged, umbrellas, missing = collapse_studies_by_phs(raw_records)

        with out_path.open("w", encoding="utf-8") as out_f:
            for rec in merged:
                out_f.write(json.dumps(rec, ensure_ascii=False) + "\n")

        studies_start += len(raw_records)
        studies_end += len(merged)
        umbrellas_merged += umbrellas
        missing_phs += missing
        files_processed += 1

    studies_collapsed = studies_start - studies_end - missing_phs

    summary = {
        "files_processed": files_processed,
        "studies_start": studies_start,
        "studies_collapsed": studies_collapsed,
        "umbrellas_merged": umbrellas_merged,
        "studies_end": studies_end,
        "missing_phs": missing_phs,
        "output_dir": str(dst.resolve()),
    }

    print(
        f"Summary ({files_processed} file(s)):\n"
        f"  Studies at start:   {studies_start:,}\n"
        f"  Studies collapsed:  {studies_collapsed:,} (across {umbrellas_merged:,} umbrella accession(s))\n"
        f"  Studies at end:     {studies_end:,}\n"
        f"  Output directory:   {summary['output_dir']}"
    )
    return summary


def batch_slim_nci_gc_records_to_ndjson(
    src_folder: str | Path,
    dst_folder: str | Path,
    overwrite: bool = False,
) -> dict:
    """
    Read collapsed NCI General Commons NDJSON files from `src_folder`,
    normalize each record with `slim_nci_gc_record`, and write `*-slim.ndjson`
    files to `dst_folder`.
    """
    src = Path(src_folder)
    dst = Path(dst_folder)
    dst.mkdir(parents=True, exist_ok=True)

    files = sorted(src.glob("*.ndjson"))
    files_processed = 0
    records_read = 0
    records_written = 0

    for in_path in files:
        out_name = in_path.name.replace(".ndjson", "-slim.ndjson")
        out_path = dst / out_name

        if out_path.exists() and not overwrite:
            print(f"[SKIP] {out_path.name} already exists (overwrite=False)")
            continue

        with (
            in_path.open("r", encoding="utf-8") as in_f,
            out_path.open("w", encoding="utf-8") as out_f,
        ):
            for line in in_f:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                records_read += 1

                slim = slim_nci_gc_record(rec)
                out_f.write(json.dumps(slim, ensure_ascii=False) + "\n")
                records_written += 1

        files_processed += 1

    summary = {
        "files_processed": files_processed,
        "records_read": records_read,
        "records_written": records_written,
        "output_dir": str(dst.resolve()),
    }

    print(
        f"Summary ({files_processed} file(s)):\n"
        f"  Records read:     {records_read:,}\n"
        f"  Records written:  {records_written:,}\n"
        f"  Output directory: {summary['output_dir']}"
    )
    return summary
