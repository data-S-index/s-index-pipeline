from __future__ import annotations

import json
from typing import Any

from .constants import STUDY_WEB_BASE_URL


def _as_list(val: Any) -> list[str]:
    """Normalize a string, JSON-encoded list string, or list into clean non-empty strings."""
    if not val:
        return []
    if isinstance(val, str):
        s = val.strip()
        if s.startswith("[") and s.endswith("]"):
            try:
                parsed = json.loads(s)
                if isinstance(parsed, list):
                    return [str(v).strip() for v in parsed if v not in (None, "")]
            except json.JSONDecodeError:
                pass
        return [s] if s else []
    if isinstance(val, list):
        out: list[str] = []
        for item in val:
            out.extend(_as_list(item))
        return out
    return [str(val).strip()]


def slim_nci_gc_record(metadata: dict) -> dict:
    """
    Produce a reduced NCI General Commons study record aligned with the
    S-index slim metadata schema.
    """
    out: dict[str, Any] = {"source": "nci_gc"}

    # Identifiers & URL
    phs = metadata.get("phs_accession")
    identifiers = []
    if phs:
        identifiers.append({"identifier": phs, "identifier_type": "phs_accession"})
        out["url"] = f"{STUDY_WEB_BASE_URL}/{phs}"

    for bioproj in _as_list(metadata.get("bioproject_accession")):
        identifiers.append(
            {"identifier": bioproj, "identifier_type": "bioproject_accession"}
        )

    if identifiers:
        out["identifiers"] = identifiers

    # Title
    titles = _as_list(metadata.get("study_name"))
    if titles:
        out["title"] = titles[0]

    # Subjects (study_data_types + organism_species, deduplicated)
    seen_subj = set()
    subjects = []
    for field in ("study_data_types", "organism_species"):
        for raw in _as_list(metadata.get(field)):
            for part in (
                p.strip() for p in raw.replace(";", ",").split(",") if p.strip()
            ):
                if part not in seen_subj:
                    seen_subj.add(part)
                    subjects.append(part)
    if subjects:
        out["subjects"] = subjects

    # Description
    descriptions = _as_list(metadata.get("study_description")) or _as_list(
        metadata.get("short_description")
    )
    if descriptions:
        out["description"] = descriptions[0]

    # Version
    versions = _as_list(metadata.get("study_version"))
    if versions:
        out["version"] = versions[0]

    # Publisher
    out["publisher"] = "NCI General Commons"
    out["publisher_id"] = "nci_gc"

    # Rights (access level)
    seen_rights = set()
    rights_slim = []
    for field in ("data_access_level", "study_access"):
        for val in _as_list(metadata.get(field)):
            if val not in seen_rights:
                seen_rights.add(val)
                rights_slim.append({"rights": val})
    if rights_slim:
        out["rights"] = rights_slim

    # Creators (PI + Co-PIs, deduplicated)
    seen_names = set()
    creators = []
    for field in ("primary_investigator_name", "co_investigator_name"):
        for raw_name in _as_list(metadata.get(field)):
            for name in (n.strip() for n in raw_name.split(";") if n.strip()):
                if name not in seen_names:
                    seen_names.add(name)
                    creators.append({"name": name, "name_type": "Personal"})
    if creators:
        out["creators"] = creators

    return out
