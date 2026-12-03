"""Check third-party custom mappings against the vocabulary release and write them as SOURCE_TO_CONCEPT_MAP rows.

Usage (repository root, Windows host .venv; PostgreSQL running with the `vocab` schema loaded):
    .\\.venv\\Scripts\\python.exe scripts\\custom_mappings.py --source mimic_iv_demo

Configuration: config/mappings/custom_mappings.yaml (files, SHA-256 pins, role and allowed domains of the targets,
reviewed exclusions).
For every mapping row (source vocabulary, source code, target concept id):
  1. the file must have its pinned SHA-256 (the copies are unmodified third-party files);
  2. the target must be a valid standard concept of this vocabulary release; if it is not, it is replaced by its
     valid standard 'Maps to' targets (remapped); with none, the row is dropped and the source code gets
     concept_id 0 in the ETL (dropped);
  3. a row listed under the file's `exclude` (source code + target, with the reviewer's reason) is left out; an
     exclusion that matches no row is a problem (the file or the review changed);
  4. the final target's domain must be one its role allows.

Outputs:
  config/mappings/<source>/source_to_concept_map.csv   OMOP CDM 5.4 SOURCE_TO_CONCEPT_MAP columns, committed;
                                                       the vocabulary snapshot copies it to Parquet for the ETL
  docs/evidence/custom_mappings_<source>.md            counts per file (no patient data is involved)
Gate: every file matches its pin, every exclusion matches a row, and every remaining target is a valid standard
concept of an allowed domain. A failed gate writes the evidence only; the SOURCE_TO_CONCEPT_MAP file is not touched.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import sys
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import _pg  # noqa: E402

REPO_ROOT = _pg.REPO_ROOT
CONFIG = REPO_ROOT / "config" / "mappings" / "custom_mappings.yaml"
VOCAB = "vocab"
STCM_COLUMNS = ["source_code", "source_concept_id", "source_vocabulary_id", "source_code_description",
                "target_concept_id", "target_vocabulary_id", "valid_start_date", "valid_end_date", "invalid_reason"]


def sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_file(folder: Path, spec: dict) -> list[dict]:
    path = folder / spec["file"]
    with path.open(encoding="utf-8", newline="") as handle:
        return [{"file": spec["file"], "source_vocabulary_id": r["source_vocabulary_id"],
                 "source_code": r["concept_code"], "description": r["concept_name"],
                 "target": int(r["target_concept_id"]), "relationship": r["relationship_id"],
                 "valid_start_date": r["valid_start_date"], "valid_end_date": r["valid_end_date"]}
                for r in csv.DictReader(handle)]


def concepts(ids: set[int]) -> dict[int, dict]:
    if not ids:
        return {}
    sql = (f"SELECT concept_id, domain_id, vocabulary_id, coalesce(standard_concept, ''), "
           f"coalesce(invalid_reason, '') FROM {VOCAB}.concept "
           f"WHERE concept_id IN ({', '.join(str(int(i)) for i in sorted(ids))});")
    return {int(c): {"domain": d, "vocabulary": v, "standard": s, "invalid": i}
            for c, d, v, s, i in _pg.query_script(sql)}


def maps_to(ids: set[int]) -> dict[int, list[int]]:
    if not ids:
        return {}
    sql = (f"SELECT r.concept_id_1, r.concept_id_2 FROM {VOCAB}.concept_relationship r "
           f"JOIN {VOCAB}.concept t ON t.concept_id = r.concept_id_2 "
           f"WHERE r.concept_id_1 IN ({', '.join(str(int(i)) for i in sorted(ids))}) "
           "AND r.relationship_id = 'Maps to' AND r.invalid_reason IS NULL "
           "AND t.standard_concept = 'S' AND t.invalid_reason IS NULL ORDER BY 1, 2;")
    found: dict[int, list[int]] = defaultdict(list)
    for source, target in _pg.query_script(sql):
        found[int(source)].append(int(target))
    return found


def usable(concept: dict | None) -> bool:
    return bool(concept) and concept["standard"] == "S" and not concept["invalid"]


def resolve(rows: list[dict], lookup: dict[int, dict], replacements: dict[int, list[int]]) -> list[dict]:
    """One result per (row, final target): status ok / remapped / dropped:<reason>."""
    out = []
    for row in rows:
        concept = lookup.get(row["target"])
        if usable(concept):
            out.append({**row, "final": row["target"], "status": "ok"})
        elif replacements.get(row["target"]):
            out += [{**row, "final": t, "status": "remapped"} for t in replacements[row["target"]]]
        else:
            reason = "not in vocabulary" if concept is None else (
                "invalid" if concept["invalid"] else "not standard") + ", no valid 'Maps to'"
            out.append({**row, "final": 0, "status": f"dropped: {reason}"})
    return out


def apply_exclusions(results: list[dict], files: list[dict]) -> tuple[list[dict], list[str]]:
    """Mark reviewed exclusions (final 0, status 'excluded: <reason>'); report exclusions that match no row."""
    wanted = {(f["file"], str(x["source_code"]), int(x["target_concept_id"])): x["reason"]
              for f in files for x in f.get("exclude") or []}
    used, out = set(), []
    for r in results:
        key = (r["file"], r["source_code"], r["target"])
        if key in wanted:
            used.add(key)
            out.append({**r, "final": 0, "status": f"excluded: {wanted[key]}"})
        else:
            out.append(r)
    stale = [f"{f}: {code} → {target} matches no row" for (f, code, target) in sorted(set(wanted) - used)]
    return out, stale


def write_stcm(results: list[dict], lookup: dict[int, dict], path: Path) -> int:
    rows = {}
    for r in results:
        if r["final"]:
            key = (r["source_vocabulary_id"], r["source_code"], r["final"])
            rows[key] = {"source_code": r["source_code"], "source_concept_id": 0,
                         "source_vocabulary_id": r["source_vocabulary_id"],
                         "source_code_description": r["description"][:255], "target_concept_id": r["final"],
                         "target_vocabulary_id": lookup[r["final"]]["vocabulary"],
                         "valid_start_date": r["valid_start_date"], "valid_end_date": r["valid_end_date"],
                         "invalid_reason": ""}
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=STCM_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows[k] for k in sorted(rows, key=lambda k: (k[0], k[1], k[2])))
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check custom mappings and write SOURCE_TO_CONCEPT_MAP rows.")
    parser.add_argument("--source", required=True)
    args = parser.parse_args(argv)
    cfg = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))["sources"].get(args.source)
    if not cfg:
        print(f"No custom mappings for {args.source!r} in {CONFIG.relative_to(REPO_ROOT).as_posix()}", file=sys.stderr)
        return 2
    folder = REPO_ROOT / cfg["folder"]
    pins = {f["file"]: (sha256_of(folder / f["file"]), f["sha256"]) for f in cfg["files"]}
    bad_pins = [f"{name}: sha256 {got[:16]}… expected {want[:16]}…" for name, (got, want) in pins.items()
                if got != want]
    rows = [r for f in cfg["files"] for r in read_file(folder, f)]
    lookup = concepts({r["target"] for r in rows})
    replacements = maps_to({r["target"] for r in rows if not usable(lookup.get(r["target"]))})
    lookup.update(concepts({t for ts in replacements.values() for t in ts} - lookup.keys()))
    results, stale = apply_exclusions(resolve(rows, lookup, replacements), cfg["files"])
    by_file = {f["file"]: f for f in cfg["files"]}
    outside = [r for r in results if r["final"] and lookup[r["final"]]["domain"] not in by_file[r["file"]]["domains"]]
    release = _pg.query(f"SELECT vocabulary_version FROM {VOCAB}.vocabulary WHERE vocabulary_id = 'None'")
    ok = not bad_pins and not outside and not stale
    output = REPO_ROOT / cfg["output"]
    written = write_stcm(results, lookup, output) if ok else 0

    md = [f"# Custom mappings: `{args.source}`", "",
          f"Generated by `scripts/custom_mappings.py` at {datetime.now(UTC).isoformat(timespec='seconds')} (UTC), "
          "overwritten on every run. Mapping files only (no patient data).", "",
          "| Item | Value |", "| --- | --- |",
          f"| Status | **{'PASS' if ok else 'FAIL'}** |",
          f"| Origin | {cfg['origin']['repository']} @ `{cfg['origin']['commit'][:12]}`, "
          f"`{cfg['origin']['folder']}/`, {cfg['origin']['license']} (copies in `{cfg['folder']}`) |",
          f"| Vocabulary | release `{release[0][0] if release else 'unknown'}` |",
          f"| Pins | {len(pins) - len(bad_pins)}/{len(pins)} files match their SHA-256 |",
          f"| Output | `{cfg['output']}`: "
          + (f"{written:,} SOURCE_TO_CONCEPT_MAP rows |" if ok else "not written (gate failed) |"), "",
          "| File | Role | Rows | Codes | Target valid standard | Remapped (rows → targets) | Dropped | "
          "Excluded by review | Final target domains |",
          "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |"]
    for spec in cfg["files"]:
        mine = [r for r in rows if r["file"] == spec["file"]]
        res = [r for r in results if r["file"] == spec["file"]]
        remapped_rows = len({(r["source_code"], r["target"]) for r in res if r["status"] == "remapped"})
        domains = Counter(lookup[r["final"]]["domain"] for r in res if r["final"])
        md.append(f"| `{spec['file']}` | {spec['role']} | {len(mine):,} | {len({r['source_code'] for r in mine}):,} "
                  f"| {sum(1 for r in res if r['status'] == 'ok'):,} "
                  f"| {remapped_rows:,} → {sum(1 for r in res if r['status'] == 'remapped'):,} "
                  f"| {sum(1 for r in res if r['status'].startswith('dropped')):,} "
                  f"| {sum(1 for r in res if r['status'].startswith('excluded')):,} "
                  f"| {', '.join(f'{d} {n:,}' for d, n in domains.most_common())} |")
    reasons = Counter(r["status"] for r in results if r["status"].startswith("dropped"))
    if reasons:
        md += ["", "Dropped rows by reason (their source codes get concept_id 0 in the ETL):", "",
               "| Reason | Rows |", "| --- | ---: |"] + [f"| {k} | {n:,} |" for k, n in reasons.most_common()]
    excluded = [r for r in results if r["status"].startswith("excluded")]
    if excluded:
        md += ["", "Excluded by review (their source codes get concept_id 0 in the ETL):", "",
               "| File | Source code | Target | Reason |", "| --- | --- | ---: | --- |"]
        md += [f"| `{r['file']}` | {r['source_code']} | {r['target']} | {r['status'][len('excluded: '):]} |"
               for r in excluded]
    if bad_pins or outside or stale:
        md += ["", "## Problems", ""] + [f"- pin: {p}" for p in bad_pins] + [f"- exclusion: {x}" for x in stale]
        md += [f"- domain: {r['file']} {r['source_code']} → {r['final']} ({lookup[r['final']]['domain']})"
               for r in outside[:50]]
    evidence = REPO_ROOT / "docs" / "evidence" / f"custom_mappings_{args.source}.md"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence.write_text("\n".join(md) + "\n", encoding="utf-8", newline="\n")

    for line in md[13:]:
        if line.startswith("| `"):
            print(line)
    for p in bad_pins:
        print(f"FAIL  pin {p}")
    for x in stale:
        print(f"FAIL  exclusion {x}")
    if outside:
        print(f"FAIL  {len(outside)} targets outside the allowed domains (see the evidence)")
    print(f"Excluded by review: {len(excluded)} rows")
    target = f"{written:,} SOURCE_TO_CONCEPT_MAP rows -> {cfg['output']}" if ok else f"{cfg['output']} not written"
    print(f"\n{'PASS' if ok else 'FAIL'}: {target}; evidence -> {evidence.relative_to(REPO_ROOT).as_posix()}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
