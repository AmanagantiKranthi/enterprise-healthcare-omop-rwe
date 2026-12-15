"""Incremental processing demo on CMS DE-SynPUF claims (TASK 04 checkpoint 3, ADR-011).

`make` writes the deliveries of the incremental source `cms_inc_demo` and one full delivery of the reference source
`cms_inc_demo_ref`, from the claims of a fixed set of Sample 1 beneficiaries: the --persons DESYNPUF_IDs of the three
beneficiary files with the smallest SHA-256 (a spread sample: the carrier files A and B split the beneficiaries by
id, so the smallest ids alone have no rows in B). It reads the Sample 1 archives named in
config/lakehouse/bronze.yaml and writes under data/landing/ (git-ignored). Synthetic data (CMS DE-SynPUF).

    D001 2009-01-31  beneficiaries 2008; carrier claims A and B and drug events (whole: full-load tables); inpatient
                     and outpatient claims from 2008 (and the few with no 2009 or 2010 from date), minus held-back ones
    D002 2010-01-31  beneficiaries 2009; claims from 2009, some with a wrong thru date (one day late)
    D003 2011-01-31  beneficiaries 2010; claims from 2010
    D004 2011-02-10  replay: D002's inpatient claims again in reverse order (new bytes: merged as unchanged), and
                     D003's outpatient file byte for byte (Bronze skips it: already ingested)
    D005 2011-03-01  the corrections (the right thru dates) and the held-back 2008 claims (late-arriving)
    D006 2011-02-20  delivered last but extracted before D005: the corrected claims with another wrong thru date
                     (two days late): stale, not applied
    R001             the reference source: every table with the original rows, i.e. what the incremental source
                     must end up as

Which claims are held back or corrected is fixed by the SHA-256 of CLM_ID (one claim in --every). `--upto D003`
writes the first three deliveries only (stage 1); a later call adds the others and refuses if a delivery already
written differs. data/landing/cms_inc_demo/expected.json records, per delivery and table, the rows and the merge
outcome the incremental tables must report.

`check` compares what the pipeline did with expected.json: the Bronze ledger, the commit history of each incremental
Delta table (`_delta_log`: one commit per batch, with the counts in its metadata), the Silver snapshots, the Silver
fingerprints of both sources, and the CDM tables of both schemas (rows and fingerprint from each table's
`_lineage.json`; cdm_source holds the build time, so only its rows are compared). Evidence:
docs/evidence/incremental_demo_cms.md. Exit status 1 on any difference.

Usage (Spark container):
    python3.11 -m omop_lakehouse.quality.incremental_demo make --upto D003
    python3.11 -m omop_lakehouse.quality.incremental_demo make
    python3.11 -m omop_lakehouse.quality.incremental_demo check
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import shutil
import sys
import zipfile
from collections import Counter, defaultdict
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from omop_lakehouse.common import lake, snapshot
from omop_lakehouse.common.paths import repo_root
from omop_lakehouse.common.runlog import utc_now
from omop_lakehouse.ingestion import bronze

SOURCE, REFERENCE, SAMPLE = "cms_inc_demo", "cms_inc_demo_ref", "cms_desynpuf_sample1"
SCHEMA, REFERENCE_SCHEMA = "cdm_synpuf_inc", "cdm_synpuf_inc_ref"
INCREMENTAL = ("inpatient_claims", "outpatient_claims")
WHOLE = ("carrier_claims_a", "carrier_claims_b", "prescription_drug_events")
BENEFICIARY = {"D001": "beneficiary_summary_2008", "D002": "beneficiary_summary_2009",
               "D003": "beneficiary_summary_2010"}
EXTRACTED = {"D001": "2009-01-31T00:00:00Z", "D002": "2010-01-31T00:00:00Z", "D003": "2011-01-31T00:00:00Z",
             "D004": "2011-02-10T00:00:00Z", "D005": "2011-03-01T00:00:00Z", "D006": "2011-02-20T00:00:00Z"}
REFERENCE_DELIVERY, REFERENCE_EXTRACTED = "R001", "2011-03-01T00:00:00Z"
YEAR_DELIVERY = {"2009": "D002", "2010": "D003"}      # every other from-date year (2008, earlier, none): D001
CONTENT = {
    "D001": "2008 claims (and claims without a 2009/2010 from date) minus the held-back ones; beneficiaries 2008; "
            "carrier claims and drug events whole",
    "D002": "2009 claims, some with a wrong thru date (+1 day); beneficiaries 2009",
    "D003": "2010 claims; beneficiaries 2010",
    "D004": "replay: D002 inpatient claims in reverse order; D003 outpatient file byte for byte",
    "D005": "corrections (right thru dates) and the held-back 2008 claims",
    "D006": "extracted before D005, delivered after it: the corrected claims with another wrong thru date (+2 days)",
}
COUNTS = ("inserted", "corrected", "unchanged", "stale", "late_arriving", "quarantined")
TIME_ONLY = ("cdm_source",)             # holds the build time: rows compared, not the fingerprint
EVIDENCE = "incremental_demo_cms.md"


class DemoError(Exception):
    """The demo cannot be made or checked as asked."""


def landing(source: str) -> Path:
    return repo_root() / "data" / "landing" / source


def bucket(clm_id: str, every: int) -> int:
    return int(hashlib.sha256(clm_id.encode()).hexdigest()[:12], 16) % every


def shifted(value: str, days: int) -> str:
    """A yyyyMMdd date moved by some days."""
    moved = date(int(value[:4]), int(value[4:6]), int(value[6:8])) + timedelta(days=days)
    return moved.strftime("%Y%m%d")


def read_archive(path: Path) -> Iterator[list[str]]:
    """The rows (header first) of the one CSV in a Sample 1 archive."""
    with zipfile.ZipFile(path) as archive:
        names = [n for n in archive.namelist() if n.lower().endswith(".csv")]
        if len(names) != 1:
            raise DemoError(f"{path.name}: expected one CSV, found {names}")
        with archive.open(names[0]) as raw:
            yield from csv.reader(io.TextIOWrapper(raw, encoding="utf-8", newline=""))


def sample_archives() -> dict[str, Path]:
    cfg = bronze.load_config(SAMPLE)
    root = repo_root() / cfg["landing"]
    found = {f["table"]: root / f["archive"] for f in cfg["files"] if "archive" in f}
    needed = (*BENEFICIARY.values(), *INCREMENTAL, *WHOLE)
    missing = [t for t in needed if t not in found or not found[t].is_file()]
    if missing:
        raise DemoError(f"Sample 1 archives not found for {missing} under {cfg['landing']} (Bronze config of "
                        f"{SAMPLE})")
    return found


def column(header: list[str], name: str) -> int:
    upper = [h.strip().upper() for h in header]
    if name not in upper:
        raise DemoError(f"column {name} not in {header[:5]}...")
    return upper.index(name)


def csv_bytes(header: list[str], rows: list[list[str]]) -> bytes:
    text = io.StringIO()
    writer = csv.writer(text, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return text.getvalue().encode("utf-8")


def plan(persons: int, every: int) -> tuple[dict[str, dict[str, tuple[bytes, int]]], dict[str, Any]]:
    """Every delivery's files (table -> CSV bytes and rows) and the expected outcome."""
    archives = sample_archives()
    ids: set[str] = set()
    for table in BENEFICIARY.values():
        stream = read_archive(archives[table])
        p = column(next(stream), "DESYNPUF_ID")
        ids.update(r[p] for r in stream if r)
    chosen = set(sorted(ids, key=lambda i: hashlib.sha256(i.encode()).hexdigest())[:persons])
    if len(chosen) < persons:
        raise DemoError(f"only {len(chosen):,} beneficiaries in Sample 1, asked for {persons:,}")

    headers: dict[str, list[str]] = {}
    parts: dict[str, dict[str, list[list[str]]]] = defaultdict(lambda: defaultdict(list))
    reference: dict[str, list[list[str]]] = defaultdict(list)
    held: Counter[str] = Counter()
    corrected: Counter[str] = Counter()

    def chosen_rows(table: str) -> list[list[str]]:
        stream = read_archive(archives[table])
        headers[table] = next(stream)
        p = column(headers[table], "DESYNPUF_ID")
        reference[table] = [r for r in stream if r and r[p] in chosen]
        return reference[table]

    for delivery, table in BENEFICIARY.items():
        parts[delivery][table].extend(chosen_rows(table))
    for table in WHOLE:
        parts["D001"][table].extend(chosen_rows(table))
    empty = [t for t in (*BENEFICIARY.values(), *WHOLE) if not reference[t]]
    if empty:
        raise DemoError(f"no rows of the chosen beneficiaries in {empty}; use more --persons")
    for table in INCREMENTAL:
        claims = chosen_rows(table)
        c, f, t = (column(headers[table], n) for n in ("CLM_ID", "CLM_FROM_DT", "CLM_THRU_DT"))
        for r in claims:
            year = r[f][:4]
            if year == "2008" and bucket(r[c], every) == 0:
                parts["D005"][table].append(r)                       # held back: arrives late
                held[table] += 1
            elif year == "2009" and len(r[t]) == 8 and r[t].isdigit() and bucket(r[c], every) == 1:
                parts["D002"][table].append([*r[:t], shifted(r[t], 1), *r[t + 1:]])     # first, wrong
                parts["D005"][table].append(r)                                          # the correction
                parts["D006"][table].append([*r[:t], shifted(r[t], 2), *r[t + 1:]])     # an older extract
                corrected[table] += 1
            else:
                parts[YEAR_DELIVERY.get(year, "D001")][table].append(r)
        if not held[table] or not corrected[table]:
            raise DemoError(f"{table}: {held[table]} held-back and {corrected[table]} corrected claims; use more "
                            "--persons or a smaller --every")

    files: dict[str, dict[str, tuple[bytes, int]]] = {}
    for delivery in ("D001", "D002", "D003", "D005", "D006"):
        files[delivery] = {table: (csv_bytes(headers[table], rows), len(rows))
                           for table, rows in parts[delivery].items()}
    files["D004"] = {"inpatient_claims": (csv_bytes(headers["inpatient_claims"],
                                                    parts["D002"]["inpatient_claims"][::-1]),
                                          len(parts["D002"]["inpatient_claims"])),
                     "outpatient_claims": files["D003"]["outpatient_claims"]}
    files = {d: files[d] for d in EXTRACTED}
    empty = [f"{d}/{table}" for d, tables in files.items() for table, (_, rows) in tables.items() if not rows]
    if empty:
        raise DemoError(f"deliveries without rows: {empty} (Bronze refuses an empty delivery file); use more --persons")
    files[REFERENCE_DELIVERY] = {table: (csv_bytes(headers[table], rows), len(rows))
                                 for table, rows in reference.items()}

    def merge(delivery: str, table: str, rows: int) -> dict[str, int]:
        counts = dict.fromkeys(COUNTS, 0)
        if delivery == "D004":
            counts["unchanged"] = rows
        elif delivery == "D005":
            counts.update(inserted=held[table], late_arriving=held[table], corrected=corrected[table])
        elif delivery == "D006":
            counts["stale"] = rows
        else:
            counts["inserted"] = rows
        return counts

    deliveries: dict[str, Any] = {}
    for delivery, tables in files.items():
        if delivery == REFERENCE_DELIVERY:
            continue
        entry: dict[str, Any] = {"extracted_at": EXTRACTED[delivery], "content": CONTENT[delivery], "tables": {}}
        for table, (data, rows) in tables.items():
            x: dict[str, Any] = {"rows": rows, "sha256": hashlib.sha256(data).hexdigest(), "bronze": "ingested"}
            if delivery == "D004" and table == "outpatient_claims":
                x.update(bronze="skipped", same_as="D003")
            elif table in INCREMENTAL:
                x["merge"] = merge(delivery, table, rows)
            entry["tables"][table] = x
        deliveries[delivery] = entry
    expected = {"source": SOURCE, "reference": REFERENCE, "persons": persons, "every": every,
                "sample": SAMPLE, "deliveries": deliveries,
                "final_rows": {t: len(rows) for t, rows in reference.items()},
                "stage_1_rows": {t: sum(deliveries[d]["tables"][t]["rows"] for d in ("D001", "D002", "D003"))
                                 for t in INCREMENTAL},
                "held_back": dict(held), "corrected": dict(corrected)}
    return files, expected


def delivery_doc(delivery: str, extracted_at: str, tables: dict[str, tuple[bytes, int]]) -> dict[str, Any]:
    return {"delivery_id": delivery, "extracted_at": extracted_at,
            "files": [{"path": f"{table}.csv", "table": table, "rows": rows,
                       "sha256": hashlib.sha256(data).hexdigest()} for table, (data, rows) in tables.items()]}


def write_delivery(source: str, delivery: str, extracted_at: str, tables: dict[str, tuple[bytes, int]]) -> str:
    """Write a delivery (into a folder beside deliveries/, then renamed into it); 'written', or 'unchanged' when it
    is already there with the same files."""
    doc = delivery_doc(delivery, extracted_at, tables)
    target = landing(source) / "deliveries" / delivery
    if target.exists():
        existing = json.loads((target / bronze.DELIVERY_FILE).read_text(encoding="utf-8"))
        if existing != doc:
            raise DemoError(f"{source}/deliveries/{delivery} already exists with other files (start again from an "
                            f"empty data/landing/{source} and empty Bronze, Silver and CDM folders of the demo)")
        return "unchanged"
    incoming = landing(source) / "_incoming" / delivery
    if incoming.exists():                       # left by a call that stopped before the rename
        shutil.rmtree(incoming)
    incoming.mkdir(parents=True)
    for table, (data, _) in tables.items():
        (incoming / f"{table}.csv").write_bytes(data)
    (incoming / bronze.DELIVERY_FILE).write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    target.parent.mkdir(parents=True, exist_ok=True)
    os.replace(incoming, target)
    return "written"


def make(persons: int = 1000, every: int = 20, upto: str | None = None) -> dict[str, str]:
    if upto is not None and upto not in EXTRACTED:
        raise DemoError(f"--upto must be one of {list(EXTRACTED)}")
    files, expected = plan(persons, every)
    path = landing(SOURCE) / "expected.json"
    if path.exists() and json.loads(path.read_text(encoding="utf-8")) != expected:
        raise DemoError(f"{path.relative_to(repo_root())} was made with other options or other data")
    outcome = {}
    for delivery in EXTRACTED:
        outcome[delivery] = write_delivery(SOURCE, delivery, EXTRACTED[delivery], files[delivery])
        if delivery == upto:
            break
    outcome[REFERENCE_DELIVERY] = write_delivery(REFERENCE, REFERENCE_DELIVERY, REFERENCE_EXTRACTED,
                                                 files[REFERENCE_DELIVERY])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(expected, indent=2) + "\n", encoding="utf-8")
    return outcome


# ---------------------------------------------------------------------------------------------------- check


def delta_commits(source: str, table: str) -> list[dict[str, Any]]:
    """The commits of a Delta table from its transaction log (JSON commit files), oldest first."""
    from omop_lakehouse.silver import incremental

    log = Path(incremental.location("silver", source, table)) / "_delta_log"
    commits = []
    for path in sorted(log.glob("*.json")):
        for line in path.read_text(encoding="utf-8").splitlines():
            info = json.loads(line).get("commitInfo") if line.strip() else None
            if info is not None:
                commits.append({"version": int(path.stem), "operation": info.get("operation"),
                                "metadata": json.loads(info["userMetadata"]) if info.get("userMetadata") else {}})
    return commits


def snapshots(source: str) -> list[dict[str, Any]]:
    folder = Path(snapshot.directory(source))
    found = [json.loads(p.read_text(encoding="utf-8")) for p in folder.glob("*.json") if p.name != snapshot.CURRENT]
    return sorted(found, key=lambda m: m["created_at"])


def cdm_lineage(schema: str, table: str) -> dict[str, Any] | None:
    path = lake.published("omop", schema, table)
    if path is None or not lake.exists(lake.join(path, "_lineage.json")):
        return None
    info: dict[str, Any] = json.loads(lake.read_text(lake.join(path, "_lineage.json")))
    return info


def reread(spark: Any, manifest: dict[str, Any]) -> tuple[dict[str, int] | None, str]:
    """Read every table of a snapshot as it names them (Delta tables by time travel; snapshot.read checks rows and
    fingerprints): the incremental tables' rows, or None and why not."""
    try:
        frames, _, _ = snapshot.read(spark, SOURCE, tuple(manifest["tables"]), snapshot_id=manifest["snapshot_id"])
    except snapshot.SnapshotError as exc:
        problems = str(exc).split("cannot be used: ", 1)[-1].split("; ")
        more = f" (and {len(problems) - 1} more)" if len(problems) > 1 else ""
        return None, f"not readable: {problems[0]}{more}"
    return {t: frames[t].count() for t in INCREMENTAL if t in frames}, "readable"


def check(spark: Any = None) -> tuple[bool, dict[str, Any]]:
    """Every comparison, each with its outcome. With a Spark session, every Silver snapshot of the demo source is
    also read again as it was committed."""
    from omop_lakehouse.omop.claims_build import TABLES

    path = landing(SOURCE) / "expected.json"
    if not path.exists():
        raise DemoError(f"{path.relative_to(repo_root())} not found (run make first)")
    expected = json.loads(path.read_text(encoding="utf-8"))
    report: dict[str, Any] = {"expected": expected, "bronze": [], "merges": [], "snapshots": [], "silver": [],
                              "cdm": [], "inputs": []}
    ledger = bronze.read_ledger(SOURCE)
    entries = {(e.get("delivery_id"), e["table"]): e for e in ledger}

    for delivery, spec in expected["deliveries"].items():
        for table, x in spec["tables"].items():
            entry = entries.get((delivery, table))
            if x["bronze"] == "ingested":
                actual = f"batch `{entry['run_id']}`, {entry['rows']:,} rows" if entry else "not in the ledger"
                ok = entry is not None and entry["rows"] == x["rows"] and entry["sha256"] == x["sha256"]
                want = f"ingested, {x['rows']:,} rows"
            else:
                same = entries.get((x["same_as"], table))
                actual = ("not in the ledger; " if entry is None else "in the ledger; ") + (
                    f"{x['same_as']} has the same SHA-256" if same and same["sha256"] == x["sha256"] else
                    f"{x['same_as']} has another SHA-256")
                ok = entry is None and same is not None and same["sha256"] == x["sha256"]
                want = f"skipped (same file as {x['same_as']})"
            report["bronze"].append((delivery, table, want, actual, ok))

    for table in INCREMENTAL:
        commits = delta_commits(SOURCE, table)
        by_batch: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for c in commits:
            by_batch[c["metadata"].get("bronze_run_id", "")].append(c)
        batches = [e for e in ledger if e["table"] == table and e.get("delivery_id")]
        versions = []
        for e in batches:
            x = expected["deliveries"].get(e["delivery_id"], {}).get("tables", {}).get(table)
            found = by_batch.get(e["run_id"], [])
            counts = found[0]["metadata"].get("counts") if len(found) == 1 else None
            ok = x is not None and "merge" in x and counts == x["merge"]
            versions += [c["version"] for c in found]
            report["merges"].append((table, e["delivery_id"], e["run_id"], found, x["merge"] if x else None, ok))
        expected_batches = [d for d, s in expected["deliveries"].items()
                            if s["tables"].get(table, {}).get("bronze") == "ingested"]
        in_order = versions == sorted(versions) and len(commits) == len(versions) == len(expected_batches)
        report["merges"].append((table, "all", "-", commits, {"batches": expected_batches}, in_order and
                                 [e["delivery_id"] for e in batches] == expected_batches))

    current = snapshot.current(SOURCE)
    history = snapshots(SOURCE)
    for i, manifest in enumerate(history):
        named = {t: (manifest["tables"][t]["version"], manifest["tables"][t]["rows"])
                 for t in INCREMENTAL if t in manifest["tables"]}
        rows_wanted = (expected["stage_1_rows"] if i == 0 else expected["final_rows"] if i == len(history) - 1
                       else None)
        ok = rows_wanted is None or all(named.get(t, (None, None))[1] == rows_wanted[t] for t in INCREMENTAL)
        read_back = "not read (no Spark session)"
        if spark is not None:
            rows, read_back = reread(spark, manifest)
            ok = ok and rows is not None and all(rows[t] == named[t][1] for t in named)
        report["snapshots"].append({"snapshot_id": manifest["snapshot_id"], "created_at": manifest["created_at"],
                                    "tables": named, "expected": rows_wanted, "read_back": read_back, "ok": ok,
                                    "current": current is not None and
                                    manifest["snapshot_id"] == current["snapshot_id"]})
    ref = snapshot.current(REFERENCE)
    if current is None or ref is None:
        report["silver"].append({"table": "-", "ok": False, "note": f"no current Silver snapshot: {SOURCE} "
                                 f"{'ok' if current else 'none'}, {REFERENCE} {'ok' if ref else 'none'}"})
    else:
        for table, r in sorted(ref["tables"].items()):
            mine = current["tables"].get(table) or {}
            ok = (mine.get("rows"), mine.get("fingerprint")) == (r["rows"], r["fingerprint"]) and (
                r["rows"] == expected["final_rows"].get(table))
            kind = f"Delta, version {mine['version']}" if mine.get("format") == "delta" else "Parquet"
            report["silver"].append({"table": table, "kind": kind, "rows": mine.get("rows"),
                                     "fingerprint": mine.get("fingerprint"), "ref_rows": r["rows"],
                                     "ref_fingerprint": r["fingerprint"], "ok": ok})
        for table in INCREMENTAL:
            last = delta_commits(SOURCE, table)
            mine = current["tables"].get(table) or {}
            ok = mine.get("format") == "delta" and bool(last) and mine.get("version") == last[-1]["version"]
            report["silver"].append({"table": table, "ok": ok, "note": (
                f"the current snapshot names Delta version {mine.get('version')}; the table's last commit is "
                f"version {last[-1]['version'] if last else '-'}")})

    for name in TABLES:
        mine, theirs = cdm_lineage(SCHEMA, name), cdm_lineage(REFERENCE_SCHEMA, name)
        if mine is None or theirs is None:
            report["cdm"].append((name, mine, theirs, False))
            continue
        same_rows = mine["rows"] == theirs["rows"]
        ok = same_rows if name in TIME_ONLY else same_rows and mine["fingerprint"] == theirs["fingerprint"]
        report["cdm"].append((name, mine, theirs, ok))
    for schema, source, snap in ((SCHEMA, SOURCE, current), (REFERENCE_SCHEMA, REFERENCE, ref)):
        info = cdm_lineage(schema, "person")
        used = (info or {}).get("inputs", {}).get("silver_snapshot", {})
        snap_id = snap["snapshot_id"] if snap else None
        ok = snap_id is not None and used.get("snapshot_id") == snap_id and used.get("consistent") is True
        report["inputs"].append((schema, source, used.get("snapshot_id"), snap_id, ok))

    oks = [row["ok"] if isinstance(row, dict) else row[-1]
           for area in ("bronze", "merges", "snapshots", "silver", "cdm", "inputs") for row in report[area]]
    report["differences"] = oks.count(False)
    return report["differences"] == 0, report


def mark(ok: bool) -> str:
    return "ok" if ok else "**DIFFERENT**"


def counts_text(counts: dict[str, int] | None) -> str:
    if not counts:
        return "-"
    return ", ".join(f"{k.replace('_arriving', '')} {v:,}" for k, v in counts.items() if v) or "nothing"


def write_evidence(ok: bool, report: dict[str, Any]) -> Path:
    x = report["expected"]
    lines = [
        "# Incremental processing demo: CMS DE-SynPUF claims (TASK 04, ADR-011)", "",
        f"Generated by `omop_lakehouse.quality.incremental_demo check` at {utc_now()} (UTC), overwritten on every "
        "run. Counts and fingerprints only; the data stay local (git-ignored). Synthetic data (CMS DE-SynPUF "
        "Sample 1).", "",
        "| Item | Value |", "| --- | --- |",
        f"| Dataset | the claims of {x['persons']:,} Sample 1 beneficiaries (those with the smallest SHA-256 of "
        f"DESYNPUF_ID in the three beneficiary files); deliveries made by `incremental_demo make` (one claim in "
        f"{x['every']} held back or corrected, chosen by the SHA-256 of CLM_ID) |",
        f"| Incremental source | `{SOURCE}`: {', '.join(INCREMENTAL)} are Delta Lake tables merged by key "
        "(clm_id, segment), latest extract wins; the other tables are full loads |",
        f"| Reference | `{REFERENCE}`: one delivery with the original rows of every table (full loads) |",
        f"| CDM | `{SCHEMA}` from the current Silver snapshot of `{SOURCE}`, `{REFERENCE_SCHEMA}` from that of "
        f"`{REFERENCE}` (`claims_build --skip-database`) |",
        f"| Result | {'PASS' if ok else 'FAIL'}: {report['differences']} difference(s) from the expected outcome |",
        "", "## Deliveries", "",
        "| Delivery | Extracted at | Content | Files (rows) |", "| --- | --- | --- | --- |"]
    for d, s in x["deliveries"].items():
        files = "; ".join(f"{t} {v['rows']:,}" for t, v in s["tables"].items())
        lines.append(f"| {d} | {s['extracted_at']} | {s['content']} | {files} |")
    lines += ["", f"Held back (late) per table: {x['held_back']}; corrected per table: {x['corrected']}.", "",
              "## Bronze ledger", "", "| Delivery | Table | Expected | Ledger | Check |",
              "| --- | --- | --- | --- | --- |"]
    lines += [f"| {d} | {t} | {want} | {actual} | {mark(ok_)} |" for d, t, want, actual, ok_ in report["bronze"]]
    lines += ["", "## Merges: commit history of the incremental Delta tables", "",
              "Read from each table's `_delta_log`; the counts are those the merge recorded in the commit metadata.",
              "", "| Table | Delivery | Bronze batch | Delta version | Operation | Recorded | Expected | Check |",
              "| --- | --- | --- | --- | --- | --- | --- | --- |"]
    for table, d, run_id, found, want, ok_ in report["merges"]:
        if d == "all":
            lines.append(f"| {table} | all | - | {', '.join(str(c['version']) for c in found)} | - | "
                         f"{len(found)} commits | one per batch, in delivery order ({', '.join(want['batches'])}) | "
                         f"{mark(ok_)} |")
            continue
        version = ", ".join(str(c["version"]) for c in found) or "-"
        operation = ", ".join(c["operation"] for c in found) or "-"
        recorded = counts_text(found[0]["metadata"].get("counts")) if len(found) == 1 else f"{len(found)} commits"
        lines.append(f"| {table} | {d} | `{run_id}` | {version} | {operation} | {recorded} | {counts_text(want)} | "
                     f"{mark(ok_)} |")
    lines += ["", f"## Silver snapshots of `{SOURCE}`", "",
              "Every committed snapshot names the Delta version of each incremental table, which a CDM build reads "
              "by time travel. Each snapshot is read again here as committed (every table; rows and fingerprints "
              "checked): a full-load Parquet table keeps only its latest version, so an older snapshot stays "
              "readable only while later runs leave its Parquet tables alone (they ran with `--tables "
              f"{' '.join(INCREMENTAL)}`).", "",
              "| Snapshot | Created | " + " | ".join(f"{t} (version, rows)" for t in INCREMENTAL) +
              " | Expected rows | Read again | Current | Check |",
              "| --- | --- | " + " | ".join("---:" for _ in INCREMENTAL) + " | --- | --- | --- | --- |"]
    for s in report["snapshots"]:
        cells = " | ".join(f"{s['tables'][t][0]}, {s['tables'][t][1]:,}" if t in s["tables"] else "-"
                           for t in INCREMENTAL)
        want = ", ".join(f"{s['expected'][t]:,}" for t in INCREMENTAL) if s["expected"] else "-"
        lines.append(f"| `{s['snapshot_id']}` | {s['created_at']} | {cells} | {want} | {s['read_back']} | "
                     f"{'yes' if s['current'] else ''} | {mark(s['ok'])} |")
    lines += ["", f"## Silver: `{SOURCE}` against `{REFERENCE}`", "",
              "| Table | Rows | Fingerprint | Reference rows | Reference fingerprint | Check |",
              "| --- | ---: | --- | ---: | --- | --- |"]
    notes: list[str] = []
    for s in report["silver"]:
        if "note" in s:
            notes.append(f"- {s['table']}: {s['note']} ({mark(s['ok'])})")
            continue
        rows = "-" if s["rows"] is None else f"{s['rows']:,}"
        lines.append(f"| {s['table']} ({s['kind']}) | {rows} | `{s['fingerprint']}` | {s['ref_rows']:,} | "
                     f"`{s['ref_fingerprint']}` | {mark(s['ok'])} |")
    lines += ["", *notes]
    lines += ["", f"## OMOP CDM: `{SCHEMA}` against `{REFERENCE_SCHEMA}`", "",
              "| Table | Rows | Fingerprint | Reference rows | Reference fingerprint | Check |",
              "| --- | ---: | --- | ---: | --- | --- |"]
    for name, mine, ref, ok_ in report["cdm"]:
        if mine is None or ref is None:
            lines.append(f"| {name} | {'-' if mine is None else mine['rows']} | not built | "
                         f"{'-' if ref is None else ref['rows']} | - | {mark(ok_)} |")
            continue
        note = " (build time; rows only)" if name in TIME_ONLY else ""
        lines.append(f"| {name}{note} | {mine['rows']:,} | `{mine['fingerprint']}` | {ref['rows']:,} | "
                     f"`{ref['fingerprint']}` | {mark(ok_)} |")
    lines += ["", "| CDM schema | Silver source | Snapshot read by the build | Current snapshot | Check |",
              "| --- | --- | --- | --- | --- |"]
    lines += [f"| `{schema}` | `{source}` | `{used}` | `{cur}` | {mark(ok_)} |"
              for schema, source, used, cur, ok_ in report["inputs"]]
    shown = "Shown on this data" if ok else "Meant to show, but the checks above found differences"
    lines += ["", "## What this shows and what it does not", "",
              f"- {shown}: initial load, two incremental loads, a replay merged as unchanged and a re-sent "
              "file skipped by Bronze, corrections applied by MERGE, late-arriving claims inserted and counted, an "
              "older extract delivered last not applied (kept in `_superseded`), one Delta commit per batch, earlier "
              "Silver snapshots read again by time travel, and the final Silver and CDM equal to a full load of the "
              "original rows.",
              "- Failed runs and recovery, a snapshot mismatch and replays of a whole run are covered by the unit "
              "tests (`tests/unit/test_silver_incremental.py`), not by this demo.",
              "- Not shown: deletes (no CDC delete feed), an incremental CDM build (the CDM is rebuilt from the "
              "snapshot), S3/Glue (local storage only), and the Sample 1 scale (here a subset).", ""]
    path = repo_root() / "docs" / "evidence" / EVIDENCE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines), encoding="utf-8")
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)
    made = commands.add_parser("make", help="write the deliveries and expected.json")
    made.add_argument("--persons", type=int, default=1000)
    made.add_argument("--every", type=int, default=20, help="one claim in N is held back or corrected")
    made.add_argument("--upto", help="write the deliveries up to this one (e.g. D003)")
    commands.add_parser("check", help="compare the pipeline's results with expected.json")
    args = parser.parse_args(argv)
    try:
        if args.command == "make":
            for delivery, outcome in make(args.persons, args.every, args.upto).items():
                print(f"{delivery}: {outcome}")
            print(f"expected outcome: data/landing/{SOURCE}/expected.json")
            return 0
        from omop_lakehouse.common.spark import get_spark

        ok, report = check(get_spark("incremental_demo_check"))
    except DemoError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    path = write_evidence(ok, report)
    print(f"{'PASS' if ok else 'FAIL'}: {report['differences']} difference(s); evidence {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
