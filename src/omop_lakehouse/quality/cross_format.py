"""Cross-format reconciliation: the CDM built from the CSV release against the CDM built from the FHIR release.

Usage (Spark container):
    python3.11 -m omop_lakehouse.quality.cross_format

Both CDMs hold the same MIMIC-IV demo patients (cdm_mimic from the CSV files, cdm_mimic_fhir from the FHIR R4
files). Every row of every table is accounted for (config/quality/cross_format.yaml):
  1. identical: equal on every compared field, paired 1:1 as a multiset;
  2. explained pairs: equal on the anchor fields, and every field that differs is covered by a cause whose condition
     holds; a maximum 1:1 matching over the candidate pairs decides which rows pair;
  3. one-sided rows explained by a category condition (for example rows from a source table FHIR does not have);
  4. derived tables (eras, observation periods): a differing row is explained when its person (and concept) has an
     explained difference in an input table;
  5. unexplained: everything else. Any unexplained row makes the run FAIL.
Evidence (counts, cause ids, field names; no values): docs/evidence/reconcile_cdm_mimic_vs_cdm_mimic_fhir.md.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from functools import reduce
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from omop_lakehouse.common.paths import layer_path, repo_root
from omop_lakehouse.common.runlog import RunContext, utc_now
from omop_lakehouse.common.spark import get_spark

CONFIG = Path("config") / "quality" / "cross_format.yaml"
EVIDENCE = Path("docs") / "evidence" / "reconcile_cdm_mimic_vs_cdm_mimic_fhir.md"
SPECIAL_ORIGINS = {"source", "derived"}
SIDES = ("left", "right")
ALIAS = {"left": "l", "right": "r"}
MAX_CANDIDATES = 2_000_000      # candidate pairs are matched on the driver; a larger set means a config problem
Reader = Callable[[str, str], DataFrame]


# --- configuration -----------------------------------------------------------------------------------------------

def load_config(path: Path | None = None) -> dict[str, Any]:
    return yaml.safe_load((path or repo_root() / CONFIG).read_text(encoding="utf-8"))


def decision_ids(directory: Path) -> set[str]:
    """Decision ids declared in the mapping specs of a directory (decisions[].id)."""
    ids: set[str] = set()
    for spec in sorted(directory.glob("*.yaml")):
        for decision in yaml.safe_load(spec.read_text(encoding="utf-8")).get("decisions") or []:
            ids.add(decision["id"])
    return ids


def compared_fields(columns: Iterable[str], tc: dict[str, Any]) -> list[str]:
    skip = set(tc.get("not_compared") or {})
    if not tc.get("key_compared"):
        skip.add(tc["key"])
    return [c for c in columns if c not in skip]


def covered_fields(tc: dict[str, Any]) -> list[str]:
    return sorted({f for cause in tc.get("causes") or [] for f in cause["fields"]})


def validate(cfg: dict[str, Any], columns: dict[str, list[str]], decisions: set[str]) -> list[str]:
    """Problems in the config against the table columns and the known decision ids (empty list: valid)."""
    problems: list[str] = []
    seen: list[str] = []
    for table, tc in cfg["tables"].items():
        cols = columns.get(table)
        if cols is None:
            problems.append(f"{table}: no such table")
            continue
        if tc.get("key") not in cols:
            problems.append(f"{table}: key {tc.get('key')!r} is not a column")
        for f in tc.get("not_compared") or {}:
            if f not in cols:
                problems.append(f"{table}: not_compared field {f!r} is not a column")
        compared = set(compared_fields(cols, tc))
        ids = [c["id"] for c in tc.get("causes") or []] + [o["id"] for o in tc.get("one_sided") or []]
        for dup in sorted({i for i in ids if ids.count(i) > 1}):
            problems.append(f"{table}: id {dup!r} is used twice")
        for cause in tc.get("causes") or []:
            for f in cause["fields"]:
                if f not in compared:
                    problems.append(f"{table}.{cause['id']}: field {f!r} is not a compared column")
        if tc.get("causes") and not [c for c in compared if c not in covered_fields(tc)]:
            problems.append(f"{table}: every compared field is covered by a cause; at least one anchor is needed")
        for item in (tc.get("causes") or []) + (tc.get("one_sided") or []) + [tc]:
            origin = item.get("origin")
            if origin is not None and origin not in decisions | SPECIAL_ORIGINS:
                problems.append(f"{table}: origin {origin!r} is not a decision id, 'source' or 'derived'")
        for field_name, why in (tc.get("not_compared") or {}).items():
            if why.get("origin") not in decisions | SPECIAL_ORIGINS:
                problems.append(f"{table}.{field_name}: origin {why.get('origin')!r} is not a decision id")
        for o in tc.get("one_sided") or []:
            if o.get("side") not in SIDES:
                problems.append(f"{table}.{o['id']}: side must be left or right")
        derived = tc.get("derived_from")
        if derived:
            for source in derived["tables"]:
                if source not in seen:
                    problems.append(f"{table}: input table {source!r} must come earlier in the config")
                elif not set(derived["by"]) <= set(columns.get(source, [])):
                    problems.append(f"{table}: {derived['by']} are not all columns of {source}")
            if not set(derived["by"]) <= set(cols):
                problems.append(f"{table}: {derived['by']} are not all columns of the table")
        seen.append(table)
    return problems


def expand(expr: str, macros: dict[str, str]) -> str:
    """Expand name(arg, ...) for each macro; {x} and {y} are the first and second argument."""
    expr = " ".join(expr.split())
    for name, template in macros.items():
        def substitute(m: re.Match[str], template: str = template) -> str:
            out = template
            for placeholder, arg in zip(("{x}", "{y}"), (a.strip() for a in m.group(1).split(",")), strict=False):
                out = out.replace(placeholder, arg)
            return out
        expr = re.sub(rf"\b{re.escape(name)}\(([^()]*)\)", substitute, expr)
    return expr


# --- matching --------------------------------------------------------------------------------------------------

def match(candidates: Iterable[tuple[Any, Any, int]]) -> dict[Any, Any]:
    """Maximum 1:1 matching over candidate pairs (a, b, n_differing_fields); returns {a: b}.

    Deterministic: pairs forced because a row has one candidate left come first, then the free pair with the fewest
    differing fields; augmenting paths (Kuhn) then make the matching maximum, so no row stays unpaired because of the
    order in which rows were tried."""
    adj: dict[Any, list[tuple[int, Any]]] = defaultdict(list)
    for a, b, n in sorted(candidates, key=lambda c: (c[2], c[0], c[1])):
        adj[a].append((n, b))
    ma: dict[Any, Any] = {}
    mb: dict[Any, Any] = {}
    while True:
        free = [(a, n, b) for a, edges in adj.items() if a not in ma for n, b in edges if b not in mb]
        if not free:
            break
        da: dict[Any, int] = defaultdict(int)
        db: dict[Any, int] = defaultdict(int)
        for a, _, b in free:
            da[a] += 1
            db[b] += 1
        picked = False
        for a, b in sorted((a, b) for a, _, b in free if da[a] == 1 or db[b] == 1):
            if a not in ma and b not in mb:
                ma[a], mb[b] = b, a
                picked = True
        if not picked:
            # every pair that is the best (fewest differences, fewest alternatives) for both of its rows; the
            # overall best pair always qualifies, so each round pairs at least one row
            best_a: dict[Any, tuple] = {}
            best_b: dict[Any, tuple] = {}
            for a, n, b in free:
                k = (n, da[a] + db[b], a, b)
                best_a[a] = min(best_a.get(a, k), k)
                best_b[b] = min(best_b.get(b, k), k)
            for k in sorted(set(best_a.values()) & set(best_b.values())):
                ma[k[2]], mb[k[3]] = k[3], k[2]
    for start in sorted(a for a in adj if a not in ma):
        parent: dict[Any, Any] = {}
        seen: set[Any] = set()
        stack, end = [start], None
        while stack and end is None:
            a = stack.pop()
            for _, b in reversed(adj[a]):
                if b in seen:
                    continue
                seen.add(b)
                parent[b] = a
                if b not in mb:
                    end = b
                    break
                stack.append(mb[b])
        while end is not None:                   # flip the alternating path back to the start
            a = parent[end]
            previous = ma.get(a)
            ma[a], mb[end] = end, a
            end = previous if a != start else None
    return ma


# --- Spark ------------------------------------------------------------------------------------------------------

def same(a: Column, b: Column) -> Column:
    return a.eqNullSafe(b)


def holds(expr: str) -> Column:
    return F.coalesce(F.expr(expr), F.lit(False))


def moved_visits(left: DataFrame, right: DataFrame) -> DataFrame:
    """Visit ids whose start or concept differs between the two CDMs (or that exist in one only)."""
    lv = left.select("visit_occurrence_id", F.col("visit_start_datetime").alias("ls"),
                     F.col("visit_concept_id").alias("lc"))
    rv = right.select("visit_occurrence_id", F.col("visit_start_datetime").alias("rs"),
                      F.col("visit_concept_id").alias("rc"))
    return (lv.join(rv, "visit_occurrence_id", "full")
            .filter(~same(F.col("ls"), F.col("rs")) | ~same(F.col("lc"), F.col("rc")))
            .select("visit_occurrence_id").distinct())


def with_visit_context(df: DataFrame, visits: DataFrame, moved: DataFrame, alias: str) -> DataFrame:
    """Add <alias>_visit_start (start of the row's visit in its own CDM) and <alias>_visit_moved."""
    v = visits.select(F.col("visit_occurrence_id").alias("_ctx_vid"),
                      F.col("visit_start_datetime").alias(f"{alias}_visit_start"))
    m = moved.select(F.col("visit_occurrence_id").alias("_ctx_mid"), F.lit(True).alias("_ctx_moved"))
    out = (df.join(v, df["visit_occurrence_id"] == v["_ctx_vid"], "left")
           .join(m, df["visit_occurrence_id"] == m["_ctx_mid"], "left"))
    flag = F.when(F.col("visit_occurrence_id").isNull(), F.lit(None).cast("boolean")).otherwise(
        F.coalesce(F.col("_ctx_moved"), F.lit(False)))
    return out.withColumn(f"{alias}_visit_moved", flag).drop("_ctx_vid", "_ctx_mid", "_ctx_moved")


def identical_pairs(left: DataFrame, right: DataFrame, key: str, fields: list[str]) -> DataFrame:
    """1:1 pairs (_a, _b) of rows equal on every field: the n-th copy on one side pairs with the n-th on the other."""
    a = (left.select(F.col(key).alias("_a"), *fields)
         .withColumn("_rn", F.row_number().over(Window.partitionBy(*fields).orderBy("_a"))).alias("a"))
    b = (right.select(F.col(key).alias("_b"), *fields)
         .withColumn("_rn", F.row_number().over(Window.partitionBy(*fields).orderBy("_b"))).alias("b"))
    on = [same(F.col(f"a.{f}"), F.col(f"b.{f}")) for f in fields] + [F.col("a._rn") == F.col("b._rn")]
    return a.join(b, reduce(lambda x, y: x & y, on)).select("_a", "_b")


def drop_keys(df: DataFrame, key: str, keys: DataFrame, column: str) -> DataFrame:
    return df.join(keys.select(F.col(column).alias("_drop")), df[key] == F.col("_drop"), "left_anti")


def keep_keys(df: DataFrame, key: str, keys: DataFrame, column: str) -> DataFrame:
    return df.join(keys.select(F.col(column).alias("_keep")), df[key] == F.col("_keep"), "left_semi")


def candidates(left: DataFrame, right: DataFrame, tc: dict[str, Any], fields: list[str],
               macros: dict[str, str]) -> list[tuple[Any, Any, int, list[str]]]:
    """Pairs equal on the anchors whose every differing field is covered by a cause that holds."""
    causes = tc.get("causes") or []
    covered = covered_fields(tc)
    anchors = [f for f in fields if f not in covered]
    when = {c["id"]: expand(c["when"], macros) for c in causes}
    lt, rt = left.alias("l"), right.alias("r")

    def differs(f: str) -> Column:
        return ~same(F.col(f"l.{f}"), F.col(f"r.{f}"))

    joined = lt.join(rt, reduce(lambda x, y: x & y, [same(F.col(f"l.{f}"), F.col(f"r.{f}")) for f in anchors]))
    for f in covered:
        reasons = [holds(when[c["id"]]) for c in causes if f in c["fields"]]
        joined = joined.filter(~differs(f) | reduce(lambda x, y: x | y, reasons))
    used = F.filter(F.array(*[F.when(holds(when[c["id"]]) & reduce(lambda x, y: x | y, map(differs, c["fields"])),
                                     F.lit(c["id"])) for c in causes]), lambda x: x.isNotNull())
    n_diff = reduce(lambda x, y: x + y, [differs(f).cast("int") for f in covered])
    rows = (joined.select(F.col(f"l.{tc['key']}").alias("a"), F.col(f"r.{tc['key']}").alias("b"),
                          n_diff.alias("n"), used.alias("causes"))
            .limit(MAX_CANDIDATES + 1).collect())
    if len(rows) > MAX_CANDIDATES:
        raise RuntimeError(f"more than {MAX_CANDIDATES:,} candidate pairs: the anchors of this table are too weak")
    return [(row["a"], row["b"], row["n"], list(row["causes"])) for row in rows]


def difference_profile(left: DataFrame, right: DataFrame, fields: list[str]) -> list[tuple[str, int]]:
    """For unexplained left rows: the fewest compared fields that differ from any right row of the same person
    (field names and counts only), to show where a missing cause is."""
    if "person_id" not in fields:
        return []
    lt, rt = left.alias("l"), right.alias("r")
    others = [f for f in fields if f != "person_id"]
    names = F.array(*[F.when(~same(F.col(f"l.{f}"), F.col(f"r.{f}")), F.lit(f)) for f in others])
    diff = F.filter(names, lambda x: x.isNotNull())
    best = (lt.join(rt, F.col("l.person_id") == F.col("r.person_id"))
            .select(F.col("l._uid").alias("u"), diff.alias("d"))
            .withColumn("_k", F.size("d"))
            .withColumn("_rk", F.row_number().over(Window.partitionBy("u").orderBy("_k", F.array_join("d", " "))))
            .filter(F.col("_rk") == 1)
            .groupBy(F.array_join("d", " + ").alias("fields")).count().orderBy(F.desc("count")).limit(10))
    return [(row["fields"], row["count"]) for row in best.collect()]


def reconcile_table(spark: SparkSession, table: str, tc: dict[str, Any], frames: dict[str, DataFrame],
                    macros: dict[str, str], explained: dict[str, dict[str, DataFrame]],
                    context: dict[str, DataFrame] | None) -> tuple[dict[str, Any], dict[str, DataFrame]]:
    key = tc["key"]
    fields = compared_fields(frames["left"].columns, tc)
    sides = {}
    for side in SIDES:
        df = frames[side].withColumn("_uid", F.col(key))
        if context is not None and "visit_occurrence_id" in df.columns:
            df = with_visit_context(df, context[f"{side}_visits"], context["moved"], ALIAS[side])
        sides[side] = df.localCheckpoint()
    result: dict[str, Any] = {"table": table, "rows": {s: sides[s].count() for s in SIDES}, "fields": len(fields),
                              "causes": Counter(), "combinations": Counter(), "one_sided": {}, "derived": {},
                              "candidates": 0}
    pairs = identical_pairs(sides["left"], sides["right"], key, fields).localCheckpoint()
    result["identical"] = pairs.count()
    rest = {"left": drop_keys(sides["left"], key, pairs, "_a"), "right": drop_keys(sides["right"], key, pairs, "_b")}
    kept: dict[str, list[DataFrame]] = {"left": [], "right": []}
    if tc.get("causes"):
        found = candidates(rest["left"], rest["right"], tc, fields, macros)
        result["candidates"] = len(found)
        chosen = match((a, b, n) for a, b, n, _ in found)
        why = {(a, b): causes for a, b, _, causes in found}
        for a, b in chosen.items():
            result["combinations"][" + ".join(why[(a, b)])] += 1
            result["causes"].update(why[(a, b)])
        types = {s: sides[s].schema[key].dataType.simpleString() for s in SIDES}
        matched = spark.createDataFrame(sorted(chosen.items()), f"a {types['left']}, b {types['right']}")
        matched = matched.localCheckpoint()
        result["paired"] = len(chosen)
        for side, column in (("left", "a"), ("right", "b")):
            kept[side].append(keep_keys(rest[side], key, matched, column))
            rest[side] = drop_keys(rest[side], key, matched, column).localCheckpoint()
    else:
        result["paired"] = 0
    for o in tc.get("one_sided") or []:
        side = o["side"]
        alias = ALIAS[side]
        cond = holds(expand(o["when"], macros))
        hit = rest[side].alias(alias).filter(cond).localCheckpoint()
        result["one_sided"][o["id"]] = hit.count()
        kept[side].append(hit)
        rest[side] = rest[side].alias(alias).filter(~cond).localCheckpoint()
    derived = tc.get("derived_from")
    if derived:
        by = derived["by"]
        inputs = [explained[t][s].select(*by) for t in derived["tables"] for s in SIDES]
        keys = reduce(DataFrame.unionByName, inputs).distinct().localCheckpoint()
        for side in SIDES:
            on = reduce(lambda x, y: x & y, [same(rest[side][c], keys[c]) for c in by])
            result["derived"][side] = rest[side].join(keys, on, "left_semi").count()
            rest[side] = rest[side].join(keys, on, "left_anti").localCheckpoint()
    result["unexplained"] = {s: rest[s].count() for s in SIDES}
    if result["unexplained"]["left"] and result["unexplained"]["right"]:
        result["profile"] = difference_profile(rest["left"], rest["right"], fields)
    for side in SIDES:
        one_sided = sum(result["one_sided"][o["id"]] for o in tc.get("one_sided") or [] if o["side"] == side)
        accounted = (result["identical"] + result["paired"] + one_sided + result["derived"].get(side, 0)
                     + result["unexplained"][side])
        if accounted != result["rows"][side]:
            raise RuntimeError(f"{table}: {side} rows {result['rows'][side]} but {accounted} accounted for")
    empty = sides["left"].limit(0)
    out = {s: reduce(DataFrame.unionByName, [d.select(*frames[s].columns) for d in kept[s]] or
                     [empty.select(*frames[s].columns)]) for s in SIDES}
    return result, out


def lineage(schema: str, table: str) -> dict[str, Any]:
    path = layer_path("omop", schema, table) / "_lineage.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def parquet_reader(spark: SparkSession) -> Reader:
    return lambda schema, table: spark.read.parquet(str(layer_path("omop", schema, table)))


def run_reconcile(spark: SparkSession, cfg: dict[str, Any], read: Reader, *, decisions: set[str],
                  run: RunContext | None = None) -> tuple[dict[str, Any], RunContext]:
    run = run or RunContext("cross_format_reconcile")
    schemas = {s: cfg[s]["schema"] for s in SIDES}
    frames = {t: {s: read(schemas[s], t) for s in SIDES} for t in cfg["tables"]}
    with run.step("validate", left=schemas["left"], right=schemas["right"]) as record:
        problems = validate(cfg, {t: f["left"].columns for t, f in frames.items()}, decisions)
        for t, f in frames.items():
            if f["left"].columns != f["right"].columns:
                problems.append(f"{t}: the two CDMs have different columns")
        record["metrics"] = {"problems": problems}
        if problems:
            raise ValueError("cross-format config: " + "; ".join(problems))
    context = None
    if "visit_occurrence" in frames:
        visits = {s: frames["visit_occurrence"][s].select("visit_occurrence_id", "visit_start_datetime",
                                                           "visit_concept_id").localCheckpoint() for s in SIDES}
        context = {"left_visits": visits["left"], "right_visits": visits["right"],
                   "moved": moved_visits(visits["left"], visits["right"]).localCheckpoint()}
    explained: dict[str, dict[str, DataFrame]] = {}
    results = []
    for table, tc in cfg["tables"].items():
        with run.step(f"table_{table}") as record:
            result, explained[table] = reconcile_table(
                spark, table, tc, frames[table], cfg.get("macros") or {}, explained,
                None if table == "visit_occurrence" else context)
            record["metrics"] = {k: v for k, v in result.items() if k not in ("causes", "combinations")}
            record["metrics"]["causes"] = dict(result["causes"])
        results.append(result)
    unexplained = sum(r["unexplained"][s] for r in results for s in SIDES)
    return {"status": "PASS" if unexplained == 0 else "FAIL", "unexplained": unexplained, "tables": results,
            "schemas": schemas}, run


# --- evidence ---------------------------------------------------------------------------------------------------

def write_evidence(cfg: dict[str, Any], result: dict[str, Any], run: RunContext, *, config_text: str,
                   inputs: dict[str, dict[str, dict[str, Any]]], path: Path | None = None) -> Path:
    lab = {s: cfg[s]["label"] for s in SIDES}
    sch = result["schemas"]
    tables = {r["table"]: r for r in result["tables"]}
    lines = [
        f"# Cross-format reconciliation: `{sch['left']}` ({lab['left']}) vs `{sch['right']}` ({lab['right']})", "",
        f"Generated by `omop_lakehouse.quality.cross_format` at {utc_now()} (UTC), overwritten on every run. Counts, "
        "cause ids and field names only; no values.", "",
        "| Item | Value |", "| --- | --- |",
        f"| Status | **{result['status']}** ({result['unexplained']:,} unexplained rows in {len(tables)} tables) |",
        f"| Run id | `{run.run_id}` (manifest `data/_runs/{run.run_id}.manifest.json`) |",
        f"| Code | package SHA-256 `{run.code_sha256[:16]}`; git HEAD at run time "
        f"`{(run.git_commit or 'unknown')[:12]}` |",
        f"| Config | `{CONFIG.as_posix()}` SHA-256 `{hashlib.sha256(config_text.encode()).hexdigest()[:16]}` |",
        "| Method | identical rows paired as a multiset; the rest paired only when every differing field has a cause "
        "whose condition holds (maximum 1:1 matching); one-sided rows by category; derived tables by the explained "
        "rows of their inputs; anything else is unexplained |", "",
        "## Rows", "",
        f"| Table | {lab['left']} rows | {lab['right']} rows | Identical | Explained pairs | One-sided "
        f"{lab['left']} | One-sided {lab['right']} | Derived {lab['left']} | Derived {lab['right']} | Unexplained "
        f"{lab['left']} | Unexplained {lab['right']} |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for name, r in tables.items():
        tc = cfg["tables"][name]
        one = {s: sum(r["one_sided"][o["id"]] for o in tc.get("one_sided") or [] if o["side"] == s) for s in SIDES}
        lines.append(f"| {name} | {r['rows']['left']:,} | {r['rows']['right']:,} | {r['identical']:,} | "
                     f"{r['paired']:,} | {one['left']:,} | {one['right']:,} | {r['derived'].get('left', 0):,} | "
                     f"{r['derived'].get('right', 0):,} | {r['unexplained']['left']:,} | "
                     f"{r['unexplained']['right']:,} |")
    lines += ["", "## Causes of explained pairs", "",
              "A pair is counted once for every cause it carries (see the combinations below).", "",
              "| Table | Cause | Origin | Fields | Pairs | What differs |", "| --- | --- | --- | --- | ---: | --- |"]
    for name, r in tables.items():
        for c in cfg["tables"][name].get("causes") or []:
            lines.append(f"| {name} | `{c['id']}` | {c['origin']} | {', '.join(c['fields'])} | "
                         f"{r['causes'].get(c['id'], 0):,} | {' '.join(c['text'].split())} |")
    lines += ["", "## Cause combinations", "", "| Table | Causes of one pair | Pairs |", "| --- | --- | ---: |"]
    for name, r in tables.items():
        for combo, n in sorted(r["combinations"].items(), key=lambda kv: (-kv[1], kv[0])):
            lines.append(f"| {name} | {combo} | {n:,} |")
    lines += ["", "## One-sided rows", "", "| Table | Side | Category | Origin | Rows | Why |",
              "| --- | --- | --- | --- | ---: | --- |"]
    for name, r in tables.items():
        for o in cfg["tables"][name].get("one_sided") or []:
            lines.append(f"| {name} | {lab[o['side']]} only | `{o['id']}` | {o['origin']} | "
                         f"{r['one_sided'][o['id']]:,} | {' '.join(o['text'].split())} |")
    lines += ["", "## Derived tables", "", f"| Table | Input tables | By | {lab['left']} rows | {lab['right']} rows | "
              "Built from |", "| --- | --- | --- | ---: | ---: | --- |"]
    for name, r in tables.items():
        tc = cfg["tables"][name]
        if tc.get("derived_from"):
            d = tc["derived_from"]
            lines.append(f"| {name} | {', '.join(d['tables'])} | {', '.join(d['by'])} | "
                         f"{r['derived'].get('left', 0):,} | {r['derived'].get('right', 0):,} | {tc['text']} |")
    lines += ["", "## Fields not compared", "", "| Table | Field | Origin | Why |", "| --- | --- | --- | --- |"]
    for name, tc in cfg["tables"].items():
        if not tc.get("key_compared"):
            lines.append(f"| {name} | `{tc['key']}` | key | surrogate ID; each build numbers its own rows |")
        for f, why in (tc.get("not_compared") or {}).items():
            lines.append(f"| {name} | `{f}` | {why['origin']} | {why['why']} |")
    unexplained = [(n, r) for n, r in tables.items() if r.get("profile")]
    if unexplained:
        lines += ["", "## Unexplained rows: fields that differ from the nearest row of the same person", "",
                  "| Table | Fields | Rows |", "| --- | --- | ---: |"]
        lines += [f"| {n} | {fields or '(none)'} | {count:,} |"
                  for n, r in unexplained for fields, count in r["profile"]]
    lines += ["", "## Inputs", "", f"| Table | {lab['left']} build run | {lab['left']} fingerprint | "
              f"{lab['right']} build run | {lab['right']} fingerprint |", "| --- | --- | --- | --- | --- |"]
    for name in tables:
        a, b = inputs[name]["left"], inputs[name]["right"]
        lines.append(f"| {name} | `{a.get('run_id', 'n/a')}` | `{a.get('fingerprint', 'n/a')}` | "
                     f"`{b.get('run_id', 'n/a')}` | `{b.get('fingerprint', 'n/a')}` |")
    out = path or repo_root() / EVIDENCE
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines) + "\n")
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile the CSV-built CDM with the FHIR-built CDM.")
    parser.add_argument("--config", type=Path, default=None, help=f"default {CONFIG.as_posix()}")
    args = parser.parse_args(argv)
    config_path = args.config or repo_root() / CONFIG
    config_text = config_path.read_text(encoding="utf-8")
    cfg = yaml.safe_load(config_text)
    spark = get_spark("cross_format_reconcile")
    result, run = run_reconcile(spark, cfg, parquet_reader(spark),
                                decisions=decision_ids(repo_root() / cfg["decisions_from"]))
    for r in result["tables"]:
        u = r["unexplained"]
        verdict = "PASS" if not (u["left"] or u["right"]) else "FAIL"
        print(f"{verdict}  {r['table']:<22} identical {r['identical']:>7,}  explained pairs {r['paired']:>6,}  "
              f"unexplained {u['left']:,}/{u['right']:,}")
    inputs = {t: {s: lineage(result["schemas"][s], t) for s in SIDES} for t in cfg["tables"]}
    evidence = write_evidence(cfg, result, run, config_text=config_text, inputs=inputs)
    manifest = run.finish("succeeded" if result["status"] == "PASS" else "failed")
    print(f"\n{result['status']}: {result['unexplained']:,} unexplained rows. Evidence -> "
          f"{evidence.relative_to(repo_root()).as_posix()}; run manifest -> "
          f"{manifest.relative_to(repo_root()).as_posix()}")
    spark.stop()
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
