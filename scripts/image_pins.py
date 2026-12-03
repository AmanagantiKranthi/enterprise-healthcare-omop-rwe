"""Pin container images by digest, and check the pins.

Usage (repository root, Windows host .venv, Docker Desktop running):
    .\\.venv\\Scripts\\python.exe scripts\\image_pins.py pin      # rewrite unpinned references as tag@sha256:digest
    .\\.venv\\Scripts\\python.exe scripts\\image_pins.py check    # gate + docs/evidence/image_pins.md

References: `image:` of every service in docker/compose.yaml that is not built locally, and every `FROM` in a
Dockerfile under docker/ (build stages referenced by name are skipped).

`pin` takes the digest of the image already on this machine (`docker image inspect`, RepoDigests), so the pin is
the image the project's evidence was produced with. Only an image that is not on this machine is resolved from
the registry (`docker buildx imagetools inspect`), and the output says so.

`check` (gate): every reference is pinned; every pinned service image is on this machine; every running container
of a pinned service uses exactly the pinned image. Base images may live only in the build cache. Locally built
images are listed with their image ID.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
COMPOSE = REPO_ROOT / "docker" / "compose.yaml"
EVIDENCE = REPO_ROOT / "docs" / "evidence" / "image_pins.md"
DIGEST = re.compile(r"@sha256:[0-9a-f]{64}$")
FROM_LINE = re.compile(r"^(FROM\s+)(?:--platform=\S+\s+)?(\S+)(.*)$", re.IGNORECASE)


def docker(*args: str) -> tuple[int, str]:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8")
    return result.returncode, (result.stdout if result.returncode == 0 else result.stderr).strip()


def references() -> list[dict]:
    """Every image reference: file, location, reference, kind."""
    refs = []
    services = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))["services"]
    for name, svc in services.items():
        if "image" in svc:
            refs.append({"file": COMPOSE, "where": f"service {name}", "ref": svc["image"],
                         "kind": "built" if "build" in svc else "pulled", "container": svc.get("container_name")})
    for dockerfile in sorted((REPO_ROOT / "docker").rglob("Dockerfile*")):
        stages = set()
        for line in dockerfile.read_text(encoding="utf-8").splitlines():
            m = FROM_LINE.match(line.strip())
            if not m:
                continue
            ref, rest = m.group(2), m.group(3)
            alias = re.search(r"\bAS\s+(\S+)", rest, re.IGNORECASE)
            if ref not in stages and ref.lower() != "scratch":
                refs.append({"file": dockerfile, "where": "FROM", "ref": ref, "kind": "pulled", "container": None})
            if alias:
                stages.add(alias.group(1))
    return refs


def repo_of(ref: str) -> str:
    name = ref.split("@")[0]
    last = name.rsplit("/", 1)[-1]
    if ":" in last:
        name = name[: len(name) - len(last)] + last.split(":")[0]
    for prefix in ("docker.io/library/", "docker.io/", "library/"):
        if name.startswith(prefix):
            name = name[len(prefix):]
    return name


def resolve(ref: str) -> tuple[str | None, str]:
    """(digest, source) for a tag: the local image first, the registry only if it is not on this machine."""
    code, out = docker("image", "inspect", "--format", "{{json .RepoDigests}}", ref)
    if code == 0:
        for entry in json.loads(out) or []:
            repo, _, digest = entry.partition("@")
            if repo_of(repo) == repo_of(ref) and digest.startswith("sha256:"):
                return digest, "image on this machine"
    code, out = docker("buildx", "imagetools", "inspect", ref, "--format", "{{json .Manifest}}")
    if code == 0:
        digest = json.loads(out).get("digest")
        if digest:
            return digest, "registry (image not on this machine)"
    return None, out.splitlines()[-1] if out else "not found"


def pin() -> int:
    failed = 0
    for r in references():
        if r["kind"] == "built":
            print(f"skip    {r['where']:<26} {r['ref']} (built locally from a Dockerfile)")
            continue
        if DIGEST.search(r["ref"]):
            print(f"pinned  {r['where']:<26} {r['ref']}")
            continue
        digest, source = resolve(r["ref"])
        if not digest:
            print(f"FAIL    {r['where']:<26} {r['ref']}: {source}")
            failed += 1
            continue
        new = f"{r['ref']}@{digest}"
        path: Path = r["file"]
        text = path.read_text(encoding="utf-8")
        if path == COMPOSE:
            old_line, new_line = f"image: {r['ref']}\n", f"image: {new}\n"
        else:
            line = next(x for x in text.splitlines() if FROM_LINE.match(x.strip()) and r["ref"] in x.split())
            old_line, new_line = line + "\n", line.replace(r["ref"], new, 1) + "\n"
        if text.count(old_line) != 1:
            print(f"FAIL    {r['where']:<26} {r['ref']}: reference not found exactly once in {path.name}")
            failed += 1
            continue
        path.write_text(text.replace(old_line, new_line), encoding="utf-8", newline="\n")
        print(f"PINNED  {r['where']:<26} {new}  ({source}) -> {path.relative_to(REPO_ROOT).as_posix()}")
    return 1 if failed else 0


def check() -> int:
    rows, ok_all = [], True
    for r in references():
        path = r["file"].relative_to(REPO_ROOT).as_posix()
        code, image_id = docker("image", "inspect", "--format", "{{.Id}}", r["ref"])
        local = image_id if code == 0 else None
        if r["kind"] == "built":
            rows.append((path, r["where"], r["ref"], "built locally", local or "not built", "-", "INFO"))
            continue
        pinned = bool(DIGEST.search(r["ref"]))
        running = "-"
        # A service image must be on this machine to run; a Dockerfile base image may live only in the build cache.
        is_service = r["where"].startswith("service")
        ok = pinned and (local is not None or not is_service)
        if r["container"]:
            code, used = docker("inspect", "--format", "{{.Image}}", r["container"])
            if code != 0:
                running = "container not found"
            else:
                running = "uses the pinned image" if used == local else f"uses another image ({used[:19]})"
                ok &= used == local
        ok_all &= ok
        missing = "not on this machine" if is_service else "not in the image list (build cache)"
        rows.append((path, r["where"], r["ref"], "yes" if pinned else "NO", local or missing, running,
                     "PASS" if ok else "FAIL"))
    _, server = docker("version", "--format", "{{.Server.Version}}")
    md = ["# Container image pins", "",
          f"Generated by `scripts/image_pins.py check` at {datetime.now(UTC).isoformat(timespec='seconds')} (UTC), "
          f"Docker Engine {server}. Overwritten on every run.", "",
          f"- Gate: **{'PASS' if ok_all else 'FAIL'}** (every pulled image pinned by digest; service images present "
          "on this machine; running containers use the pinned image)", "",
          "| File | Where | Reference | Pinned | Local image ID | Running container | Result |",
          "| --- | --- | --- | --- | --- | --- | --- |"]
    md += [f"| `{a}` | {b} | `{c}` | {d} | `{e}` | {f} | {g} |" for a, b, c, d, e, f, g in rows]
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    with EVIDENCE.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(md) + "\n")
    for _file, where, ref, _pinned, image_id, running, result in rows:
        print(f"{result:<5} {where:<26} {ref}\n      local {image_id}; running: {running}")
    print(f"\nGate: {'PASS' if ok_all else 'FAIL'}. Evidence -> {EVIDENCE.relative_to(REPO_ROOT).as_posix()}")
    return 0 if ok_all else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Pin container images by digest, and check the pins.")
    parser.add_argument("action", choices=["pin", "check"])
    args = parser.parse_args(argv)
    return pin() if args.action == "pin" else check()


if __name__ == "__main__":
    sys.exit(main())
