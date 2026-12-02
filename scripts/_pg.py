"""Small helpers to run psql against the project PostgreSQL.

Default mode: `docker exec` into the `omop-postgres` container, so no PostgreSQL client or
password is needed on Windows. The repository's sql/ folder is mounted read-only at /sql.

Test / CI mode: if OMOP_PSQL_BIN and OMOP_PG_URI are set, a local psql binary is used instead
(the URI never appears in logs).
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTAINER = "omop-postgres"
IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


def read_env() -> dict[str, str]:
    values: dict[str, str] = {}
    env_file = REPO_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, _, value = line.partition("=")
                values[key.strip()] = value.strip()
    return values


def check_identifier(name: str) -> str:
    if not IDENTIFIER.match(name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return name


def _base_command() -> list[str]:
    local_bin, local_uri = os.environ.get("OMOP_PSQL_BIN"), os.environ.get("OMOP_PG_URI")
    if local_bin and local_uri:
        return [local_bin, local_uri]
    env = read_env()
    user = env.get("POSTGRES_USER", "omop_admin")
    database = env.get("POSTGRES_DB", "omop")
    return ["docker", "exec", "-i", CONTAINER, "psql", "-U", user, "-d", database]


def sql_path(path: Path) -> str:
    """Path of a repository SQL file as psql will see it."""
    rel = path.resolve().relative_to(REPO_ROOT / "sql").as_posix()
    if os.environ.get("OMOP_PSQL_BIN") and os.environ.get("OMOP_PG_URI"):
        return str(path.resolve())
    return f"/sql/{rel}"


def run_file(path: Path) -> subprocess.CompletedProcess[str]:
    """Run a SQL file in one transaction; stop at the first error."""
    command = _base_command() + ["-v", "ON_ERROR_STOP=1", "--single-transaction", "-q", "-f", sql_path(path)]
    return subprocess.run(command, capture_output=True, text=True, encoding="utf-8")


def run_sql(sql: str) -> subprocess.CompletedProcess:
    """Run SQL text sent on stdin in one transaction; stop at the first error (like run_file)."""
    command = _base_command() + ["-v", "ON_ERROR_STOP=1", "--single-transaction", "-q", "-f", "-"]
    return subprocess.run(command, input=sql, capture_output=True, text=True, encoding="utf-8")


def copy_stream(sql_before: str, data, sql_after: str = "") -> subprocess.CompletedProcess:
    """Run `sql_before` (ending with COPY ... FROM STDIN), stream `data` (a binary file object) as the
    COPY input, then `sql_after`, all in one transaction. Nothing is written to a temporary file."""
    command = _base_command() + ["-v", "ON_ERROR_STOP=1", "--single-transaction", "-q", "-f", "-"]
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as proc:
        try:
            proc.stdin.write(sql_before.encode("utf-8") + b"\n")
            newline, last = None, b"\n"
            for block in iter(lambda: data.read(1 << 20), b""):
                if newline is None and b"\n" in block:  # PostgreSQL rejects mixed line endings in COPY
                    newline = b"\r\n" if block[block.index(b"\n") - 1:block.index(b"\n")] == b"\r" else b"\n"
                proc.stdin.write(block)
                last = block[-1:]
            newline = newline or b"\n"
            # end-of-data marker on its own line, same line ending as the data, no blank line before it
            proc.stdin.write((b"" if last == b"\n" else newline) + b"\\." + newline
                             + sql_after.encode("utf-8") + b"\n")
            proc.stdin.close()
        except BrokenPipeError:
            pass  # psql stopped early (an error); its stderr says why
        stdout, stderr = proc.stdout.read(), proc.stderr.read()
        proc.wait()
    return subprocess.CompletedProcess(command, proc.returncode,
                                       stdout.decode("utf-8", "replace"), stderr.decode("utf-8", "replace"))


def query(sql: str) -> list[list[str]]:
    """Run one query; return rows as lists of strings (unaligned, tab-separated)."""
    command = _base_command() + ["-v", "ON_ERROR_STOP=1", "-At", "-F", "\t", "-c", sql]
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "psql failed")
    return [line.split("\t") for line in result.stdout.splitlines() if line]


def query_script(sql: str) -> list[list[str]]:
    """Like query(), but the SQL goes to psql on stdin, so it can be longer than a Windows command line.

    Quiet mode (-q): command tags such as SET are not printed, only query rows.
    NULL is returned as the string '\\N' so it cannot be confused with an empty string.
    """
    command = _base_command() + ["-v", "ON_ERROR_STOP=1", "-q", "-At", "-F", "\t", "-P", "null=\\N", "-f", "-"]
    result = subprocess.run(command, input=sql, capture_output=True, text=True, encoding="utf-8")
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "psql failed")
    return [line.split("\t") for line in result.stdout.splitlines() if line]
