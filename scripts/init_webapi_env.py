"""Create .env.webapi (git-ignored): the login of the WebAPI database role, with a random password.

WebAPI connects as the role `ohdsi_webapi`, never as the PostgreSQL superuser of `.env`. This file holds only that
role's login and is passed to the `ohdsi-webapi` container by `env_file`; `scripts/setup_webapi.py roles` creates the
role with the same password. The password is generated locally with the `secrets` module and never printed. An
existing .env.webapi is never overwritten.

Usage (repository root):
    .\\.venv\\Scripts\\python.exe scripts\\init_webapi_env.py
"""

from __future__ import annotations

import secrets
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
TARGET = REPO_ROOT / ".env.webapi"
ROLE = "ohdsi_webapi"


def database_name() -> str:
    env_file = REPO_ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            key, _, value = line.strip().partition("=")
            if key.strip() == "POSTGRES_DB" and value.strip():
                return value.strip()
    return "omop"


def render(password: str, database: str) -> str:
    url = f"jdbc:postgresql://omop-postgres:5432/{database}"
    return "\n".join([
        "# WebAPI database login (role ohdsi_webapi), from scripts/init_webapi_env.py. Git-ignored; never commit.",
        f"DATASOURCE_URL={url}",
        f"DATASOURCE_USERNAME={ROLE}",
        f"DATASOURCE_PASSWORD={password}",
        f"FLYWAY_DATASOURCE_URL={url}",
        f"FLYWAY_DATASOURCE_USERNAME={ROLE}",
        f"FLYWAY_DATASOURCE_PASSWORD={password}",
        "",
    ])


def main() -> int:
    if TARGET.exists():
        print(".env.webapi already exists - left unchanged.")
        return 0
    TARGET.write_text(render(secrets.token_urlsafe(24), database_name()), encoding="utf-8")
    print(".env.webapi created with a random password for role ohdsi_webapi (not shown). It is git-ignored.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
