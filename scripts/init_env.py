"""Create .env from .env.example with a random PostgreSQL password.

The password is generated locally with the `secrets` module and never printed.
An existing .env is never overwritten.

Usage (repository root):
    .\\.venv\\Scripts\\python.exe scripts\\init_env.py
"""

from __future__ import annotations

import secrets
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = REPO_ROOT / ".env.example"
TARGET = REPO_ROOT / ".env"
PLACEHOLDER = "POSTGRES_PASSWORD=change-me"


def main() -> int:
    if TARGET.exists():
        print(".env already exists - left unchanged.")
        return 0
    text = TEMPLATE.read_text(encoding="utf-8")
    if PLACEHOLDER not in text:
        print(f"Placeholder '{PLACEHOLDER}' not found in .env.example", file=sys.stderr)
        return 1
    password = secrets.token_urlsafe(24)
    TARGET.write_text(text.replace(PLACEHOLDER, f"POSTGRES_PASSWORD={password}"), encoding="utf-8")
    print(".env created with a random POSTGRES_PASSWORD (not shown). It is git-ignored.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
