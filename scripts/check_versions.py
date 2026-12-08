"""Fail unless root and every workspace package share one version."""

from __future__ import annotations

import sys
import tomllib
from pathlib import Path

PROJECTS = (
    ".",
    "packages/umf-quality",
    "packages/umf-transform",
)


def versions(root: Path) -> dict[str, str]:
    """Read project name -> version across root and workspace packages."""
    found: dict[str, str] = {}
    for project in PROJECTS:
        metadata = tomllib.loads((root / project / "pyproject.toml").read_text(encoding="utf-8"))
        found[metadata["project"]["name"]] = metadata["project"]["version"]
    return found


def main() -> None:
    """Exit non-zero if versions diverge or fail to match an optional v-tag."""
    root = Path(__file__).resolve().parents[1]
    found = versions(root)
    unique = set(found.values())
    if len(unique) != 1:
        raise SystemExit(f"versions differ: {found}")
    (version,) = unique
    if len(sys.argv) > 1 and sys.argv[1] != "v" + version:
        raise SystemExit(f"tag {sys.argv[1]} does not match version {version}")
    print(version)


if __name__ == "__main__":
    main()
