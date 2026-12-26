"""Stable filenames for logical model and table identifiers."""

from __future__ import annotations

import re

from umf_transform.sql_identifiers import check_identifier

_ENCODED_PREFIX = "_umf_"
_DEVICE_NAMES = re.compile(r"(?:con|prn|aux|nul|com[1-9]|lpt[1-9])")
_SAFE_NAME = re.compile(r"[a-z0-9_][a-z0-9_-]*")


def artifact_stem(name: str) -> str:
    """Return an injective, portable filename stem for a logical UMF name.

    Ordinary lowercase ASCII names retain their spelling. Other names, including
    those beginning with the reserved prefix, use that prefix and UTF-8 hex.
    """
    check_identifier(name)
    if (
        _SAFE_NAME.fullmatch(name)
        and not name.startswith(_ENCODED_PREFIX)
        and not _DEVICE_NAMES.fullmatch(name)
    ):
        return name
    return _ENCODED_PREFIX + name.encode("utf-8").hex()
