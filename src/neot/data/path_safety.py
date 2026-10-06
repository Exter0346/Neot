"""Portable lexical keys and resolved root containment for owned storage."""

from __future__ import annotations

from pathlib import Path, PureWindowsPath

_RESERVED = {"CON", "PRN", "AUX", "NUL", "CLOCK$"} | {
    f"{prefix}{number}" for prefix in ("COM", "LPT") for number in range(1, 10)
}


def portable_relative_key(value: str) -> str:
    """Accept portable relative names; reject Windows roots, aliases and devices."""
    if not isinstance(value, str) or not value:
        raise ValueError("relative key must be a non-empty string")
    windows = PureWindowsPath(value)
    normalized = value.replace("\\", "/")
    if windows.drive or windows.root or normalized.startswith("/"):
        raise ValueError("relative key cannot have a drive or root")
    parts = normalized.split("/")
    for part in parts:
        if part in {"", ".", ".."} or part.endswith((".", " ")):
            raise ValueError("relative key contains a noncanonical path component")
        if any(ord(char) < 32 or char in '<>:"|?*' for char in part):
            raise ValueError("relative key contains platform-incompatible characters")
        if part.split(".", 1)[0].upper() in _RESERVED:
            raise ValueError("relative key contains a Windows device name")
    return "/".join(parts)


def contained_path(root: Path, key: str) -> Path:
    """Reject joins escaping root through absolute names or existing link ancestors.

    The caller must own the tree: this check does not provide cross-process protection
    against an ancestor changing between validation and opening a file.
    """
    safe = portable_relative_key(key)
    boundary = root.resolve()
    target = root / Path(safe)
    resolved = target.resolve()
    if not resolved.is_relative_to(boundary) or resolved == boundary:
        raise ValueError("resolved path escapes the owned root")
    return target
