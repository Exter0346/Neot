"""Portable lexical keys and resolved root containment for owned storage."""

from __future__ import annotations

import unicodedata
from pathlib import Path, PureWindowsPath

# Windows also reads the superscript digits one to three as port numbers.
_RESERVED = {"CON", "PRN", "AUX", "NUL", "CLOCK$", "CONIN$", "CONOUT$"} | {
    f"{prefix}{number}" for prefix in ("COM", "LPT") for number in "123456789\u00b9\u00b2\u00b3"
}


def portable_relative_key(value: str) -> str:
    """Accept portable relative names; reject Windows roots, aliases and devices.

    Text must be valid Unicode in NFC form. Other spellings of the same name are rejected rather
    than converted, because a file system may treat them as either one file or two.
    """
    if not isinstance(value, str) or not value:
        raise ValueError("relative key must be a non-empty string")
    if any(0xD800 <= ord(char) <= 0xDFFF for char in value):
        raise ValueError("relative key contains an unpaired surrogate")
    if not unicodedata.is_normalized("NFC", value):
        raise ValueError("relative key must be NFC-normalized")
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
        if part.split(".", 1)[0].rstrip(" ").upper() in _RESERVED:
            raise ValueError("relative key contains a Windows device name")
    return "/".join(parts)


def _without_extended_prefix(text: str) -> str:
    """Return the ordinary spelling of a Windows extended-length drive or UNC path."""
    if text.startswith("\\\\?\\UNC\\"):
        return "\\\\" + text[8:]
    if text.startswith("\\\\?\\") and text[5:6] == ":":
        return text[4:]
    return text


def _resolved(path: Path) -> Path:
    """Resolve links and compare every location in one spelling.

    On Windows ``resolve`` may keep the extended-length prefix, for example when another thread
    creates a parent directory while the path is being looked up.
    """
    return Path(_without_extended_prefix(str(path.resolve())))


def contained_path(root: Path, key: str) -> Path:
    """Reject joins escaping root through absolute names or existing link ancestors.

    The caller must own the tree: this check does not provide cross-process protection
    against an ancestor changing between validation and opening a file.
    """
    safe = portable_relative_key(key)
    boundary = _resolved(root)
    target = root / Path(safe)
    resolved = _resolved(target)
    if not resolved.is_relative_to(boundary) or resolved == boundary:
        raise ValueError("resolved path escapes the owned root")
    return target
