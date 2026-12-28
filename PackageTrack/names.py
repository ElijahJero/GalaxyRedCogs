"""Optional local names for watched packages. Names are never sent to providers."""

import re
import unicodedata
from typing import Any, Dict, List, Optional, Tuple

from .providers.routing import extract_numbers, normalize_number

MAX_NAME_LENGTH = 50

_MENTION = re.compile(
    r"<(?:@[!&]?\d+|#\d+|a?:\w+:\d+|t:-?\d+(?::\w)?|/[^<>]+:\d+|id:\w+)>|@(?i:everyone|here)"
)
_HIDDEN = frozenset("\u200b\u202a\u202b\u202c\u202d\u202e\u2066\u2067\u2068\u2069\ufeff\u00ad")
_MARKDOWN = re.compile(r"([\\*_`~|<>\[\]])")
_QUOTES = {'"': '"', "'": "'", "“": "”", "‘": "’"}

_OPTION = re.compile(
    r"(?i)(?:^|(?<=\s))(?:--(?:name|title|label)(?:\s*[=:]|\s+|$)|(?:name|title|label)\s*[=:])\s*"
)
_LINE_START = re.compile(
    r"\s*(?P<wrap>[`*_~]{0,3})"
    r"(?P<number>\d{4}(?: \d{4}){3,6}(?: \d{1,4})?(?![\dA-Za-z])|[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*)"
    r"(?P=wrap)(?P<rest>.*)"
)
_SEPARATOR = re.compile(r"(?:\s*[:|]\s*|\s+(?:-{1,2}|–|—)\s+)(?P<name>.*)")


def _sanitize(value: Any) -> str:
    if not isinstance(value, str):
        return ""
    text = "".join(" " if ch.isspace() else ch for ch in value if ch not in _HIDDEN)
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Cc")
    while True:
        stripped = _MENTION.sub(" ", text)
        if stripped == text:
            break
        text = stripped
    text = " ".join(text.split())
    if len(text) >= 2 and _QUOTES.get(text[0]) == text[-1] and text[-1] not in text[1:-1]:
        text = text[1:-1].strip()
    # Drop anything left that is only punctuation, such as a stray dash.
    if not any(ch.isalnum() or unicodedata.category(ch).startswith("S") for ch in text):
        return ""
    return text


def clean_name(value: Any) -> Optional[str]:
    """Return a single-line name without mentions, capped at MAX_NAME_LENGTH."""
    text = _sanitize(value)
    if len(text) > MAX_NAME_LENGTH:
        text = text[: MAX_NAME_LENGTH - 1].rstrip() + "…"
    return text or None


def name_of(record: Optional[Dict[str, Any]]) -> Optional[str]:
    """Read a watch record's name. Records saved before names existed have none."""
    return clean_name(record.get("name")) if record else None


def escape_name(name: str, limit: int = MAX_NAME_LENGTH) -> str:
    """Shorten and escape a name for use in Discord markdown."""
    if len(name) > limit:
        name = name[: limit - 1].rstrip() + "…"
    return _MARKDOWN.sub(r"\\\1", name)


def package_ref(number: str, name: Optional[str] = None, limit: int = MAX_NAME_LENGTH) -> str:
    """Show a package by name when it has one, always including its number."""
    if not name:
        return f"`{number}`"
    return f"**{escape_name(name, limit)}** (`{number}`)"


def split_name_option(text: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    """Split ``[carrier] [--name <name>]`` into carrier and the raw name.

    The raw name is None when no option was given and "" when the option was empty.
    """
    if not text:
        return text, None
    match = _OPTION.search(text)
    if match is None:
        return text, None
    carrier = text[: match.start()].strip() or None
    return carrier, text[match.end() :].strip()


def labeled_line(line: str) -> Optional[Tuple[str, str]]:
    """Parse ``<number> - <name>`` and similar clearly labeled lines."""
    start = _LINE_START.fullmatch(line)
    if start is None:
        return None
    number = normalize_number(start.group("number"))
    if extract_numbers(start.group("number")) != [number]:
        return None
    rest = start.group("rest")
    option = _OPTION.match(rest.lstrip()) if rest[:1].isspace() else None
    if option is not None:
        raw = rest.lstrip()[option.end() :]
    else:
        separated = _SEPARATOR.fullmatch(rest)
        if separated is None:
            return None
        raw = separated.group("name")
    name = _sanitize(raw)
    if not name or len(name) > MAX_NAME_LENGTH or extract_numbers(raw):
        return None
    return number, name


def extract_packages(content: str, limit: int = 5) -> List[Tuple[str, Optional[str]]]:
    """Find tracking numbers in a message along with any name given on the same line."""
    labels: Dict[str, str] = {}
    lines: List[str] = []
    for line in (content or "").splitlines():
        found = labeled_line(line)
        if found is None:
            lines.append(line)
            continue
        number, name = found
        labels.setdefault(number, name)
        lines.append(number)
    if not labels:
        return [(number, None) for number in extract_numbers(content, limit)]

    text = "\n".join(lines)
    numbers = extract_numbers(text, limit=len(text))
    # A bare 10-digit number on a labeled line counts even beside other lines.
    for number in labels:
        if number not in numbers:
            numbers.append(number)
    return [(number, labels.get(number)) for number in numbers[:limit]]
