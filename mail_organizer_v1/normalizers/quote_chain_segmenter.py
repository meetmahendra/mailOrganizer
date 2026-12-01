# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Nested forward/reply quote-chain historical turn segmenter (`STEP_04A` § 1 `PROC-N01` Path B).

Reconstructs chronological prior turns (`turn_index = 1..K`), speaker handles/names,
and raw quoted timestamps while strictly stamping `StanceProvenance.QUOTED_UNVERIFIED`.
100% pure deterministic functions (zero I/O, zero SQL, zero network, zero LLM calls).
"""

from __future__ import annotations

from dataclasses import dataclass, field
import html
from html.parser import HTMLParser
import re
from typing import Final

from mail_organizer_v1.contracts import HistoricalQuoteSegment, StanceProvenance

_HTML_TAG_HINT_RE: Final[re.Pattern[str]] = re.compile(
    r"<\s*(?:html|body|div|blockquote|p|br|span|table|tr|td|hr)\b",
    re.IGNORECASE,
)

# Leading quote-depth markers (">", ">>", "> > ")
_QUOTE_PREFIX_RE: Final[re.Pattern[str]] = re.compile(r"^(?:[ \t]*>)+[ \t]?")

# Gmail / Apple Mail / RFC attribution: "On Mon, Mar 2, 2026 at 10:15 AM Alice <alice@x.com> wrote:"
_ON_WROTE_SINGLE_RE: Final[re.Pattern[str]] = re.compile(
    r"^On\s+(?P<rest>.+?)\s+wrote\s*:\s*$",
    re.IGNORECASE,
)
_ON_START_RE: Final[re.Pattern[str]] = re.compile(r"^On\s+.+", re.IGNORECASE)
_WROTE_END_RE: Final[re.Pattern[str]] = re.compile(r".+\bwrote\s*:\s*$", re.IGNORECASE)

# Forwarded / Original Message banners
_FORWARD_BANNER_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:[-_]{3,}\s*(?:Forwarded message|Original Message)\s*[-_]*|"
    r"Begin forwarded message\s*:)\s*$",
    re.IGNORECASE,
)

# Outlook / Forwarded header key-value lines
_HEADER_FROM_RE: Final[re.Pattern[str]] = re.compile(
    r"^From\s*:\s*(?P<val>.+)$",
    re.IGNORECASE,
)
_HEADER_SENT_DATE_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:Sent|Date)\s*:\s*(?P<val>.+)$",
    re.IGNORECASE,
)
_HEADER_META_SKIP_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:To|Cc|Bcc|Subject|Reply-To|Importance|Sensitivity)\s*:\s*.*$",
    re.IGNORECASE,
)

# Email extraction from speaker string
_ANGLE_EMAIL_RE: Final[re.Pattern[str]] = re.compile(
    r"<(?P<email>[^<>\s]+@[^<>\s]+)>"
)
_BARE_EMAIL_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<email>[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,})"
)

# Signature & mobile signoff delimiters inside historical turns
_RFC_SIG_DASH_RE: Final[re.Pattern[str]] = re.compile(r"^(?:--\s*$|—\s*$|___+\s*$)")
_MOBILE_SIG_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:Sent from my (?:iPhone|iPad|Galaxy|Android|BlackBerry|Pixel)|"
    r"Sent from (?:Outlook|Yahoo Mail|Proton Mail|Mail) for (?:iOS|Android|Windows|Mac)|"
    r"Get Outlook for (?:iOS|Android))\b",
    re.IGNORECASE,
)


class _HtmlQuoteFlattener(HTMLParser):
    """Pure-stdlib HTML flattener preserving `<blockquote>` depth as `>` prefixes."""

    _BLOCK_TAGS: Final[frozenset[str]] = frozenset(
        {"p", "div", "tr", "li", "h1", "h2", "h3", "h4", "h5", "h6", "section", "article"}
    )
    _SKIP_TAGS: Final[frozenset[str]] = frozenset({"script", "style", "head", "title"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._quote_depth: int = 0
        self._skip_depth: int = 0
        self._chunks: list[str] = []
        self._at_line_start: bool = True

    def _emit_newline(self) -> None:
        if self._chunks and not self._chunks[-1].endswith("\n"):
            self._chunks.append("\n")
        self._at_line_start = True

    def _ensure_prefix(self) -> None:
        if self._at_line_start and self._quote_depth > 0:
            self._chunks.append(">" * self._quote_depth + " ")
            self._at_line_start = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag_l = tag.lower()
        if tag_l in self._SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return
        attr_map = {k.lower(): (v or "") for k, v in attrs}
        elem_id = attr_map.get("id", "").lower()
        if tag_l == "blockquote":
            self._emit_newline()
            self._quote_depth += 1
        elif tag_l == "hr" or elem_id == "divrplyfwdmsg":
            self._emit_newline()
            if elem_id == "divrplyfwdmsg":
                self._ensure_prefix()
                self._chunks.append("-----Original Message-----\n")
                self._at_line_start = True
        elif tag_l == "br":
            self._chunks.append("\n")
            self._at_line_start = True
        elif tag_l in self._BLOCK_TAGS:
            self._emit_newline()

    def handle_endtag(self, tag: str) -> None:
        tag_l = tag.lower()
        if tag_l in self._SKIP_TAGS:
            if self._skip_depth > 0:
                self._skip_depth -= 1
            return
        if self._skip_depth > 0:
            return
        if tag_l == "blockquote":
            self._emit_newline()
            if self._quote_depth > 0:
                self._quote_depth -= 1
        elif tag_l in self._BLOCK_TAGS:
            self._emit_newline()

    def handle_data(self, data: str) -> None:
        if self._skip_depth > 0 or not data:
            return
        for idx, part in enumerate(data.splitlines(keepends=True)):
            if idx > 0 or self._at_line_start:
                stripped_test = part.strip()
                if stripped_test:
                    self._ensure_prefix()
                    self._chunks.append(part)
                    self._at_line_start = part.endswith("\n")
                elif part.endswith("\n"):
                    self._chunks.append("\n")
                    self._at_line_start = True
            else:
                self._chunks.append(part)
                self._at_line_start = part.endswith("\n")

    def get_text(self) -> str:
        return "".join(self._chunks)


def flatten_html_preserving_quote_depth(raw_text_or_html: str) -> str:
    """Convert HTML into plain text with `>` prefixes matching `<blockquote>` nesting."""
    if not _HTML_TAG_HINT_RE.search(raw_text_or_html):
        return html.unescape(raw_text_or_html)
    parser = _HtmlQuoteFlattener()
    parser.feed(raw_text_or_html)
    parser.close()
    return parser.get_text()


def _parse_speaker_field(raw_speaker: str) -> tuple[str | None, str | None]:
    """Extract `(speaker_handle, speaker_name)` from `Alice Smith <alice@x.com>` or bare email."""
    cleaned = raw_speaker.strip().strip(",").strip()
    if not cleaned:
        return None, None

    angle_match = _ANGLE_EMAIL_RE.search(cleaned)
    if angle_match:
        email_norm = angle_match.group("email").strip().lower()
        name_part = (
            cleaned[: angle_match.start()] + cleaned[angle_match.end() :]
        ).strip().strip("\"'").strip()
        # Handle mailto: links if present inside brackets
        if email_norm.startswith("mailto:"):
            email_norm = email_norm[len("mailto:") :]
        return email_norm, (name_part or None)

    bare_match = _BARE_EMAIL_RE.search(cleaned)
    if bare_match:
        email_norm = bare_match.group("email").strip().lower()
        name_part = (
            cleaned[: bare_match.start()] + cleaned[bare_match.end() :]
        ).strip(" ()<>\"',;-")
        return email_norm, (name_part or None)

    name_only = cleaned.strip("\"' ")
    return None, (name_only or None)


def _parse_on_wrote_header(rest: str) -> tuple[str | None, str | None, str | None]:
    """Parse `<timestamp>, <Name> <email>` inside `On <rest> wrote:`."""
    # Look for angle-bracketed or bare email near the end first
    angle_match = _ANGLE_EMAIL_RE.search(rest)
    if angle_match:
        handle = angle_match.group("email").strip().lower()
        if handle.startswith("mailto:"):
            handle = handle[len("mailto:") :]
        prefix = rest[: angle_match.start()].strip().rstrip(",")
    else:
        bare_match = _BARE_EMAIL_RE.search(rest)
        if bare_match:
            handle = bare_match.group("email").strip().lower()
            prefix = rest[: bare_match.start()].strip().rstrip(",")
        else:
            handle = None
            prefix = rest.strip().rstrip(",")

    # Split timestamp vs speaker name in prefix:
    # Common format: "Mon, Mar 2, 2026 at 10:15 AM, Alice Smith" or "Tue, Mar 3, 2026 at 4:20 PM Priya Nair"
    ts_end_match = re.search(
        r"^(?P<ts>.+(?:\d{1,2}:\d{2}(?::\d{2})?\s*(?:[AP]\.?M\.?)?(?:\s*(?:UTC|GMT|IST|EST|EDT|CST|CDT|PST|PDT|CET|BST|[+\-]\d{4}))?|\b20\d{2}\b))"
        r"(?:\s*,\s*|\s+)(?P<name>[^,]+)$",
        prefix,
        re.IGNORECASE,
    )
    if ts_end_match:
        ts_raw = ts_end_match.group("ts").strip(" ,")
        name_raw = ts_end_match.group("name").strip(" \"'")
        return handle, (name_raw or None), (ts_raw or None)

    # Fallback: last comma separates timestamp and speaker name
    if "," in prefix:
        left, right = prefix.rsplit(",", 1)
        if any(ch.isdigit() for ch in left) and not any(ch.isdigit() for ch in right):
            return handle, (right.strip(" \"'") or None), (left.strip(" ,") or None)

    return handle, None, (prefix or None)


def _strip_turn_signature(lines: list[str]) -> str:
    """Clean trailing signature / mobile sign-offs from an individual historical turn."""
    kept: list[str] = []
    for line in lines:
        stripped = line.strip()
        if _RFC_SIG_DASH_RE.match(stripped) or _MOBILE_SIG_RE.match(stripped):
            break
        kept.append(line.rstrip())
    text = "\n".join(kept).strip()
    return re.sub(r"\n{3,}", "\n\n", text)


def _measure_quote_depth_and_strip(raw_line: str) -> tuple[int, str]:
    """Count `>` quote markers at start of `raw_line` and return `(depth, content)`."""
    match = _QUOTE_PREFIX_RE.match(raw_line)
    if not match:
        return 0, raw_line
    prefix = match.group(0)
    depth = prefix.count(">")
    return depth, raw_line[match.end() :]


@dataclass
class _DraftSegment:
    depth: int
    order_encountered: int
    speaker_handle: str | None = None
    speaker_name: str | None = None
    quoted_timestamp_raw: str | None = None
    in_header_block: bool = False
    lines: list[str] = field(default_factory=list)


def segment_quote_chain(quoted_block: str) -> tuple[HistoricalQuoteSegment, ...]:
    """Segment a nested or stacked forward/reply quote block into chronological prior turns.

    Returns `tuple[HistoricalQuoteSegment, ...]` ordered chronologically from oldest root turn
    (`turn_index = 1`) to most recent quoted turn (`turn_index = K`), every segment carrying
    `provenance = StanceProvenance.QUOTED_UNVERIFIED`.
    """
    if not quoted_block or not quoted_block.strip():
        return ()

    flattened = flatten_html_preserving_quote_depth(quoted_block)
    raw_lines = flattened.replace("\r\n", "\n").replace("\r", "\n").split("\n")

    # Pre-merge 2-line wrapped "On ... \n ... wrote:" headers at the same quote depth
    merged_lines: list[tuple[int, str]] = []
    idx = 0
    total = len(raw_lines)
    while idx < total:
        depth, content = _measure_quote_depth_and_strip(raw_lines[idx])
        stripped = content.strip()
        if (
            _ON_START_RE.match(stripped)
            and not _ON_WROTE_SINGLE_RE.match(stripped)
            and idx + 1 < total
        ):
            next_depth, next_content = _measure_quote_depth_and_strip(raw_lines[idx + 1])
            next_stripped = next_content.strip()
            if next_depth == depth and _WROTE_END_RE.match(next_stripped):
                merged_lines.append((depth, f"{stripped} {next_stripped}"))
                idx += 2
                continue
        merged_lines.append((depth, content))
        idx += 1

    drafts: list[_DraftSegment] = []
    active_by_depth: dict[int, _DraftSegment] = {}
    counter = 0

    def _open_segment(
        target_depth: int,
        *,
        handle: str | None = None,
        name: str | None = None,
        ts: str | None = None,
        in_headers: bool = False,
    ) -> _DraftSegment:
        nonlocal counter
        counter += 1
        seg = _DraftSegment(
            depth=target_depth,
            order_encountered=counter,
            speaker_handle=handle,
            speaker_name=name,
            quoted_timestamp_raw=ts,
            in_header_block=in_headers,
        )
        drafts.append(seg)
        active_by_depth[target_depth] = seg
        return seg

    line_pos = 0
    while line_pos < len(merged_lines):
        depth, content = merged_lines[line_pos]
        stripped = content.strip()

        # 1. Check "On ... wrote:" attribution (introduces turn at depth + 1, or same depth if unquoted forward)
        on_match = _ON_WROTE_SINGLE_RE.match(stripped)
        if on_match:
            handle, name, ts_raw = _parse_on_wrote_header(on_match.group("rest"))
            # Peek next non-empty line to see if body is quoted one level deeper or at same depth
            target_depth = depth + 1
            for peek_idx in range(line_pos + 1, len(merged_lines)):
                p_depth, p_text = merged_lines[peek_idx]
                if p_text.strip():
                    if p_depth == depth:
                        target_depth = depth
                    break
            _open_segment(target_depth, handle=handle, name=name, ts=ts_raw, in_headers=False)
            line_pos += 1
            continue

        # 2. Check "--- Forwarded message ---" / "--- Original Message ---" banner
        if _FORWARD_BANNER_RE.match(stripped):
            _open_segment(depth, in_headers=True)
            line_pos += 1
            continue

        # 3. Check standalone Outlook "From: ..." header block (when followed shortly by Sent:/Date:/To:/Subject:)
        from_match = _HEADER_FROM_RE.match(stripped)
        if from_match:
            cur_seg = active_by_depth.get(depth)
            if cur_seg is not None and cur_seg.in_header_block and cur_seg.speaker_handle is None and cur_seg.speaker_name is None:
                h_val, n_val = _parse_speaker_field(from_match.group("val"))
                cur_seg.speaker_handle = h_val
                cur_seg.speaker_name = n_val
                line_pos += 1
                continue

            # Look ahead up to 4 lines for Sent:/Date:/To:/Subject: confirming an email header block
            has_companion_header = False
            for peek_idx in range(line_pos + 1, min(line_pos + 5, len(merged_lines))):
                p_depth, p_text = merged_lines[peek_idx]
                if p_depth != depth:
                    break
                p_strip = p_text.strip()
                if _HEADER_SENT_DATE_RE.match(p_strip) or _HEADER_META_SKIP_RE.match(p_strip):
                    has_companion_header = True
                    break
            if has_companion_header:
                h_val, n_val = _parse_speaker_field(from_match.group("val"))
                _open_segment(depth, handle=h_val, name=n_val, in_headers=True)
                line_pos += 1
                continue

        # 4. Inside an active Outlook/Forward header block: consume Sent/Date/To/Cc/Subject
        cur_seg = active_by_depth.get(depth)
        if cur_seg is not None and cur_seg.in_header_block:
            sent_match = _HEADER_SENT_DATE_RE.match(stripped)
            if sent_match:
                cur_seg.quoted_timestamp_raw = sent_match.group("val").strip()
                line_pos += 1
                continue
            if _HEADER_META_SKIP_RE.match(stripped):
                line_pos += 1
                continue
            if not stripped:
                # Blank line terminates header metadata block
                cur_seg.in_header_block = False
                line_pos += 1
                continue
            cur_seg.in_header_block = False

        # 5. Regular body line at `depth`
        if not stripped:
            if cur_seg is not None and cur_seg.lines:
                cur_seg.lines.append("")
            line_pos += 1
            continue

        if cur_seg is None:
            cur_seg = _open_segment(depth, in_headers=False)
        cur_seg.lines.append(content)
        line_pos += 1

    # Filter out empty segments and clean trailing signatures
    cleaned_drafts: list[tuple[_DraftSegment, str]] = []
    for seg in drafts:
        body_clean = _strip_turn_signature(seg.lines)
        if body_clean:
            cleaned_drafts.append((seg, body_clean))

    if not cleaned_drafts:
        return ()

    # Chronological reconstruction:
    # In top-posted reply/forward chains, segments encountered later (further down / deeper `>`)
    # occurred EARLIER chronologically. Reversing `order_encountered` places the deepest root turn
    # at `turn_index = 1` and the most recent prior reply at `turn_index = K`.
    cleaned_drafts.sort(key=lambda item: (-item[0].order_encountered, -item[0].depth))

    result: list[HistoricalQuoteSegment] = []
    for idx_1based, (seg, body_clean) in enumerate(cleaned_drafts, start=1):
        result.append(
            HistoricalQuoteSegment(
                turn_index=idx_1based,
                speaker_handle=seg.speaker_handle,
                speaker_name=seg.speaker_name,
                quoted_timestamp_raw=seg.quoted_timestamp_raw,
                body_clean=body_clean,
                provenance=StanceProvenance.QUOTED_UNVERIFIED,
            )
        )
    return tuple(result)


__all__ = [
    "flatten_html_preserving_quote_depth",
    "segment_quote_chain",
]
