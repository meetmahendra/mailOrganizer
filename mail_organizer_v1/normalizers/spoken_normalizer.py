# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Spoken transcript self-correction retractor, number/date canonicalizer & `±3`-turn binder.

Implements `STEP_04A` § 2 (`PROC-N02`):
1. Spoken self-correction / speech-repair clause retraction (`strip_self_corrections`) BEFORE
   quantity/date extraction so `0` retracted spans leak into downstream DTOs or pills.
2. Disfluency & spoken filler removal (`strip_spoken_fillers`).
3. Finite-state numeric transducer (cardinals, `point` decimals, `double/triple` digit runs,
   and scale multipliers `10^2, 10^3, 10^5, 10^6, 10^7, 10^9`).
4. Pure in-memory IANA/offset anchor-relative temporal resolver defaulting omitted clock time
   to `17:00:00` local (`is_time_defaulted_17h = True`).
5. `±3`-turn (`{u_{t-3} .. u_{t+1}}`) pronominal commitment coreference binder.

100% pure deterministic functions (zero I/O, zero disk tzdata reads, zero `datetime.now()`).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone, tzinfo
from decimal import Decimal, InvalidOperation
import re
from typing import Final

from mail_organizer_v1.contracts import (
    CanonicalDateSpan,
    CanonicalQuantitySpan,
    DefaultBusinessCutoffHour,
)

# ============================================================================
# Pure In-Memory IANA & ISO Offset Timezone Resolver (Zero Disk I/O)
# ============================================================================


def _nth_weekday_of_month(year: int, month: int, weekday: int, n: int) -> date:
    """Return the `n`-th (1-based) occurrence of `weekday` (0=Mon..6=Sun) in `(year, month)`."""
    first = date(year, month, 1)
    days_ahead = (weekday - first.weekday()) % 7
    return first + timedelta(days=days_ahead + 7 * (n - 1))


def _last_weekday_of_month(year: int, month: int, weekday: int) -> date:
    """Return the last occurrence of `weekday` (0=Mon..6=Sun) in `(year, month)`."""
    if month == 12:
        next_first = date(year + 1, 1, 1)
    else:
        next_first = date(year, month + 1, 1)
    last_day = next_first - timedelta(days=1)
    days_back = (last_day.weekday() - weekday) % 7
    return last_day - timedelta(days=days_back)


class _RuleBasedTzInfo(tzinfo):
    """Pure in-memory `datetime.tzinfo` supporting US, EU/UK, and AU DST rules."""

    def __init__(
        self,
        zone_key: str,
        std_offset_minutes: int,
        dst_rule: str | None = None,
    ) -> None:
        self._zone_key = zone_key
        self._std_delta = timedelta(minutes=std_offset_minutes)
        self._dst_rule = dst_rule

    def _is_dst(self, dt: datetime | None) -> bool:
        if dt is None or self._dst_rule is None:
            return False
        naive = dt.replace(tzinfo=None)
        year = naive.year
        if self._dst_rule == "US":
            # 2nd Sunday in March 02:00 local -> 1st Sunday in November 02:00 local
            start = datetime.combine(_nth_weekday_of_month(year, 3, 6, 2), time(2, 0))
            end = datetime.combine(_nth_weekday_of_month(year, 11, 6, 1), time(2, 0))
            return start <= naive < end
        if self._dst_rule == "EU":
            # Last Sunday in March 01:00 UTC -> Last Sunday in October 01:00 UTC
            start_utc = datetime.combine(_last_weekday_of_month(year, 3, 6), time(1, 0))
            end_utc = datetime.combine(_last_weekday_of_month(year, 10, 6), time(1, 0))
            approx_utc = naive - self._std_delta
            return start_utc <= approx_utc < end_utc
        if self._dst_rule == "AU":
            # 1st Sunday in October 02:00 -> 1st Sunday in April 03:00 (Southern Hemisphere)
            apr_end = datetime.combine(_nth_weekday_of_month(year, 4, 6, 1), time(3, 0))
            oct_start = datetime.combine(_nth_weekday_of_month(year, 10, 6, 1), time(2, 0))
            return naive < apr_end or naive >= oct_start
        return False

    def utcoffset(self, dt: datetime | None) -> timedelta:
        return self._std_delta + self.dst(dt)

    def dst(self, dt: datetime | None) -> timedelta:
        return timedelta(hours=1) if self._is_dst(dt) else timedelta(0)

    def tzname(self, dt: datetime | None) -> str:
        return self._zone_key


_IANA_TZ_TABLE: Final[dict[str, tuple[int, str | None]]] = {
    "utc": (0, None),
    "gmt": (0, None),
    "etc/utc": (0, None),
    "etc/gmt": (0, None),
    "z": (0, None),
    "asia/kolkata": (330, None),
    "asia/calcutta": (330, None),
    "ist": (330, None),
    "asia/dubai": (240, None),
    "asia/muscat": (240, None),
    "asia/karachi": (300, None),
    "asia/dhaka": (360, None),
    "asia/colombo": (330, None),
    "asia/kathmandu": (345, None),
    "asia/bangkok": (420, None),
    "asia/jakarta": (420, None),
    "asia/singapore": (480, None),
    "asia/hong_kong": (480, None),
    "asia/shanghai": (480, None),
    "asia/taipei": (480, None),
    "asia/manila": (480, None),
    "australia/perth": (480, None),
    "asia/tokyo": (540, None),
    "asia/seoul": (540, None),
    "jst": (540, None),
    "africa/johannesburg": (120, None),
    "africa/nairobi": (180, None),
    "america/sao_paulo": (-180, None),
    "america/phoenix": (-420, None),
    "america/new_york": (-300, "US"),
    "us/eastern": (-300, "US"),
    "america/toronto": (-300, "US"),
    "america/chicago": (-360, "US"),
    "us/central": (-360, "US"),
    "america/denver": (-420, "US"),
    "us/mountain": (-420, "US"),
    "america/los_angeles": (-480, "US"),
    "us/pacific": (-480, "US"),
    "america/vancouver": (-480, "US"),
    "europe/london": (0, "EU"),
    "gb": (0, "EU"),
    "europe/berlin": (60, "EU"),
    "europe/paris": (60, "EU"),
    "europe/zurich": (60, "EU"),
    "europe/amsterdam": (60, "EU"),
    "europe/madrid": (60, "EU"),
    "europe/rome": (60, "EU"),
    "cet": (60, "EU"),
    "europe/athens": (120, "EU"),
    "europe/helsinki": (120, "EU"),
    "eet": (120, "EU"),
    "australia/sydney": (600, "AU"),
    "australia/melbourne": (600, "AU"),
    "est": (-300, None),
    "edt": (-240, None),
    "cst": (-360, None),
    "cdt": (-300, None),
    "mst": (-420, None),
    "mdt": (-360, None),
    "pst": (-480, None),
    "pdt": (-420, None),
    "asia/riyadh": (180, None),
    "asia/kuwait": (180, None),
    "asia/qatar": (180, None),
    "asia/jerusalem": (120, None),
    "asia/tehran": (210, None),
    "asia/kuala_lumpur": (480, None),
    "asia/ho_chi_minh": (420, None),
    "europe/stockholm": (60, "EU"),
    "europe/oslo": (60, "EU"),
    "europe/copenhagen": (60, "EU"),
    "europe/warsaw": (60, "EU"),
    "europe/prague": (60, "EU"),
    "europe/vienna": (60, "EU"),
    "europe/brussels": (60, "EU"),
    "europe/lisbon": (0, "EU"),
    "europe/dublin": (0, "EU"),
    "europe/istanbul": (180, None),
    "africa/cairo": (120, None),
    "africa/lagos": (60, None),
    "africa/casablanca": (60, None),
    "america/mexico_city": (-360, None),
    "america/bogota": (-300, None),
    "america/lima": (-300, None),
    "america/santiago": (-240, None),
    "america/argentina/buenos_aires": (-180, None),
    "america/buenos_aires": (-180, None),
    "pacific/auckland": (720, "AU"),
    "pacific/honolulu": (-600, None),
    "america/anchorage": (-540, "US"),
    "america/halifax": (-240, "US"),
}

_ISO_OFFSET_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:utc|gmt)?\s*([+\-])(\d{1,2})(?::?(\d{2}))?$",
    re.IGNORECASE,
)


def resolve_iana_tz(tz_name: str) -> tzinfo:
    """Resolve an IANA timezone name or ISO offset string into a pure in-memory `tzinfo`."""
    cleaned = (tz_name or "UTC").strip()
    key = cleaned.lower()
    if key in {"utc", "gmt", "etc/utc", "z"}:
        return timezone.utc
    if key in _IANA_TZ_TABLE:
        std_mins, dst_rule = _IANA_TZ_TABLE[key]
        if dst_rule is None:
            return timezone(timedelta(minutes=std_mins), name=cleaned)
        return _RuleBasedTzInfo(cleaned, std_mins, dst_rule)

    offset_match = _ISO_OFFSET_RE.match(cleaned)
    if offset_match:
        sign = 1 if offset_match.group(1) == "+" else -1
        hours = int(offset_match.group(2))
        mins = int(offset_match.group(3) or "0")
        return timezone(timedelta(minutes=sign * (hours * 60 + mins)), name=cleaned)

    raise ValueError(f"Unsupported or unrecognized timezone identifier: {tz_name!r}")


# ============================================================================
# Data Structures
# ============================================================================


@dataclass(frozen=True, slots=True)
class UtteranceTurn:
    """Single spoken utterance turn input for `PROC-N02`."""

    turn_index: int
    text: str
    speaker_handle: str | None = None
    entity_slot_key: str | None = None
    occurred_at_utc: datetime | None = None


@dataclass(frozen=True, slots=True)
class SpokenNormalizationResult:
    """Structured output of `PROC-N02` spoken transcript normalization."""

    retracted_clean_utterances: tuple[str, ...]
    canonical_quantities: tuple[CanonicalQuantitySpan, ...]
    canonical_dates: tuple[CanonicalDateSpan, ...]
    bound_pronoun_links: dict[int, str]


@dataclass(frozen=True, slots=True)
class SpokenDictationEditResult:
    """Pure result of applying a live spoken dictation or edit command onto a dictation buffer."""

    lines: tuple[str, ...]
    combined_text: str
    applied_commands: tuple[str, ...]
    last_cleaned_utterance: str


# ============================================================================
# Lexical Tables for Numeric & Temporal Parsing
# ============================================================================

_SINGLE_DIGIT_WORDS: Final[dict[str, int]] = {
    "zero": 0,
    "oh": 0,
    "nil": 0,
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
}

_TEEN_WORDS: Final[dict[str, int]] = {
    "ten": 10,
    "eleven": 11,
    "twelve": 12,
    "thirteen": 13,
    "fourteen": 14,
    "fifteen": 15,
    "sixteen": 16,
    "seventeen": 17,
    "eighteen": 18,
    "nineteen": 19,
}

_TENS_WORDS: Final[dict[str, int]] = {
    "twenty": 20,
    "thirty": 30,
    "forty": 40,
    "fifty": 50,
    "sixty": 60,
    "seventy": 70,
    "eighty": 80,
    "ninety": 90,
}

# Exponents explicitly pinned in `STEP_04A` § 2.2: 10^2, 10^3, 10^5, 10^6, 10^7, 10^9
_WORD_MULTIPLIERS: Final[dict[str, int]] = {
    "hundred": 100,
    "thousand": 1_000,
    "grand": 1_000,
    "lakh": 100_000,
    "lakhs": 100_000,
    "lac": 100_000,
    "lacs": 100_000,
    "million": 1_000_000,
    "crore": 10_000_000,
    "crores": 10_000_000,
    "billion": 1_000_000_000,
}

_SUFFIX_SCALE_SHORTHAND: Final[dict[str, Decimal]] = {
    "k": Decimal("1000"),
    "thousand": Decimal("1000"),
    "grand": Decimal("1000"),
    "lakh": Decimal("100000"),
    "lakhs": Decimal("100000"),
    "lac": Decimal("100000"),
    "lacs": Decimal("100000"),
    "m": Decimal("1000000"),
    "mn": Decimal("1000000"),
    "million": Decimal("1000000"),
    "cr": Decimal("10000000"),
    "crore": Decimal("10000000"),
    "crores": Decimal("10000000"),
    "b": Decimal("1000000000"),
    "bn": Decimal("1000000000"),
    "billion": Decimal("1000000000"),
}

_CURRENCY_UNIT_CANON: Final[dict[str, str]] = {
    "$": "USD",
    "us$": "USD",
    "usd": "USD",
    "dollar": "USD",
    "dollars": "USD",
    "buck": "USD",
    "bucks": "USD",
    "₹": "INR",
    "rs": "INR",
    "rs.": "INR",
    "inr": "INR",
    "rupee": "INR",
    "rupees": "INR",
    "€": "EUR",
    "eur": "EUR",
    "euro": "EUR",
    "euros": "EUR",
    "£": "GBP",
    "gbp": "GBP",
    "pound": "GBP",
    "pounds": "GBP",
    "%": "%",
    "percent": "%",
    "percentage": "%",
    "pct": "%",
    "bps": "bps",
    "unit": "units",
    "units": "units",
    "seat": "seats",
    "seats": "seats",
    "license": "licenses",
    "licenses": "licenses",
}

_ALL_NUM_WORDS_SET: Final[frozenset[str]] = frozenset(
    set(_SINGLE_DIGIT_WORDS)
    | set(_TEEN_WORDS)
    | set(_TENS_WORDS)
    | set(_WORD_MULTIPLIERS)
    | {"point", "double", "triple", "and", "a"}
)

_WEEKDAY_TO_INT: Final[dict[str, int]] = {
    "monday": 0,
    "mon": 0,
    "tuesday": 1,
    "tue": 1,
    "tues": 1,
    "wednesday": 2,
    "wed": 2,
    "weds": 2,
    "thursday": 3,
    "thu": 3,
    "thur": 3,
    "thurs": 3,
    "friday": 4,
    "fri": 4,
    "saturday": 5,
    "sat": 5,
    "sunday": 6,
    "sun": 6,
}

_MONTH_TO_INT: Final[dict[str, int]] = {
    "january": 1,
    "jan": 1,
    "february": 2,
    "feb": 2,
    "march": 3,
    "mar": 3,
    "april": 4,
    "apr": 4,
    "may": 5,
    "june": 6,
    "jun": 6,
    "july": 7,
    "jul": 7,
    "august": 8,
    "aug": 8,
    "september": 9,
    "sep": 9,
    "sept": 9,
    "october": 10,
    "oct": 10,
    "november": 11,
    "nov": 11,
    "december": 12,
    "dec": 12,
}

# ============================================================================
# Step 1: Spoken Self-Correction / Repair Retractor & Filler Cleanup
# ============================================================================

# Repair marker cluster (`STEP_04A` § 2.1 + chained conversational variants)
_REPAIR_ATOM: Final[str] = (
    r"(?:no\s*,?\s*wait|wait\s*,?\s*no|actually\s*,?\s*wait|wait\s+a\s+(?:sec(?:ond)?|minute)|"
    r"make\s+(?:that|it)|scratch\s+that|strike\s+that|cancel\s+that|disregard\s+that|"
    r"i\s+mean|sorry|actually|correction|rather)"
)
_REPAIR_CLUSTER_RE: Final[re.Pattern[str]] = re.compile(
    rf"(?P<sep>\s*(?:[—–,;:]|--|\.\.\.)\s*|\s+)"
    rf"(?P<markers>(?:(?:no|uh|um|er|oh|wait)\s*,?\s*)*{_REPAIR_ATOM}"
    rf"(?:\s*(?:[,;—–]|--)?\s*(?:no|wait|{_REPAIR_ATOM}))*)"
    rf"(?P<post>\s*[,;—–:]?\s*)",
    re.IGNORECASE,
)

# Dash-bounded bare "no" repair, e.g. "Monday—no, Tuesday"
_DASH_NO_REPAIR_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<sep>\s*(?:[—–]|--)\s*)(?P<markers>no)(?P<post>\s*,\s*|\s+)",
    re.IGNORECASE,
)

# Lightweight span detectors used by `strip_self_corrections` before extraction
_QUICK_TEMPORAL_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"day\s+after\s+tomorrow|tomorrow(?:\s+(?:eod|cob|morning|afternoon|evening|noon))?|"
    r"tmrw(?:\s+(?:eod|cob))?|today(?:\s+(?:eod|cob|noon))?|yesterday|"
    r"end\s+of\s+(?:the\s+)?week|eow|eod|cob|"
    r"(?:(?:this|next)\s+)?(?:mon(?:day)?|tue(?:s(?:day)?)?|wed(?:s|nesday)?|"
    r"thu(?:r(?:s(?:day)?)?)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?)"
    r"(?:\s+next\s+week)?(?:\s+(?:eod|cob))?(?:\s+at\s+\d{1,2}(?::\d{2})?\s*(?:am|pm)?)?|"
    r"in\s+\d+\s+(?:days?|hours?|hrs?|weeks?)|"
    r"20\d{2}-\d{1,2}-\d{1,2}|"
    r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"\.?\s+\d{1,2}(?:st|nd|rd|th)?(?:\s*,?\s*20\d{2})?|"
    r"\d{1,2}(?:st|nd|rd|th)?\s+(?:of\s+)?(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|"
    r"may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"\.?(?:\s*,?\s*20\d{2})?|"
    r"\d{1,2}(?::\d{2})?\s*(?:am|pm)|(?:[01]\d|2[0-3]):[0-5]\d"
    r")\b",
    re.IGNORECASE,
)

_NUM_WORD_PATTERN: Final[str] = (
    r"(?:zero|oh|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|"
    r"thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|"
    r"twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety|"
    r"hundred|thousand|grand|lakhs?|lacs?|million|crores?|billion|point|double|triple)"
)

_QUICK_QUANTITY_RE: Final[re.Pattern[str]] = re.compile(
    rf"(?:(?:us\$|[\$₹€£]|(?:usd|inr|eur|gbp|rs\.?)\s*)"
    rf"(?:\d{{1,3}}(?:,\d{{2,3}})+|\d+)(?:\.\d+)?"
    rf"(?:\s*(?:k|m|mn|b|bn|cr|crores?|lakhs?|lacs?|thousand|million|billion))?|"
    rf"\b(?:\d{{1,3}}(?:,\d{{2,3}})+|\d+)(?:\.\d+)?"
    rf"(?:\s*(?:k|m|mn|b|bn|cr|crores?|lakhs?|lacs?|thousand|million|billion))?"
    rf"(?:\s*(?:%|percent|pct|bps|usd|inr|eur|gbp|dollars?|rupees?|euros?|pounds?|units?|seats?|licenses?))?\b|"
    rf"\b(?:a\s+(?:hundred|thousand|lakh|lac|million|crore|billion)|{_NUM_WORD_PATTERN})"
    rf"(?:[\s\-]+(?:and|{_NUM_WORD_PATTERN}))*"
    rf"(?:\s+(?:percent|pct|bps|usd|inr|eur|gbp|dollars?|rupees?|euros?|pounds?|units?|seats?|licenses?))?\b)",
    re.IGNORECASE,
)

_GLUE_WORDS_RE: Final[re.Pattern[str]] = re.compile(
    r"^[\s,]*(?:on|by|at|for|of|in|to|around|before|until|and|the|a|an)?[\s,]*$",
    re.IGNORECASE,
)
_LEADING_PREP_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?P<prep>on|by|at|for|before|until|around)\s+",
    re.IGNORECASE,
)
_LEADING_VERB_PREFIX_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?P<verb>(?:please\s+|let'?s\s+|we\s+will\s+|i'?ll\s+|can\s+you\s+)?"
    r"[a-z]+(?:\s+(?:on|by|at|for|to))?)\s+",
    re.IGNORECASE,
)

_SPOKEN_FILLER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:(?<!\w)(?:um+|uh+|erm+|er|ah+|hmm+)(?!\w)\s*[,;—–-]?\s*|"
    r",\s*(?:you know|like)\s*,|"
    r"^\s*(?:you know|well)\s*,\s*)",
    re.IGNORECASE,
)
_STUTTER_WORD_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(the|we|i|to|in|on|at|for|is|it|and|can|will)\s+\1\b",
    re.IGNORECASE,
)


def _detect_typed_spans_for_repair(segment: str) -> list[tuple[int, int, str]]:
    """Detect `(start, end, semantic_type)` spans (`TEMPORAL` or `QUANTITY`) in `segment`."""
    spans: list[tuple[int, int, str]] = []
    for tm in _QUICK_TEMPORAL_RE.finditer(segment):
        spans.append((tm.start(), tm.end(), "TEMPORAL"))

    for qm in _QUICK_QUANTITY_RE.finditer(segment):
        s, e = qm.start(), qm.end()
        # Skip if overlapping an already detected TEMPORAL span (e.g. "4pm", "March 15", "in 3 days")
        if any(not (e <= ts or s >= te) for ts, te, _ in spans):
            continue
        raw = qm.group(0).strip()
        if not raw:
            continue
        spans.append((s, e, "QUANTITY"))

    spans.sort(key=lambda item: (item[0], -item[1]))
    # Deduplicate nested overlaps
    deduped: list[tuple[int, int, str]] = []
    for s, e, kind in spans:
        if deduped and s < deduped[-1][1]:
            continue
        deduped.append((s, e, kind))
    return deduped


def _apply_single_repair_pass(text: str) -> tuple[str, bool]:
    """Find and retract the leftmost valid typed self-correction in `text`."""
    candidates = list(_REPAIR_CLUSTER_RE.finditer(text)) + list(_DASH_NO_REPAIR_RE.finditer(text))
    candidates.sort(key=lambda m: (m.start(), -(m.end() - m.start())))

    for match in candidates:
        m_start, m_end = match.start(), match.end()
        left_seg = text[:m_start]
        right_seg = text[m_end:]
        if not left_seg.strip() or not right_seg.strip():
            continue

        # Bound left_seg to current sentence
        sent_break = max(left_seg.rfind(". "), left_seg.rfind("! "), left_seg.rfind("? "))
        sent_offset = sent_break + 2 if sent_break != -1 else 0
        left_clause = left_seg[sent_offset:]

        # Bound right_seg before any subsequent repair marker or sentence break
        next_rep = _REPAIR_CLUSTER_RE.search(right_seg)
        right_limit = next_rep.start() if next_rep else len(right_seg)
        for punct in (". ", "! ", "? ", "; "):
            p_idx = right_seg.find(punct)
            if p_idx != -1 and p_idx < right_limit:
                right_limit = p_idx
        right_clause = right_seg[:right_limit]

        left_spans = _detect_typed_spans_for_repair(left_clause)
        right_spans = _detect_typed_spans_for_repair(right_clause)
        if not left_spans or not right_spans:
            continue

        # Collect the leading contiguous value group in `right_clause`
        first_r_start = right_spans[0][0]
        right_prefix = right_clause[:first_r_start]
        # Right value must start near the repair marker (optionally after a preposition or repeated short verb)
        if len(right_prefix.split()) > 3:
            continue

        right_group: list[tuple[int, int, str]] = [right_spans[0]]
        for nxt in right_spans[1:]:
            gap = right_clause[right_group[-1][1] : nxt[0]]
            if _GLUE_WORDS_RE.match(gap):
                right_group.append(nxt)
            else:
                break
        right_types = {kind for _, _, kind in right_group}

        # Collect the trailing contiguous value group at the end of `left_clause`
        last_l_end = left_spans[-1][1]
        if left_clause[last_l_end:].strip(" ,"):
            continue

        left_group_rev: list[tuple[int, int, str]] = [left_spans[-1]]
        for prev in reversed(left_spans[:-1]):
            gap = left_clause[prev[1] : left_group_rev[-1][0]]
            if _GLUE_WORDS_RE.match(gap):
                left_group_rev.append(prev)
            else:
                break
        left_group = list(reversed(left_group_rev))

        # Walk backward from the end of `left_group` keeping contiguous spans whose semantic type is in `right_types`
        retract_spans: list[tuple[int, int, str]] = []
        for sp in reversed(left_group):
            if sp[2] in right_types:
                retract_spans.append(sp)
            else:
                break
        if not retract_spans:
            continue
        retract_spans.reverse()

        retract_local_start = retract_spans[0][0]
        before_retract = left_clause[:retract_local_start]

        # Check if right_clause repeats the exact verb/preposition right before `retract_local_start`
        right_lead = right_prefix.strip().lower()
        if right_lead:
            before_stripped = before_retract.rstrip()
            if before_stripped.lower().endswith(right_lead):
                cand_pos = len(before_stripped) - len(right_lead)
                if cand_pos == 0 or not before_stripped[cand_pos - 1].isalnum():
                    retract_local_start = cand_pos
                    before_retract = left_clause[:retract_local_start]
        elif _LEADING_PREP_RE.match(right_clause):
            # Replacement starts with its own preposition (e.g. "on Wednesday"); retract trailing preposition on left too
            prep_tail = re.search(r"\b(?:on|by|at|for|before|until|around)\s+$", before_retract, re.IGNORECASE)
            if prep_tail:
                retract_local_start = prep_tail.start()
                before_retract = left_clause[:retract_local_start]

        abs_retract_start = sent_offset + retract_local_start
        prefix_kept = text[:abs_retract_start]
        suffix_kept = text[m_end:]

        if prefix_kept and not prefix_kept.endswith((" ", "\n")) and suffix_kept and not suffix_kept.startswith((" ", ",", ".")):
            rebuilt = f"{prefix_kept} {suffix_kept}"
        else:
            rebuilt = f"{prefix_kept}{suffix_kept}"
        rebuilt = re.sub(r"[ \t]{2,}", " ", rebuilt).strip()
        return rebuilt, True

    return text, False


_STRONG_LEXICAL_REPAIR_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<sep>\s*(?:[—–,;:]|--|\.\.\.)\s*|\s+)"
    r"(?P<markers>(?:(?:uh|um|er|oh|wait)\s*,?\s*)*"
    r"(?:no\s*,?\s*i\s+mean(?:t)?|wait\s*,?\s*no(?:\s*,?\s*i\s+mean(?:t)?)?|"
    r"i\s+mean(?:t)|scratch\s+that|strike\s+that|cancel\s+that|disregard\s+that|"
    r"make\s+(?:that|it)|correction))"
    r"(?P<post>\s*[,;—–:]?\s*)",
    re.IGNORECASE,
)

_LEXICAL_ANCHOR_STOPWORDS: Final[frozenset[str]] = frozenset(
    {
        "tell",
        "ask",
        "email",
        "send",
        "copy",
        "cc",
        "to",
        "for",
        "with",
        "from",
        "about",
        "on",
        "by",
        "at",
        "in",
        "is",
        "are",
        "was",
        "be",
        "mark",
        "it",
        "keep",
        "hold",
        "set",
        "use",
        "approve",
        "confirm",
        "share",
        "and",
        "or",
        "that",
        "the",
        "a",
        "an",
    }
)


def _apply_lexical_phrase_repair_pass(text: str) -> tuple[str, bool]:
    """Retract explicit word/name/short-phrase speech repairs (`'Tell Rajesh—no I mean Vikram—that...'`)."""
    for match in _STRONG_LEXICAL_REPAIR_RE.finditer(text):
        m_start, m_end = match.start(), match.end()
        left_seg = text[:m_start]
        right_seg = text[m_end:]
        if not left_seg.strip() or not right_seg.strip():
            continue

        sent_break = max(left_seg.rfind(". "), left_seg.rfind("! "), left_seg.rfind("? "))
        sent_offset = sent_break + 2 if sent_break != -1 else 0
        left_clause = left_seg[sent_offset:].rstrip(" ,;—–-")
        if not left_clause:
            continue

        # Bound replacement phrase up to trailing dash/comma/conjunction continuation or sentence break
        cont_match = re.search(
            r"(?:\s*(?:[—–]|--)\s*|\s*,\s+(?=(?:that|and|but|so|because|please|also)\b)|[.!?;])",
            right_seg,
            re.IGNORECASE,
        )
        rep_end = cont_match.start() if cont_match is not None else len(right_seg)
        rep_phrase = right_seg[:rep_end].strip(" ,")
        if not rep_phrase:
            continue
        rep_words = rep_phrase.split()
        if len(rep_words) > 6:
            continue

        # Guard: if replacement starts with a full discourse verb like "let's", skip lexical slot retraction
        if rep_words[0].lower() in {"let's", "lets", "we'll", "i'll", "please"} and len(rep_words) >= 4:
            continue

        left_words = left_clause.split()
        if not left_words:
            continue

        retract_word_count = 0
        first_rep_low = rep_words[0].lower()

        # 1. Repeated leading anchor word ("send to legal, scratch that, to finance" / "copy Rohan, no I mean copy Priya")
        for back_k in range(1, min(len(left_words), 6) + 1):
            if left_words[-back_k].lower().strip(",;:") == first_rep_low:
                retract_word_count = back_k
                break

        # 2. Proper-noun / capitalized name slot ("Tell Rajesh—no I mean Vikram—that...")
        if retract_word_count == 0 and rep_words[0][0].isupper():
            cap_count = 0
            for w in reversed(left_words):
                clean_w = w.strip(",;:")
                if (
                    clean_w
                    and clean_w[0].isupper()
                    and clean_w.lower() not in {"tell", "ask", "send", "copy", "email", "hi", "dear", "please"}
                ):
                    cap_count += 1
                else:
                    break
            if 1 <= cap_count <= 3:
                retract_word_count = cap_count

        # 3. Short trailing noun/adjective slot after an anchor verb/preposition ("mark it urgent, no I mean high priority")
        if retract_word_count == 0 and len(rep_words) <= 4:
            slot_count = 0
            for w in reversed(left_words):
                clean_low = w.strip(",;:").lower()
                if clean_low in _LEXICAL_ANCHOR_STOPWORDS:
                    break
                slot_count += 1
                if slot_count >= max(len(rep_words), 2):
                    break
            if 1 <= slot_count <= min(len(left_words), 4):
                retract_word_count = slot_count

        if retract_word_count <= 0:
            continue

        # Locate exact character start of the last `retract_word_count` tokens in `left_clause`
        token_spans = list(re.finditer(r"\S+", left_clause))
        if len(token_spans) < retract_word_count:
            continue
        retract_local_start = token_spans[-retract_word_count].start()
        abs_retract_start = sent_offset + retract_local_start

        prefix_kept = text[:abs_retract_start].rstrip()
        tail_after_rep = right_seg[rep_end:]
        # Strip leading em-dash / double-dash separator after parenthetical repair ("—no I mean Vikram—that...")
        tail_after_rep = re.sub(r"^\s*(?:[—–]|--)\s*", " ", tail_after_rep)

        rebuilt_mid = f"{prefix_kept} {rep_phrase}".strip() if prefix_kept else rep_phrase
        if tail_after_rep and not tail_after_rep.startswith((" ", ",", ".", "!", "?", ";", ":")):
            rebuilt = f"{rebuilt_mid} {tail_after_rep}"
        else:
            rebuilt = f"{rebuilt_mid}{tail_after_rep}"
        rebuilt = re.sub(r"[ \t]{2,}", " ", rebuilt).strip()
        return rebuilt, True

    return text, False


def strip_self_corrections(text: str) -> str:
    """`PROC-N02` Step 1: Delete intra-sentence retracted spans before extraction (`STEP_04A` § 2.1)."""
    if not text or not text.strip():
        return ""
    current = text.strip()
    for _ in range(8):
        updated, changed = _apply_single_repair_pass(current)
        if not changed:
            updated, changed = _apply_lexical_phrase_repair_pass(current)
        current = updated
        if not changed:
            break
    return current


def strip_spoken_fillers(text: str) -> str:
    """Remove spoken hesitations/disfluencies (`um`, `uh`, `you know`, stutters) cleanly."""
    if not text or not text.strip():
        return ""
    cleaned = _SPOKEN_FILLER_RE.sub(" ", text)
    cleaned = _STUTTER_WORD_RE.sub(r"\1", cleaned)
    cleaned = re.sub(r"\s+([,.;:?!])", r"\1", cleaned)
    cleaned = re.sub(r"[ \t]{2,}", " ", cleaned)
    return cleaned.strip(" ,;-")


# ============================================================================
# Step 2: Finite-State Numeric Transducer (`STEP_04A` § 2.2)
# ============================================================================

_DIGIT_QUANTITY_RE: Final[re.Pattern[str]] = re.compile(
    r"(?P<pre_curr>us\$|[\$₹€£]|(?:usd|inr|eur|gbp|rs\.?)(?=\s*\d))?\s*"
    r"(?P<int>\d{1,3}(?:,\d{2,3})+|\d+)(?:\.(?P<frac>\d+))?"
    r"(?:\s*(?P<scale>k|m|mn|b|bn|cr|crores?|lakhs?|lacs?|thousand|grand|million|billion))?"
    r"(?:\s*(?P<post_unit>%|percent|percentage|pct|bps|usd|inr|eur|gbp|"
    r"dollars?|bucks?|rupees?|euros?|pounds?|units?|seats?|licenses?))?(?!\w)",
    re.IGNORECASE,
)

_WORD_TOKEN_SPAN_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z₹$€£%][A-Za-z0-9₹$€£%.']*")


def _transduce_word_number_tokens(tokens: list[str]) -> float | None:
    """Finite-state transducer over spoken number words (`cardinals`, `point`, `double/triple`, scales)."""
    filtered = [t.lower() for t in tokens if t.lower() != "and"]
    if not filtered:
        return None
    if filtered == ["a"]:
        return None

    # Check if sequence uses `double` / `triple` digit-run mode (e.g. "four double five zero", "double seven")
    if any(t in {"double", "triple"} for t in filtered):
        digits_out: list[str] = []
        idx = 0
        while idx < len(filtered):
            tok = filtered[idx]
            if tok in {"double", "triple"}:
                rep = 2 if tok == "double" else 3
                if idx + 1 >= len(filtered):
                    return None
                nxt = filtered[idx + 1]
                if nxt in _SINGLE_DIGIT_WORDS:
                    digits_out.append(str(_SINGLE_DIGIT_WORDS[nxt]) * rep)
                    idx += 2
                    continue
                return None
            if tok in _SINGLE_DIGIT_WORDS:
                digits_out.append(str(_SINGLE_DIGIT_WORDS[tok]))
                idx += 1
                continue
            if tok == "point":
                digits_out.append(".")
                idx += 1
                continue
            if tok in _WORD_MULTIPLIERS and digits_out:
                base_val = float("".join(digits_out))
                return base_val * float(_WORD_MULTIPLIERS[tok])
            return None
        if not digits_out or digits_out == ["."]:
            return None
        return float("".join(digits_out))

    # Split integer vs fractional part around `point`
    if "point" in filtered:
        pt_idx = filtered.index("point")
        int_tokens = filtered[:pt_idx]
        rem_tokens = filtered[pt_idx + 1 :]
        frac_digits: list[str] = []
        trailing_scale = 1.0
        for r_idx, r_tok in enumerate(rem_tokens):
            if r_tok in _SINGLE_DIGIT_WORDS:
                frac_digits.append(str(_SINGLE_DIGIT_WORDS[r_tok]))
            elif r_tok in _TEEN_WORDS and not frac_digits:
                frac_digits.append(str(_TEEN_WORDS[r_tok]))
            elif r_tok in _WORD_MULTIPLIERS:
                trailing_scale *= float(_WORD_MULTIPLIERS[r_tok])
                # Any further multipliers
                for extra in rem_tokens[r_idx + 1 :]:
                    if extra in _WORD_MULTIPLIERS:
                        trailing_scale *= float(_WORD_MULTIPLIERS[extra])
                    else:
                        return None
                break
            else:
                return None
        if not frac_digits:
            return None
        int_val = _transduce_cardinal_int(int_tokens) if int_tokens else 0.0
        if int_val is None:
            return None
        combined = float(f"{int(int_val)}.{''.join(frac_digits)}")
        return combined * trailing_scale

    return _transduce_cardinal_int(filtered)


def _transduce_cardinal_int(tokens: list[str]) -> float | None:
    """Transduce cardinal integer word tokens with Indian/Western scale multipliers."""
    total = 0.0
    current = 0.0
    consumed_any = False

    for idx, tok in enumerate(tokens):
        if tok == "a":
            # Valid only immediately before a scale word ("a hundred", "a lakh", "a million")
            if idx + 1 < len(tokens) and tokens[idx + 1] in _WORD_MULTIPLIERS:
                current += 1.0
                consumed_any = True
                continue
            return None
        if tok in _SINGLE_DIGIT_WORDS:
            current += float(_SINGLE_DIGIT_WORDS[tok])
            consumed_any = True
        elif tok in _TEEN_WORDS:
            current += float(_TEEN_WORDS[tok])
            consumed_any = True
        elif tok in _TENS_WORDS:
            current += float(_TENS_WORDS[tok])
            consumed_any = True
        elif tok in _WORD_MULTIPLIERS:
            mult = float(_WORD_MULTIPLIERS[tok])
            if mult == 100.0:
                current = (current if current > 0.0 else 1.0) * 100.0
            else:
                total += (current if current > 0.0 else 1.0) * mult
                current = 0.0
            consumed_any = True
        else:
            return None

    if not consumed_any:
        return None
    return total + current


def extract_canonical_quantities(
    clean_text: str,
    *,
    excluded_ranges: Sequence[tuple[int, int]] = (),
) -> list[CanonicalQuantitySpan]:
    """`PROC-N02` Step 2: Extract `CanonicalQuantitySpan`s from cleaned utterance text."""
    if not clean_text:
        return []

    def _overlaps_excluded(s: int, e: int) -> bool:
        return any(not (e <= ex_s or s >= ex_e) for ex_s, ex_e in excluded_ranges)

    results: list[CanonicalQuantitySpan] = []
    occupied: list[tuple[int, int]] = list(excluded_ranges)

    # 1. Digit-based quantities
    for match in _DIGIT_QUANTITY_RE.finditer(clean_text):
        start, end = match.start(), match.end()
        # Trim leading whitespace if matched before currency
        raw_full = clean_text[start:end]
        l_strip_delta = len(raw_full) - len(raw_full.lstrip())
        start += l_strip_delta
        raw_span = clean_text[start:end]
        if _overlaps_excluded(start, end):
            continue
        # Skip alphanumeric identifier codes like INV-2049 or PO#100
        if start > 0 and clean_text[start - 1] in {"-", "_", "#", "/"} and start >= 2 and clean_text[start - 2].isalpha():
            continue

        pre_curr = match.group("pre_curr")
        int_part = match.group("int").replace(",", "")
        frac_part = match.group("frac")
        scale_raw = match.group("scale")
        post_unit = match.group("post_unit")

        try:
            dec_val = Decimal(f"{int_part}.{frac_part}" if frac_part else int_part)
        except InvalidOperation:
            continue

        if scale_raw:
            mult = _SUFFIX_SCALE_SHORTHAND.get(scale_raw.lower())
            if mult is not None:
                dec_val = dec_val * mult

        unit_norm: str | None = None
        if pre_curr:
            unit_norm = _CURRENCY_UNIT_CANON.get(pre_curr.lower().strip(), pre_curr.upper())
        elif post_unit:
            unit_norm = _CURRENCY_UNIT_CANON.get(post_unit.lower().strip(), post_unit.lower())

        results.append(
            CanonicalQuantitySpan(
                raw_span=raw_span,
                numeric_value=float(dec_val),
                currency_or_unit=unit_norm,
                char_start=start,
                char_end=end,
            )
        )
        occupied.append((start, end))

    # 2. Spoken word-number sequences (including hyphenated compounds like "seventy-five")
    word_matches: list[tuple[str, int, int]] = []
    for wm in re.finditer(r"[A-Za-z₹$€£%]+(?:\.[A-Za-z]+)?", clean_text):
        word_matches.append((wm.group(0), wm.start(), wm.end()))

    idx = 0
    n_words = len(word_matches)
    while idx < n_words:
        w_raw, w_start, w_end = word_matches[idx]
        w_low = w_raw.lower()
        if any(not (w_end <= oc_s or w_start >= oc_e) for oc_s, oc_e in occupied):
            idx += 1
            continue

        # Optional prefix currency word/symbol ("USD fifty thousand", "rupees two lakh")
        pre_unit: str | None = None
        seq_start_idx = idx
        if w_low in {"usd", "inr", "eur", "gbp", "rs", "rs.", "rupees", "dollars", "$", "₹", "€", "£"}:
            if idx + 1 < n_words and word_matches[idx + 1][0].lower() in _ALL_NUM_WORDS_SET:
                pre_unit = _CURRENCY_UNIT_CANON.get(w_low, w_low.upper())
                idx += 1
            else:
                idx += 1
                continue

        cur_low = word_matches[idx][0].lower()
        if cur_low not in _ALL_NUM_WORDS_SET:
            idx += 1
            continue

        num_tokens: list[str] = []
        end_idx = idx
        while end_idx < n_words:
            cand_raw, cand_s, cand_e = word_matches[end_idx]
            cand_low = cand_raw.lower()
            if any(not (cand_e <= oc_s or cand_s >= oc_e) for oc_s, oc_e in occupied):
                break
            # Ensure only spaces or hyphens separate consecutive words in the number phrase
            if end_idx > idx:
                between = clean_text[word_matches[end_idx - 1][2] : cand_s]
                if not re.fullmatch(r"[\s\-]+", between):
                    break
            if cand_low in _ALL_NUM_WORDS_SET:
                num_tokens.append(cand_low)
                end_idx += 1
            else:
                break

        # Trim trailing standalone "and" or "a"
        while num_tokens and num_tokens[-1] in {"and", "a"}:
            num_tokens.pop()
            end_idx -= 1

        # Guard against standalone article "a" or single "one" used as pronoun ("this one")
        if not num_tokens or (
            num_tokens == ["one"]
            and seq_start_idx > 0
            and word_matches[seq_start_idx - 1][0].lower() in {"this", "that", "which", "another", "each"}
        ):
            idx = max(idx + 1, end_idx)
            continue

        val = _transduce_word_number_tokens(num_tokens)
        if val is None:
            idx = max(idx + 1, end_idx)
            continue

        span_char_start = word_matches[seq_start_idx][1]
        span_char_end = word_matches[end_idx - 1][2]
        unit_final = pre_unit

        # Check optional trailing unit/currency word
        if end_idx < n_words:
            u_raw, u_s, u_e = word_matches[end_idx]
            between_u = clean_text[span_char_end:u_s]
            u_low = u_raw.lower()
            if re.fullmatch(r"\s*", between_u) and u_low in _CURRENCY_UNIT_CANON:
                if unit_final is None:
                    unit_final = _CURRENCY_UNIT_CANON[u_low]
                span_char_end = u_e
                end_idx += 1

        results.append(
            CanonicalQuantitySpan(
                raw_span=clean_text[span_char_start:span_char_end],
                numeric_value=val,
                currency_or_unit=unit_final,
                char_start=span_char_start,
                char_end=span_char_end,
            )
        )
        occupied.append((span_char_start, span_char_end))
        idx = end_idx

    results.sort(key=lambda item: item.char_start)
    return results


# ============================================================================
# Step 3: Anchor-Relative Temporal Resolver (`STEP_04A` § 2.3)
# ============================================================================

_CLOCK_PART_PAT: Final[str] = (
    r"(?:(?:0?[1-9]|1[0-2])(?::[0-5]\d)?\s*(?:a\.?m\.?|p\.?m\.?)|"
    r"(?:[01]\d|2[0-3]):[0-5]\d|"
    r"(?:noon|midnight|morning|eod|cob))"
)

_TEMPORAL_MASTER_RE: Final[re.Pattern[str]] = re.compile(
    rf"\b(?:"
    rf"(?P<in_hours>in\s+(?P<nh>\d+)\s+(?:hours?|hrs?))|"
    rf"(?P<in_days>in\s+(?P<nd>\d+)\s+days?(?:\s+(?:at\s+)?{_CLOCK_PART_PAT})?)|"
    rf"(?P<rel_day>day\s+after\s+tomorrow|tomorrow|tmrw|today|yesterday)"
    rf"(?:\s+(?:at\s+|by\s+)?(?P<rel_clock>{_CLOCK_PART_PAT}))?|"
    rf"(?P<eow>(?:by\s+|this\s+)?(?:end\s+of\s+(?:the\s+)?week|eow))|"
    rf"(?P<iso>(?P<iy>20\d{{2}})-(?P<im>0?[1-9]|1[0-2])-(?P<id>0?[1-9]|[12]\d|3[01]))"
    rf"(?:\s+(?:at\s+|by\s+)?(?P<iso_clock>{_CLOCK_PART_PAT}))?|"
    rf"(?P<md>(?P<mname>jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    rf"jul(?:y)?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    rf"\.?\s+(?P<mday>\d{{1,2}})(?:st|nd|rd|th)?(?:\s*,?\s*(?P<myear>20\d{{2}}))?)"
    rf"(?:\s+(?:at\s+|by\s+)?(?P<md_clock>{_CLOCK_PART_PAT}))?|"
    rf"(?:(?P<wd_mod>this|next|coming|on|by)\s+)?(?P<wd>mon(?:day)?|tue(?:s(?:day)?)?|"
    rf"wed(?:s|nesday)?|thu(?:r(?:s(?:day)?)?)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?)"
    rf"(?P<wd_next_wk>\s+next\s+week)?"
    rf"(?:\s+(?:at\s+|by\s+)?(?P<wd_clock>{_CLOCK_PART_PAT}))?|"
    rf"(?:(?P<time_prep>at|by|before)\s+)(?P<bare_clock>{_CLOCK_PART_PAT})"
    rf")\b",
    re.IGNORECASE,
)

_PARSE_CLOCK_SUB_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:(?P<h12>0?[1-9]|1[0-2])(?::(?P<m12>[0-5]\d))?\s*(?P<ampm>a\.?m\.?|p\.?m\.?)|"
    r"(?P<h24>[01]\d|2[0-3]):(?P<m24>[0-5]\d)|"
    r"(?P<named_t>noon|midnight|morning|eod|cob))$",
    re.IGNORECASE,
)


def _resolve_clock_subspan(raw_clock: str | None) -> tuple[time, bool]:
    """Return `(local_time, is_time_defaulted_17h)` for an optional clock subspan."""
    default_time = time(DefaultBusinessCutoffHour, 0, 0)
    if not raw_clock or not raw_clock.strip():
        return default_time, True

    m = _PARSE_CLOCK_SUB_RE.match(raw_clock.strip())
    if not m:
        return default_time, True

    named = m.group("named_t")
    if named:
        n_low = named.lower()
        if n_low in {"eod", "cob"}:
            return default_time, True
        if n_low == "noon":
            return time(12, 0, 0), False
        if n_low == "morning":
            return time(9, 0, 0), False
        if n_low == "midnight":
            return time(23, 59, 0), False

    if m.group("h12") is not None:
        hh = int(m.group("h12"))
        mm = int(m.group("m12") or "0")
        ampm = m.group("ampm").lower().replace(".", "")
        if ampm == "pm" and hh != 12:
            hh += 12
        elif ampm == "am" and hh == 12:
            hh = 0
        return time(hh, mm, 0), False

    hh24 = int(m.group("h24"))
    mm24 = int(m.group("m24"))
    return time(hh24, mm24, 0), False


def resolve_canonical_dates(
    clean_text: str,
    anchor_utc: datetime,
    actor_tz: str,
) -> tuple[list[CanonicalDateSpan], list[tuple[int, int]]]:
    """`PROC-N02` Step 3: Resolve anchor-relative dates/times in `actor_tz` (`STEP_04A` § 2.3)."""
    if anchor_utc.tzinfo is None or anchor_utc.utcoffset() is None:
        raise ValueError("anchor_utc must be a timezone-aware datetime.")

    tz = resolve_iana_tz(actor_tz)
    anchor_aware_utc = anchor_utc.astimezone(timezone.utc)
    anchor_local = anchor_aware_utc.astimezone(tz)
    anchor_date = anchor_local.date()

    spans: list[CanonicalDateSpan] = []
    matched_ranges: list[tuple[int, int]] = []

    for match in _TEMPORAL_MASTER_RE.finditer(clean_text):
        start, end = match.start(), match.end()
        raw_span = clean_text[start:end]

        if match.group("in_hours") is not None:
            nh = int(match.group("nh"))
            resolved = anchor_aware_utc + timedelta(hours=nh)
            spans.append(
                CanonicalDateSpan(
                    raw_span=raw_span,
                    resolved_utc=resolved,
                    local_tz=actor_tz,
                    is_time_defaulted_17h=False,
                )
            )
            matched_ranges.append((start, end))
            continue

        target_date: date
        clock_str: str | None = None

        if match.group("in_days") is not None:
            nd = int(match.group("nd"))
            target_date = anchor_date + timedelta(days=nd)
            # Extract trailing clock part if present
            tail_after_days = re.sub(r"^in\s+\d+\s+days?\s*(?:at\s+)?", "", raw_span, flags=re.IGNORECASE)
            clock_str = tail_after_days if tail_after_days != raw_span else None
        elif match.group("rel_day") is not None:
            r_low = " ".join(match.group("rel_day").lower().split())
            if r_low == "day after tomorrow":
                target_date = anchor_date + timedelta(days=2)
            elif r_low in {"tomorrow", "tmrw"}:
                target_date = anchor_date + timedelta(days=1)
            elif r_low == "yesterday":
                target_date = anchor_date - timedelta(days=1)
            else:
                target_date = anchor_date
            clock_str = match.group("rel_clock")
        elif match.group("eow") is not None:
            days_to_fri = (4 - anchor_date.weekday()) % 7
            target_date = anchor_date + timedelta(days=days_to_fri)
            clock_str = None
        elif match.group("iso") is not None:
            target_date = date(
                int(match.group("iy")),
                int(match.group("im")),
                int(match.group("id")),
            )
            clock_str = match.group("iso_clock")
        elif match.group("md") is not None:
            mm_num = _MONTH_TO_INT[match.group("mname").lower().rstrip(".")]
            dd_num = int(match.group("mday"))
            yr_num = int(match.group("myear")) if match.group("myear") else anchor_date.year
            target_date = date(yr_num, mm_num, dd_num)
            if match.group("myear") is None and target_date < anchor_date:
                target_date = date(yr_num + 1, mm_num, dd_num)
            clock_str = match.group("md_clock")
        elif match.group("wd") is not None:
            wd_target = _WEEKDAY_TO_INT[match.group("wd").lower()]
            wd_mod = (match.group("wd_mod") or "").lower()
            has_next_wk = bool(match.group("wd_next_wk"))
            days_ahead = (wd_target - anchor_date.weekday()) % 7
            if has_next_wk:
                # Explicitly next ISO week's <Weekday>
                days_to_next_mon = (7 - anchor_date.weekday()) % 7 or 7
                target_date = anchor_date + timedelta(days=days_to_next_mon + wd_target)
            elif wd_mod in {"next", "coming"}:
                if days_ahead == 0:
                    days_ahead = 7
                target_date = anchor_date + timedelta(days=days_ahead)
            else:
                target_date = anchor_date + timedelta(days=days_ahead)
            # Exclude preposition "on"/"by" from `raw_span` if desired? Keep exact matched span for clarity
            clock_str = match.group("wd_clock")
        else:
            # Bare "at 3pm" / "by EOD"
            target_date = anchor_date
            clock_str = match.group("bare_clock")

        local_t, is_default_17h = _resolve_clock_subspan(clock_str)
        local_dt = datetime.combine(target_date, local_t, tzinfo=tz)
        resolved_utc = local_dt.astimezone(timezone.utc)

        spans.append(
            CanonicalDateSpan(
                raw_span=raw_span,
                resolved_utc=resolved_utc,
                local_tz=actor_tz,
                is_time_defaulted_17h=is_default_17h,
            )
        )
        matched_ranges.append((start, end))

    return spans, matched_ranges


# ============================================================================
# Step 4: `±3`-Turn Pronominal Commitment Window Binder (`STEP_04A` § 2.4)
# ============================================================================

_PRONOMINAL_COMMITMENT_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:"
    r"(?:approve|approving|send|sending|wire|wiring|pay|paying|deliver|delivering|"
    r"ship|shipping|sign|signing|share|sharing|review|reviewing|confirm|confirming|"
    r"handle|handling|process|processing|close|closing|complete|completing|"
    r"clear|clearing|transfer|transferring|accept|accepting|execute|executing|"
    r"do|get|push|finalize|submit)\s+(?:on\s+|with\s+)?(?:the\s+same|it|that|this)\b|"
    r"\b(?:it|that|this)\s+(?:will\s+be|is)\s+"
    r"(?:approved|sent|wired|paid|delivered|shipped|signed|done|handled|confirmed)\b"
    r")",
    re.IGNORECASE,
)

_EXPLICIT_ID_SLOT_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:[A-Za-z]{2,8}[-_#]\d[\w\-]*)\b"
)


def _turn_referent_label(
    turn: UtteranceTurn,
    clean_text: str,
    turn_quantities: Sequence[CanonicalQuantitySpan],
) -> str | None:
    """Return canonical referent string if `turn` carries `entity_slot_key`, ID code, or quantity."""
    if turn.entity_slot_key and turn.entity_slot_key.strip():
        return turn.entity_slot_key.strip()
    id_match = _EXPLICIT_ID_SLOT_RE.search(clean_text)
    if id_match and turn_quantities:
        return f"{id_match.group(0)} ({turn_quantities[0].raw_span})"
    if id_match:
        return id_match.group(0)
    if turn_quantities:
        q0 = turn_quantities[0]
        if q0.currency_or_unit:
            return f"{q0.raw_span} [{q0.currency_or_unit} {q0.numeric_value:g}]"
        return q0.raw_span
    return None


def normalize_spoken_utterances(
    utterances: Sequence[UtteranceTurn | str],
    anchor_utc: datetime,
    actor_tz: str = "UTC",
) -> tuple[
    list[str],
    list[CanonicalQuantitySpan],
    list[CanonicalDateSpan],
    dict[int, str],
]:
    """Execute `PROC-N02` (`STEP_04A` § 2) over a sequence of spoken `UtteranceTurn`s.

    Returns `(retracted_clean_utterances, canonical_quantities, canonical_dates, bound_pronoun_links)`.
    """
    coerced_turns: list[UtteranceTurn] = [
        u if isinstance(u, UtteranceTurn) else UtteranceTurn(turn_index=idx, text=u)
        for idx, u in enumerate(utterances)
    ]

    clean_utterances: list[str] = []
    all_quantities: list[CanonicalQuantitySpan] = []
    all_dates: list[CanonicalDateSpan] = []
    per_turn_referents: list[str | None] = []

    for turn in coerced_turns:
        # 1. Retract spoken self-corrections FIRST so 0 retracted values leak downstream
        retracted = strip_self_corrections(turn.text)
        cleaned = strip_spoken_fillers(retracted)
        clean_utterances.append(cleaned)

        # 2. Resolve anchor-relative dates in `actor_tz`
        turn_dates, date_ranges = resolve_canonical_dates(cleaned, anchor_utc, actor_tz)
        all_dates.extend(turn_dates)

        # 3. Run finite-state numeric transducer outside matched temporal spans
        turn_quantities = extract_canonical_quantities(cleaned, excluded_ranges=date_ranges)
        all_quantities.extend(turn_quantities)

        per_turn_referents.append(_turn_referent_label(turn, cleaned, turn_quantities))

    # 4. `±3`-turn window (`{u_{t-3} .. u_{t+1}}`) pronominal commitment binder
    bound_pronoun_links: dict[int, str] = {}
    n_turns = len(coerced_turns)
    # Candidate offset priority: nearest backward first (-1), then cataphoric (+1), then -2, -3
    candidate_offsets: tuple[int, ...] = (-1, 1, -2, -3)

    for pos, (turn, cleaned) in enumerate(zip(coerced_turns, clean_utterances, strict=True)):
        if not _PRONOMINAL_COMMITMENT_RE.search(cleaned):
            continue
        for delta in candidate_offsets:
            j = pos + delta
            if 0 <= j < n_turns:
                ref = per_turn_referents[j]
                if ref is not None:
                    bound_pronoun_links[turn.turn_index] = ref
                    break

    return clean_utterances, all_quantities, all_dates, bound_pronoun_links


def normalize_spoken_transcript(
    utterances: Sequence[UtteranceTurn | str],
    anchor_utc: datetime,
    actor_tz: str = "UTC",
) -> SpokenNormalizationResult:
    """Typed wrapper returning `SpokenNormalizationResult` for `PROC-N02`."""
    clean_list, qty_list, date_list, pronoun_map = normalize_spoken_utterances(
        utterances,
        anchor_utc=anchor_utc,
        actor_tz=actor_tz,
    )
    return SpokenNormalizationResult(
        retracted_clean_utterances=tuple(clean_list),
        canonical_quantities=tuple(qty_list),
        canonical_dates=tuple(date_list),
        bound_pronoun_links=pronoun_map,
    )


# ============================================================================
# Step 5: Stateful On-the-Go Spoken Dictation Editor (`HTML5 Rambler Voice Box`)
# ============================================================================

_CMD_CLEAR_ALL_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:clear\s+(?:all|everything|dictation|text)|delete\s+(?:all|everything)|"
    r"start\s+over|reset\s+(?:all|dictation))\s*[.!]?\s*$",
    re.IGNORECASE,
)

_CMD_REMOVE_LAST_LINES_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:please\s+)?(?:remove|delete|scratch|drop|erase|undo)\s+"
    r"(?:the\s+|that\s+)?last\s+"
    r"(?:(?P<count>\d+|one|two|three)\s+)?"
    r"(?:lines?|sentences?|points?|items?|clauses?|parts?)\s*[.!]?\s*$",
    re.IGNORECASE,
)

_CMD_CHANGE_WORD_TO_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:please\s+)?(?:"
    r"(?:change|update|modify|correct|switch)\s+(?:the\s+(?:word|phrase|name|date|number|amount)\s+)?"
    r"['\"]?(?P<old1>.+?)['\"]?\s+(?:to|into)\s+['\"]?(?P<new1>.+?)['\"]?|"
    r"replace\s+(?:the\s+(?:word|phrase|name|date|number|amount)\s+)?"
    r"['\"]?(?P<old2>.+?)['\"]?\s+(?:with|by)\s+['\"]?(?P<new2>.+?)['\"]?|"
    r"instead\s+of\s+['\"]?(?P<old3>.+?)['\"]?\s*(?:,\s*)?(?:say|write|make\s+it|put|use)\s+"
    r"['\"]?(?P<new3>.+?)['\"]?"
    r")\s*[.!]?\s*$",
    re.IGNORECASE,
)

_CMD_DELETE_PHRASE_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:please\s+)?(?:remove|delete|drop|erase)\s+"
    r"(?:the\s+(?:word|phrase)\s+)?['\"]?(?P<target>[^.!]+?)['\"]?\s*[.!]?\s*$",
    re.IGNORECASE,
)

_CMD_FOLLOWUP_REPAIR_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:no\s*,?\s*i\s+mean(?:t)?|wait\s*,?\s*no(?:\s*,?\s*i\s+mean(?:t)?)?|"
    r"i\s+mean(?:t)|scratch\s+that|strike\s+that|actually\s*,?\s*make\s+(?:it|that)|"
    r"make\s+(?:it|that)|no\s*,?\s*make\s+(?:it|that)|correction)\s*[,;:\-—–]?\s*"
    r"(?P<replacement>.+?)\s*[.!]?\s*$",
    re.IGNORECASE,
)

_SPOKEN_COUNT_MAP: Final[dict[str, int]] = {
    "one": 1,
    "two": 2,
    "three": 3,
}


def _split_dictation_lines(existing: Sequence[str] | str) -> list[str]:
    if isinstance(existing, str):
        raw_items = [
            seg.strip()
            for line in existing.splitlines()
            for seg in re.split(r"(?<=[.!?])\s+", line.strip())
            if seg.strip()
        ]
        return raw_items
    return [str(item).strip() for item in existing if str(item).strip()]


def _replace_last_case_insensitive(source: str, old_span: str, new_span: str) -> tuple[str, bool]:
    pattern = re.compile(re.escape(old_span.strip()), re.IGNORECASE)
    matches = list(pattern.finditer(source))
    if not matches:
        return source, False
    last_m = matches[-1]
    updated = f"{source[: last_m.start()]}{new_span.strip()}{source[last_m.end() :]}"
    updated = re.sub(r"[ \t]{2,}", " ", updated).strip()
    return updated, True


def _apply_followup_repair_to_last_line(last_line: str, replacement: str) -> str:
    """Apply a standalone follow-up correction (`'no I mean Wednesday'` / `'make it $7,500'`) to `last_line`."""
    rep_clean = strip_spoken_fillers(strip_self_corrections(replacement)).strip(" .")
    if not rep_clean:
        return last_line

    # First try joining as an intra-sentence self-correction so typed TEMPORAL/QUANTITY/lexical repair runs!
    base_no_punct = last_line.rstrip(" .!?")
    combined_probe = f"{base_no_punct}—no, I mean {rep_clean}"
    retracted_probe = strip_self_corrections(combined_probe)
    if retracted_probe != combined_probe and "no, i mean" not in retracted_probe.lower():
        punct = "." if last_line.rstrip().endswith(".") and not retracted_probe.endswith((".", "!", "?")) else ""
        return f"{retracted_probe}{punct}"

    # Next check if both replacement and last_line contain a typed span anywhere (even mid-sentence!)
    rep_spans = _detect_typed_spans_for_repair(rep_clean)
    line_spans = _detect_typed_spans_for_repair(last_line)
    if rep_spans and line_spans and len(rep_clean.split()) <= 5:
        rep_types = {kind for _, _, kind in rep_spans}
        matching_line_spans = [sp for sp in line_spans if sp[2] in rep_types]
        if matching_line_spans:
            s_idx, e_idx, _ = matching_line_spans[-1]
            rebuilt = f"{last_line[:s_idx]}{rep_clean}{last_line[e_idx:]}"
            return re.sub(r"[ \t]{2,}", " ", rebuilt).strip()

    # If replacement is a full sentence/clause (>= 5 words), replace the last line altogether
    if len(rep_clean.split()) >= 5:
        return rep_clean

    # Otherwise replace trailing proper-noun or last word of `base_no_punct`
    words = base_no_punct.split()
    if words:
        words[-1] = rep_clean
        return " ".join(words)
    return rep_clean


def apply_spoken_dictation_edit(
    existing_lines_or_text: Sequence[str] | str,
    spoken_utterance: str,
) -> SpokenDictationEditResult:
    """Apply live spoken dictation or on-the-go voice edit commands onto an HTML5 dictation buffer.

    Supports (`0` I/O, `100%` pure deterministic):
    - Mid-sentence speech repairs (`'10th—no I mean 12th'`, `'tell Rajesh—no I mean Vikram'`).
    - Structural line commands (`'remove last line'`, `'delete last 2 sentences'`, `'clear all'`).
    - Targeted word/phrase edits (`'change Friday to Monday'`, `'replace urgent with priority'`,
      `'remove the word urgent'`).
    - Standalone follow-up repairs (`'no I mean 4:30 PM'`, `'scratch that, ask for SOW v3'`).
    """
    lines = _split_dictation_lines(existing_lines_or_text)
    applied: list[str] = []
    raw_utt = (spoken_utterance or "").strip()
    if not raw_utt:
        joined = "\n".join(lines)
        return SpokenDictationEditResult(
            lines=tuple(lines),
            combined_text=joined,
            applied_commands=(),
            last_cleaned_utterance="",
        )

    # Split multi-sentence utterances so e.g. "Remove last line. Also ask him for the NDA." executes both!
    clauses = [
        seg.strip()
        for seg in re.split(r"(?<=[.!?])\s+|\n+", raw_utt)
        if seg.strip()
    ]
    last_cleaned = ""

    for clause in clauses:
        if _CMD_CLEAR_ALL_RE.match(clause):
            lines.clear()
            applied.append("CLEAR_ALL")
            continue

        rem_m = _CMD_REMOVE_LAST_LINES_RE.match(clause)
        if rem_m is not None:
            raw_cnt = (rem_m.group("count") or "1").strip().lower()
            cnt = _SPOKEN_COUNT_MAP.get(raw_cnt, int(raw_cnt) if raw_cnt.isdigit() else 1)
            removed = 0
            for _ in range(max(1, cnt)):
                if lines:
                    lines.pop()
                    removed += 1
            applied.append(f"REMOVED_LAST_{removed}_LINE")
            continue

        chg_m = _CMD_CHANGE_WORD_TO_RE.match(clause)
        if chg_m is not None and lines:
            old_val = (chg_m.group("old1") or chg_m.group("old2") or chg_m.group("old3") or "").strip()
            new_val = (chg_m.group("new1") or chg_m.group("new2") or chg_m.group("new3") or "").strip()
            new_clean = strip_spoken_fillers(strip_self_corrections(new_val))
            replaced_any = False
            if old_val:
                for rev_idx in range(len(lines) - 1, -1, -1):
                    upd_line, ok = _replace_last_case_insensitive(lines[rev_idx], old_val, new_clean)
                    if ok:
                        lines[rev_idx] = upd_line
                        replaced_any = True
                        break
            if replaced_any:
                applied.append(f"REPLACED:{old_val}->{new_clean}")
                last_cleaned = new_clean
                continue

        del_m = _CMD_DELETE_PHRASE_RE.match(clause)
        if del_m is not None and lines:
            target_span = del_m.group("target").strip()
            if target_span and not re.search(r"\blast\s+(?:line|sentence|point)\b", target_span, re.IGNORECASE):
                deleted_any = False
                for rev_idx in range(len(lines) - 1, -1, -1):
                    upd_line, ok = _replace_last_case_insensitive(lines[rev_idx], target_span, "")
                    if ok:
                        cleaned_line = re.sub(r"\s+([,.;:?!])", r"\1", upd_line).strip(" ,;-")
                        if cleaned_line:
                            lines[rev_idx] = cleaned_line
                        else:
                            lines.pop(rev_idx)
                        deleted_any = True
                        break
                if deleted_any:
                    applied.append(f"DELETED:{target_span}")
                    continue

        fup_m = _CMD_FOLLOWUP_REPAIR_RE.match(clause)
        if fup_m is not None and lines:
            rep_body = fup_m.group("replacement").strip()
            lines[-1] = _apply_followup_repair_to_last_line(lines[-1], rep_body)
            applied.append("FOLLOWUP_SELF_CORRECTION")
            last_cleaned = lines[-1]
            continue

        # Standard spoken dictation sentence (with inline self-corrections & filler stripping)
        retracted = strip_self_corrections(clause)
        cleaned = strip_spoken_fillers(retracted)
        if cleaned:
            if retracted != clause:
                applied.append("INLINE_SELF_CORRECTION")
            else:
                applied.append("APPENDED_LINE")
            lines.append(cleaned)
            last_cleaned = cleaned

    combined = "\n".join(lines)
    return SpokenDictationEditResult(
        lines=tuple(lines),
        combined_text=combined,
        applied_commands=tuple(applied),
        last_cleaned_utterance=last_cleaned,
    )


proc_n02_normalize_spoken = normalize_spoken_utterances

__all__ = [
    "SpokenDictationEditResult",
    "SpokenNormalizationResult",
    "UtteranceTurn",
    "apply_spoken_dictation_edit",
    "extract_canonical_quantities",
    "normalize_spoken_transcript",
    "normalize_spoken_utterances",
    "proc_n02_normalize_spoken",
    "resolve_canonical_dates",
    "resolve_iana_tz",
    "strip_self_corrections",
    "strip_spoken_fillers",
]
