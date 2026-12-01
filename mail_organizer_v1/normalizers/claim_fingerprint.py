# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Structural root-claim fingerprinting & cross-channel deduplication (`STEP_04A` § 4 `PROC-N04`).

100% pure deterministic functions (zero I/O, zero SQL, zero network, zero LLM calls).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import hashlib
import hmac
import html
import re
from typing import Final
import unicodedata

# Wrapper prefixes (Re:, Fwd:, FW:, AW:, RV:, WG:, [EXTERNAL], etc.)
_SUBJECT_WRAPPER_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:\s*(?:(?:\[\s*(?:ext(?:ernal)?|fwd?|spam|security)\s*\])"
    r"|(?:re|fw|fwd|rv|aw|wg|sv|vs)\s*(?:\[\d+\])?\s*:)\s*)+",
    re.IGNORECASE,
)
_INLINE_SUBJECT_HEADER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?im)^\s*subject\s*:\s*",
)
_ALNUM_CODE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:[a-z]{1,8}[-_/#]?\d[\w\-/#]*|\d+[-_/#][a-z][\w\-/#]*)\b",
    re.IGNORECASE,
)

# Currency & quantity patterns
_CURRENCY_SYMBOL_MAP: Final[dict[str, str]] = {
    "$": "usd",
    "us$": "usd",
    "usd": "usd",
    "dollar": "usd",
    "dollars": "usd",
    "₹": "inr",
    "rs": "inr",
    "rs.": "inr",
    "inr": "inr",
    "rupee": "inr",
    "rupees": "inr",
    "€": "eur",
    "eur": "eur",
    "euro": "eur",
    "euros": "eur",
    "£": "gbp",
    "gbp": "gbp",
    "pound": "gbp",
    "pounds": "gbp",
    "%": "pct",
    "percent": "pct",
    "pct": "pct",
    "bps": "bps",
}

_SCALE_MULTIPLIER_MAP: Final[dict[str, Decimal]] = {
    "k": Decimal("1000"),
    "thousand": Decimal("1000"),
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

_PREFIX_CURR_NUM_RE: Final[re.Pattern[str]] = re.compile(
    r"(?<!\w)(us\$|[\$₹€£]|(?:usd|inr|eur|gbp|rs\.?)(?=\s*\d))\s*"
    r"(\d{1,3}(?:,\d{2,3})+|\d+)(?:\.(\d+))?\s*"
    r"(k|m|mn|b|bn|cr|crores?|lakhs?|lacs?|thousand|million|billion)?\b",
    re.IGNORECASE,
)
_SUFFIX_CURR_NUM_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(\d{1,3}(?:,\d{2,3})+|\d+)(?:\.(\d+))?\s*"
    r"(k|m|mn|b|bn|cr|crores?|lakhs?|lacs?|thousand|million|billion)?\s*"
    r"(usd|inr|eur|gbp|dollars?|rupees?|euros?|pounds?|percent|pct|bps|%)(?!\w)",
    re.IGNORECASE,
)
_STANDALONE_SCALED_NUM_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(\d{1,3}(?:,\d{2,3})+|\d+)(?:\.(\d+))?\s*"
    r"(cr|crores?|lakhs?|lacs?|thousand|million|billion)\b",
    re.IGNORECASE,
)
_PLAIN_COMMA_OR_LARGE_NUM_RE: Final[re.Pattern[str]] = re.compile(
    r"(?<![\w\-/#.$₹€£])(\d{1,3}(?:,\d{2,3})+|\d{3,})(?:\.(\d+))?(?![\w\-/#%])",
)

# Date & temporal normalization patterns
_MONTH_MAP: Final[dict[str, int]] = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "sept": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}

_WEEKDAY_CANON_MAP: Final[dict[str, str]] = {
    "mon": "monday",
    "monday": "monday",
    "tue": "tuesday",
    "tues": "tuesday",
    "tuesday": "tuesday",
    "wed": "wednesday",
    "weds": "wednesday",
    "wednesday": "wednesday",
    "thu": "thursday",
    "thur": "thursday",
    "thurs": "thursday",
    "thursday": "thursday",
    "fri": "friday",
    "friday": "friday",
    "sat": "saturday",
    "saturday": "saturday",
    "sun": "sunday",
    "sunday": "sunday",
}

_ISO_DATE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(20\d{2})[-/](0?[1-9]|1[0-2])[-/](0?[1-9]|[12]\d|3[01])\b"
)
_DMY_SLASH_DATE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(0?[1-9]|[12]\d|3[01])[/-](0?[1-9]|1[0-2])[/-](20\d{2})\b"
)
_MONTH_DAY_YEAR_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"\.?\s+(\d{1,2})(?:st|nd|rd|th)?(?:\s*,\s*|\s+)?(20\d{2})?\b",
    re.IGNORECASE,
)
_DAY_MONTH_YEAR_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(\d{1,2})(?:st|nd|rd|th)?\s+"
    r"(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"\.?(?:\s*,?\s*(20\d{2}))?\b",
    re.IGNORECASE,
)
_CLOCK_TIME_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:(0?[1-9]|1[0-2])(?::([0-5]\d))?\s*(am|pm)|([01]?\d|2[0-3]):([0-5]\d))\b",
    re.IGNORECASE,
)
_WEEKDAY_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(mon(?:day)?|tue(?:s(?:day)?)?|wed(?:s|nesday)?|thu(?:r(?:s(?:day)?)?)?|"
    r"fri(?:day)?|sat(?:urday)?|sun(?:day)?)\b",
    re.IGNORECASE,
)
_REL_DAY_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(today|tomorrow|tmrw|yesterday|eod|cob|eow)\b",
    re.IGNORECASE,
)

_POLARITY_TOKENS: Final[frozenset[str]] = frozenset(
    {
        "not",
        "no",
        "never",
        "cancel",
        "cancelled",
        "canceled",
        "revoke",
        "revoked",
        "reject",
        "rejected",
        "decline",
        "declined",
        "halt",
        "stop",
        "without",
        "hold",
    }
)

_CROSS_CHANNEL_STOPWORDS: Final[frozenset[str]] = frozenset(
    {
        "a",
        "about",
        "also",
        "am",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "been",
        "best",
        "by",
        "can",
        "cheers",
        "could",
        "dear",
        "did",
        "discussed",
        "do",
        "email",
        "follow",
        "following",
        "for",
        "from",
        "fyi",
        "good",
        "had",
        "has",
        "have",
        "hello",
        "here",
        "hey",
        "hi",
        "hope",
        "i",
        "in",
        "is",
        "it",
        "just",
        "kind",
        "kindly",
        "let",
        "me",
        "message",
        "morning",
        "msg",
        "my",
        "note",
        "of",
        "on",
        "our",
        "per",
        "ping",
        "pinging",
        "please",
        "pls",
        "plz",
        "quick",
        "re",
        "regards",
        "reminder",
        "see",
        "sincerely",
        "so",
        "team",
        "text",
        "thank",
        "thanks",
        "that",
        "the",
        "there",
        "this",
        "thx",
        "to",
        "too",
        "up",
        "us",
        "via",
        "warm",
        "was",
        "we",
        "well",
        "whatsapp",
        "will",
        "with",
        "would",
        "you",
        "your",
    }
)

_WORD_TOKEN_RE: Final[re.Pattern[str]] = re.compile(r"\b[a-z0-9][a-z0-9\-_/#]*\b")


@dataclass(frozen=True, slots=True)
class ClaimFingerprint:
    """Canonical cross-channel claim fingerprint & structural feature vector."""

    canonical_text: str
    canonical_tokens: tuple[str, ...]
    identifier_codes: tuple[str, ...]
    numeric_signatures: tuple[str, ...]
    temporal_signatures: tuple[str, ...]
    polarity_markers: tuple[str, ...]
    char_5grams_sha256: str
    claim_sha256: str
    claim_hmac: str | None
    simhash64: int


@dataclass(frozen=True, slots=True)
class ClaimMatchDecision:
    """Result of comparing two claims across channels for canonical deduplication."""

    is_duplicate: bool
    exact_hash_match: bool
    has_numeric_or_date_mutation: bool
    has_identifier_or_polarity_conflict: bool
    token_jaccard: float
    simhash_distance: int
    reason: str


def strip_reply_forward_wrappers(text: str) -> str:
    """Strip leading/inline `Fwd:`, `Re:`, `FW:`, `[EXTERNAL]`, and `Subject:` wrappers."""
    normalized = unicodedata.normalize("NFKC", html.unescape(text or ""))
    lines: list[str] = []
    for raw_line in normalized.splitlines():
        line = _INLINE_SUBJECT_HEADER_RE.sub("", raw_line.strip())
        line = _SUBJECT_WRAPPER_RE.sub("", line).strip()
        if line:
            lines.append(line)
    joined = " ".join(lines)
    return _SUBJECT_WRAPPER_RE.sub("", joined).strip()


def _format_decimal_canonical(val: Decimal) -> str:
    normalized = val.normalize()
    text = format(normalized, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def _parse_decimal_with_scale(
    int_part: str,
    frac_part: str | None,
    scale_raw: str | None,
) -> Decimal | None:
    digits = int_part.replace(",", "")
    raw_num = f"{digits}.{frac_part}" if frac_part else digits
    try:
        val = Decimal(raw_num)
    except InvalidOperation:
        return None
    if scale_raw:
        mult = _SCALE_MULTIPLIER_MAP.get(scale_raw.lower())
        if mult is not None:
            val = val * mult
    return val


def _extract_temporal_and_mask(text_lower: str) -> tuple[tuple[str, ...], str]:
    """Extract canonical temporal signatures and mask matched date/time spans."""
    temporal: set[str] = set()
    masked = text_lower

    def _repl_iso(m: re.Match[str]) -> str:
        yyyy, mm, dd = int(m.group(1)), int(m.group(2)), int(m.group(3))
        sig = f"date:{yyyy:04d}-{mm:02d}-{dd:02d}"
        temporal.add(sig)
        return f" {sig} "

    masked = _ISO_DATE_RE.sub(_repl_iso, masked)

    def _repl_dmy_slash(m: re.Match[str]) -> str:
        dd, mm, yyyy = int(m.group(1)), int(m.group(2)), int(m.group(3))
        sig = f"date:{yyyy:04d}-{mm:02d}-{dd:02d}"
        temporal.add(sig)
        return f" {sig} "

    masked = _DMY_SLASH_DATE_RE.sub(_repl_dmy_slash, masked)

    def _repl_mdy(m: re.Match[str]) -> str:
        mm = _MONTH_MAP[m.group(1).lower().rstrip(".")]
        dd = int(m.group(2))
        yyyy_raw = m.group(3)
        if yyyy_raw:
            sig = f"date:{int(yyyy_raw):04d}-{mm:02d}-{dd:02d}"
        else:
            sig = f"monthday:{mm:02d}-{dd:02d}"
        temporal.add(sig)
        return f" {sig} "

    masked = _MONTH_DAY_YEAR_RE.sub(_repl_mdy, masked)

    def _repl_dmy_words(m: re.Match[str]) -> str:
        dd = int(m.group(1))
        mm = _MONTH_MAP[m.group(2).lower().rstrip(".")]
        yyyy_raw = m.group(3)
        if yyyy_raw:
            sig = f"date:{int(yyyy_raw):04d}-{mm:02d}-{dd:02d}"
        else:
            sig = f"monthday:{mm:02d}-{dd:02d}"
        temporal.add(sig)
        return f" {sig} "

    masked = _DAY_MONTH_YEAR_RE.sub(_repl_dmy_words, masked)

    def _repl_clock(m: re.Match[str]) -> str:
        if m.group(1) is not None:
            hh = int(m.group(1))
            minute = int(m.group(2) or "0")
            ampm = m.group(3).lower()
            if ampm == "pm" and hh != 12:
                hh += 12
            elif ampm == "am" and hh == 12:
                hh = 0
        else:
            hh = int(m.group(4))
            minute = int(m.group(5))
        sig = f"time:{hh:02d}:{minute:02d}"
        temporal.add(sig)
        return f" {sig} "

    masked = _CLOCK_TIME_RE.sub(_repl_clock, masked)

    for wm in _WEEKDAY_RE.finditer(masked):
        canon_wd = _WEEKDAY_CANON_MAP[wm.group(1).lower()]
        temporal.add(f"weekday:{canon_wd}")

    for rm in _REL_DAY_RE.finditer(masked):
        tok = rm.group(1).lower()
        if tok == "tmrw":
            tok = "tomorrow"
        elif tok == "cob":
            tok = "eod"
        temporal.add(f"rel:{tok}")

    return tuple(sorted(temporal)), masked


def _extract_numerics_and_mask(text_lower: str) -> tuple[tuple[str, ...], str]:
    """Extract canonical numeric/currency signatures and replace in text."""
    numerics: set[str] = set()
    masked = text_lower

    def _repl_prefix(m: re.Match[str]) -> str:
        unit_raw = m.group(1).lower().strip()
        unit = _CURRENCY_SYMBOL_MAP.get(unit_raw, unit_raw.rstrip("."))
        val = _parse_decimal_with_scale(m.group(2), m.group(3), m.group(4))
        if val is None:
            return m.group(0)
        sig = f"{unit}:{_format_decimal_canonical(val)}"
        numerics.add(sig)
        return f" {sig} "

    masked = _PREFIX_CURR_NUM_RE.sub(_repl_prefix, masked)

    def _repl_suffix(m: re.Match[str]) -> str:
        val = _parse_decimal_with_scale(m.group(1), m.group(2), m.group(3))
        if val is None:
            return m.group(0)
        unit_raw = m.group(4).lower().strip()
        unit = _CURRENCY_SYMBOL_MAP.get(unit_raw, unit_raw)
        sig = f"{unit}:{_format_decimal_canonical(val)}"
        numerics.add(sig)
        return f" {sig} "

    masked = _SUFFIX_CURR_NUM_RE.sub(_repl_suffix, masked)

    def _repl_scaled(m: re.Match[str]) -> str:
        val = _parse_decimal_with_scale(m.group(1), m.group(2), m.group(3))
        if val is None:
            return m.group(0)
        sig = f"num:{_format_decimal_canonical(val)}"
        numerics.add(sig)
        return f" {sig} "

    masked = _STANDALONE_SCALED_NUM_RE.sub(_repl_scaled, masked)

    def _repl_plain(m: re.Match[str]) -> str:
        val = _parse_decimal_with_scale(m.group(1), m.group(2), None)
        if val is None:
            return m.group(0)
        sig = f"num:{_format_decimal_canonical(val)}"
        numerics.add(sig)
        return f" {sig} "

    masked = _PLAIN_COMMA_OR_LARGE_NUM_RE.sub(_repl_plain, masked)

    return tuple(sorted(numerics)), masked


def extract_identifier_codes(text: str) -> tuple[str, ...]:
    """Extract sorted alphanumeric identifier codes (e.g., `inv-2049`, `po-881`, `q3`)."""
    cleaned = strip_reply_forward_wrappers(text).lower()
    codes: set[str] = set()
    for match in _ALNUM_CODE_RE.finditer(cleaned):
        raw_code = match.group(0).strip("-_/#")
        # Exclude clock tokens (10am, 3pm) and ordinals (1st, 2nd, 3rd, 15th) and scale suffixes (5k, 2m)
        if re.fullmatch(r"\d+(?:am|pm|st|nd|rd|th|k|m|mn|b|bn|cr|h|hr|hrs|d|s|ms)", raw_code):
            continue
        canon_code = re.sub(r"[_/#]+", "-", raw_code)
        codes.add(canon_code)
    return tuple(sorted(codes))


def extract_sorted_char_5grams(text: str) -> tuple[str, ...]:
    """Extract sorted unique character 5-grams over canonicalized root text (`PROC-N04`)."""
    cleaned = strip_reply_forward_wrappers(text).lower()
    compact = re.sub(r"\s+", " ", cleaned).strip()
    if not compact:
        return ()
    if len(compact) < 5:
        return (compact,)
    grams = {compact[idx : idx + 5] for idx in range(len(compact) - 4)}
    return tuple(sorted(grams))


def compute_root_claim_hash(text: str, *, subject: str = "") -> str:
    """`PROC-N04` Structural Root-Claim Fingerprint (`STEP_04A` § 4).

    Lowercases root clean text, strips `Fwd:/Re:` wrappers, extracts sorted alphanumeric
    identifier codes + sorted character 5-grams, and returns deterministic SHA-256 hex.
    """
    clean_body = strip_reply_forward_wrappers(text).lower()
    if not clean_body and subject:
        clean_body = strip_reply_forward_wrappers(subject).lower()
    codes = extract_identifier_codes(clean_body)
    five_grams = extract_sorted_char_5grams(clean_body)
    payload = f"codes:{'|'.join(codes)}||5grams:{'|'.join(five_grams)}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


proc_n04_root_claim_fingerprint = compute_root_claim_hash


def compute_simhash64(weighted_features: Iterable[tuple[str, int] | str]) -> int:
    """Compute a deterministic 64-bit SimHash over `(feature, weight)` items."""
    accum = [0] * 64
    has_any = False
    for item in weighted_features:
        if isinstance(item, tuple):
            feat, weight = item
        else:
            feat, weight = item, 1
        if not feat or weight <= 0:
            continue
        has_any = True
        digest = hashlib.sha256(feat.encode("utf-8")).digest()
        hash64 = int.from_bytes(digest[:8], byteorder="big", signed=False)
        for bit_idx in range(64):
            if (hash64 >> bit_idx) & 1:
                accum[bit_idx] += weight
            else:
                accum[bit_idx] -= weight
    if not has_any:
        return 0
    result = 0
    for bit_idx in range(64):
        if accum[bit_idx] > 0:
            result |= 1 << bit_idx
    return result


def simhash_hamming_distance(simhash_a: int, simhash_b: int) -> int:
    """Return 64-bit Hamming distance (`0..64`) between two SimHash integers."""
    return ((simhash_a ^ simhash_b) & ((1 << 64) - 1)).bit_count()


def token_jaccard_similarity(tokens_a: Iterable[str], tokens_b: Iterable[str]) -> float:
    """Compute exact set Jaccard similarity in `[0.0, 1.0]`."""
    set_a = set(tokens_a)
    set_b = set(tokens_b)
    if not set_a and not set_b:
        return 1.0
    if not set_a or not set_b:
        return 0.0
    return len(set_a & set_b) / len(set_a | set_b)


def build_claim_fingerprint(
    text: str,
    *,
    subject: str = "",
    k_hmac: bytes | None = None,
) -> ClaimFingerprint:
    """Build a full cross-channel `ClaimFingerprint` preserving IDs, numbers, dates & polarity."""
    base = strip_reply_forward_wrappers(text)
    subj_clean = strip_reply_forward_wrappers(subject)
    combined_for_ids = f"{subj_clean} {base}".strip() if subj_clean else base

    id_codes = extract_identifier_codes(combined_for_ids)
    lowered = base.lower() if base else subj_clean.lower()

    # Mask identifier codes first so numbers inside INV-2049 do not become standalone numerics
    work = lowered
    for idx, code in enumerate(id_codes):
        escaped = re.escape(code).replace(r"\-", r"[-_/#]?")
        work = re.sub(rf"\b{escaped}\b", f" idslot{idx} ", work)

    temporal_sigs, work = _extract_temporal_and_mask(work)
    numeric_sigs, work = _extract_numerics_and_mask(work)

    polarity_found: set[str] = set()
    semantic_tokens: set[str] = set()

    for tok in _WORD_TOKEN_RE.findall(work):
        if tok.startswith("idslot"):
            continue
        if tok in _WEEKDAY_CANON_MAP:
            continue
        if tok in {"today", "tomorrow", "tmrw", "yesterday", "eod", "cob", "eow"}:
            continue
        if tok in _POLARITY_TOKENS:
            canon_pol = "cancelled" if tok in {"cancel", "cancelled", "canceled"} else tok
            polarity_found.add(canon_pol)
            semantic_tokens.add(f"pol:{canon_pol}")
            continue
        if tok in _CROSS_CHANNEL_STOPWORDS:
            continue
        if len(tok) <= 1 and not tok.isdigit():
            continue
        semantic_tokens.add(tok)

    for code in id_codes:
        semantic_tokens.add(f"id:{code}")
    for num_sig in numeric_sigs:
        semantic_tokens.add(num_sig)
    for tmp_sig in temporal_sigs:
        semantic_tokens.add(tmp_sig)

    canonical_tokens = tuple(sorted(semantic_tokens))
    canonical_text = " ".join(canonical_tokens)
    polarity_markers = tuple(sorted(polarity_found))

    root_5gram_sha = compute_root_claim_hash(base, subject=subject)
    claim_payload = (
        f"tokens:{'|'.join(canonical_tokens)}"
        f"||ids:{'|'.join(id_codes)}"
        f"||nums:{'|'.join(numeric_sigs)}"
        f"||dates:{'|'.join(temporal_sigs)}"
        f"||pol:{'|'.join(polarity_markers)}"
    )
    claim_sha = hashlib.sha256(claim_payload.encode("utf-8")).hexdigest()
    claim_mac = (
        hmac.new(k_hmac, claim_payload.encode("utf-8"), hashlib.sha256).hexdigest()
        if k_hmac is not None
        else None
    )

    weighted_feats: list[tuple[str, int]] = []
    for tok in canonical_tokens:
        if tok.startswith(("id:", "usd:", "inr:", "eur:", "gbp:", "pct:", "num:", "date:")):
            weighted_feats.append((tok, 4))
        elif tok.startswith(("weekday:", "time:", "monthday:", "rel:", "pol:")):
            weighted_feats.append((tok, 3))
        else:
            weighted_feats.append((tok, 2))
    for gram in extract_sorted_char_5grams(canonical_text):
        weighted_feats.append((f"g5:{gram}", 1))

    simhash_val = compute_simhash64(weighted_feats)

    return ClaimFingerprint(
        canonical_text=canonical_text,
        canonical_tokens=canonical_tokens,
        identifier_codes=id_codes,
        numeric_signatures=numeric_sigs,
        temporal_signatures=temporal_sigs,
        polarity_markers=polarity_markers,
        char_5grams_sha256=root_5gram_sha,
        claim_sha256=claim_sha,
        claim_hmac=claim_mac,
        simhash64=simhash_val,
    )


def _numeric_values_only(sigs: tuple[str, ...]) -> tuple[str, ...]:
    """Extract normalized numeric magnitudes so `num:5000` vs `usd:5000` can be reconciled."""
    vals = {sig.split(":", 1)[1] for sig in sigs if ":" in sig}
    return tuple(sorted(vals))


def _currencies_conflict(sigs_a: tuple[str, ...], sigs_b: tuple[str, ...]) -> bool:
    explicit_units_a = {
        sig.split(":", 1)[0]
        for sig in sigs_a
        if ":" in sig and sig.split(":", 1)[0] != "num"
    }
    explicit_units_b = {
        sig.split(":", 1)[0]
        for sig in sigs_b
        if ":" in sig and sig.split(":", 1)[0] != "num"
    }
    return bool(explicit_units_a and explicit_units_b and explicit_units_a != explicit_units_b)


def are_claims_cross_channel_duplicates(
    claim_a: str | ClaimFingerprint,
    claim_b: str | ClaimFingerprint,
    *,
    jaccard_threshold: float = 0.55,
    max_simhash_distance: int = 16,
) -> ClaimMatchDecision:
    """Determine if two cross-channel claims (e.g. WhatsApp + Email) represent the same obligation.

    Strictly rejects deduplication whenever numeric values, temporal deadlines, identifier codes,
    or polarity/negation markers mutate across the two claims.
    """
    fp_a = claim_a if isinstance(claim_a, ClaimFingerprint) else build_claim_fingerprint(claim_a)
    fp_b = claim_b if isinstance(claim_b, ClaimFingerprint) else build_claim_fingerprint(claim_b)

    jaccard = token_jaccard_similarity(fp_a.canonical_tokens, fp_b.canonical_tokens)
    hamming = simhash_hamming_distance(fp_a.simhash64, fp_b.simhash64)

    if fp_a.claim_sha256 == fp_b.claim_sha256 or (
        fp_a.char_5grams_sha256 == fp_b.char_5grams_sha256 and fp_a.canonical_text != ""
    ):
        return ClaimMatchDecision(
            is_duplicate=True,
            exact_hash_match=True,
            has_numeric_or_date_mutation=False,
            has_identifier_or_polarity_conflict=False,
            token_jaccard=jaccard,
            simhash_distance=hamming,
            reason="EXACT_CANONICAL_CLAIM_HASH",
        )

    # 1. Check numeric or temporal parameter mutation
    nums_differ = False
    if fp_a.numeric_signatures != fp_b.numeric_signatures:
        if _numeric_values_only(fp_a.numeric_signatures) != _numeric_values_only(
            fp_b.numeric_signatures
        ) or _currencies_conflict(fp_a.numeric_signatures, fp_b.numeric_signatures):
            nums_differ = True

    dates_differ = fp_a.temporal_signatures != fp_b.temporal_signatures
    has_num_or_date_mutation = nums_differ or dates_differ

    # 2. Check hard identifier code or polarity conflict
    ids_conflict = bool(
        fp_a.identifier_codes
        and fp_b.identifier_codes
        and fp_a.identifier_codes != fp_b.identifier_codes
    )
    polarity_conflict = bool(fp_a.polarity_markers) != bool(fp_b.polarity_markers)
    has_id_or_pol_conflict = ids_conflict or polarity_conflict

    if has_num_or_date_mutation:
        return ClaimMatchDecision(
            is_duplicate=False,
            exact_hash_match=False,
            has_numeric_or_date_mutation=True,
            has_identifier_or_polarity_conflict=has_id_or_pol_conflict,
            token_jaccard=jaccard,
            simhash_distance=hamming,
            reason="PARAMETER_REVISION_NUMERIC_OR_DATE_MUTATION",
        )

    if has_id_or_pol_conflict:
        return ClaimMatchDecision(
            is_duplicate=False,
            exact_hash_match=False,
            has_numeric_or_date_mutation=False,
            has_identifier_or_polarity_conflict=True,
            token_jaccard=jaccard,
            simhash_distance=hamming,
            reason="IDENTIFIER_OR_POLARITY_CONFLICT",
        )

    is_dup = jaccard >= jaccard_threshold or (
        jaccard >= 0.40 and hamming <= max_simhash_distance
    )
    return ClaimMatchDecision(
        is_duplicate=is_dup,
        exact_hash_match=False,
        has_numeric_or_date_mutation=False,
        has_identifier_or_polarity_conflict=False,
        token_jaccard=jaccard,
        simhash_distance=hamming,
        reason="CROSS_CHANNEL_SEMANTIC_MATCH" if is_dup else "DISTINCT_CLAIMS",
    )


__all__ = [
    "ClaimFingerprint",
    "ClaimMatchDecision",
    "are_claims_cross_channel_duplicates",
    "build_claim_fingerprint",
    "compute_root_claim_hash",
    "compute_simhash64",
    "extract_identifier_codes",
    "extract_sorted_char_5grams",
    "proc_n04_root_claim_fingerprint",
    "simhash_hamming_distance",
    "strip_reply_forward_wrappers",
    "token_jaccard_similarity",
]
