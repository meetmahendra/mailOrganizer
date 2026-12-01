# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Dual-path HTML DOM & plain-text quote/signature/boilerplate stripper (`STEP_04A` § 1 `PROC-N01`).

Implements:
- HTML structural DOM quote & signature stripping while preserving inline interleaved replies.
- Plain-text quote-header partitioning (`On ... wrote:`, Outlook `From:/Sent:`, `Forwarded message`,
  trailing `>= 2` contiguous `^>+` blocks) while preserving inline interleaved answers.
- 5-word shingle corpus frequency weighting (`b_i < 0.80` retained).
- Pure-forward detection (`is_pure_forward`) and `PROC-N04` root-claim fingerprinting.
- Late loop-in historical quote recovery (`is_first_seen_thread == True`).

100% pure deterministic functions (zero I/O, zero SQL, zero network, zero LLM calls).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
import hashlib
import html
from html.parser import HTMLParser
import re
from typing import Final

from mail_organizer_v1.contracts import HistoricalQuoteSegment, QuoteStripResult
from mail_organizer_v1.normalizers.claim_fingerprint import compute_root_claim_hash
from mail_organizer_v1.normalizers.quote_chain_segmenter import segment_quote_chain

_HTML_DETECTION_RE: Final[re.Pattern[str]] = re.compile(
    r"<\s*(?:!doctype|html|body|div|blockquote|p|br|table|span)\b",
    re.IGNORECASE,
)

# Subject / body forward markers
_SUBJECT_FWD_PREFIX_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:\[\s*ext(?:ernal)?\s*\]\s*)*(?:fwd?|rv|wg)\s*:",
    re.IGNORECASE,
)
_BODY_FWD_DIVIDER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?im)(?:^[-_]{3,}\s*Forwarded message\s*[-_]*$|^Begin forwarded message\s*:$)",
)

# Plain-text quote-header boundary patterns (`STEP_04A` § 1.1)
_ON_WROTE_LINE_RE: Final[re.Pattern[str]] = re.compile(
    r"^On\s+.+\bwrote\s*:\s*$",
    re.IGNORECASE,
)
_ON_WRAP_START_RE: Final[re.Pattern[str]] = re.compile(r"^On\s+.+", re.IGNORECASE)
_WROTE_WRAP_END_RE: Final[re.Pattern[str]] = re.compile(r".+\bwrote\s*:\s*$", re.IGNORECASE)
_ORIG_OR_FWD_DIVIDER_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:[-_]{3,}\s*(?:Original Message|Forwarded message)\s*[-_]*|"
    r"Begin forwarded message\s*:)\s*$",
    re.IGNORECASE,
)
_FROM_LINE_RE: Final[re.Pattern[str]] = re.compile(r"^From\s*:\s*.+$", re.IGNORECASE)
_SENT_OR_DATE_LINE_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:Sent|Date)\s*:\s*.+$", re.IGNORECASE
)
_QUOTE_LINE_RE: Final[re.Pattern[str]] = re.compile(r"^[ \t]*>+")

# Signatures & corporate legal disclaimers
_SIG_DELIMITER_RE: Final[re.Pattern[str]] = re.compile(r"^(?:-- ?|— ?|___+)\s*$")
_MOBILE_SIGN_OFF_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:Sent from my (?:iPhone|iPad|Galaxy|Android|BlackBerry|Pixel)|"
    r"Sent from (?:Outlook|Yahoo Mail|Proton Mail|Mail) for (?:iOS|Android|Windows|Mac)|"
    r"Get Outlook for (?:iOS|Android))\b",
    re.IGNORECASE,
)
_CLOSING_SALUTATION_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:best regards|kind regards|warm regards|regards|sincerely|cheers|best|many thanks|thank you|thanks)"
    r"\s*[,!]?\s*$",
    re.IGNORECASE,
)
_LEGAL_DISCLAIMER_RE: Final[re.Pattern[str]] = re.compile(
    r"(?:confidentiality notice\s*:|"
    r"this (?:e-?mail|message) (?:and any attachments )?(?:is|are) confidential|"
    r"if you are not the intended recipient|"
    r"unauthorized review, use, disclosure, or distribution is prohibited|"
    r"please consider the environment before printing)",
    re.IGNORECASE,
)

# Directive verbs blocking `is_pure_forward` (`STEP_04A` § 1.3)
_DIRECTIVE_VERBS: Final[frozenset[str]] = frozenset(
    {
        "action",
        "address",
        "advise",
        "align",
        "answer",
        "approve",
        "assign",
        "authorize",
        "call",
        "cancel",
        "chase",
        "check",
        "clarify",
        "close",
        "complete",
        "confirm",
        "counter",
        "decide",
        "decline",
        "delegate",
        "deliver",
        "draft",
        "escalate",
        "execute",
        "expedite",
        "finalize",
        "fix",
        "follow",
        "handle",
        "hold",
        "investigate",
        "issue",
        "loop",
        "pay",
        "prepare",
        "prioritize",
        "process",
        "provide",
        "push",
        "reject",
        "reply",
        "resolve",
        "respond",
        "review",
        "revise",
        "schedule",
        "send",
        "share",
        "ship",
        "sign",
        "submit",
        "take",
        "transfer",
        "update",
        "upload",
        "validate",
        "verify",
        "weigh",
        "wire",
    }
)

_WORD_RE: Final[re.Pattern[str]] = re.compile(r"\b[a-zA-Z0-9']+\b")


# ============================================================================
# HTML Structural DOM Parser (Path A — Preserving Inline Interleaved Replies)
# ============================================================================


@dataclass
class _DomNode:
    tag: str
    attrs: dict[str, str]
    children: list[_DomNode | str] = field(default_factory=list)


class _SimpleDomBuilder(HTMLParser):
    """Pure-stdlib DOM tree builder for structural email quote/signature analysis."""

    _VOID_TAGS: Final[frozenset[str]] = frozenset(
        {"br", "hr", "img", "meta", "link", "input", "col", "area", "base"}
    )

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = _DomNode(tag="root", attrs={})
        self._stack: list[_DomNode] = [self.root]

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag_l = tag.lower()
        attr_dict = {k.lower(): (v or "") for k, v in attrs}
        node = _DomNode(tag=tag_l, attrs=attr_dict)
        self._stack[-1].children.append(node)
        if tag_l not in self._VOID_TAGS:
            self._stack.append(node)

    def handle_endtag(self, tag: str) -> None:
        tag_l = tag.lower()
        for idx in range(len(self._stack) - 1, 0, -1):
            if self._stack[idx].tag == tag_l:
                del self._stack[idx:]
                break

    def handle_data(self, data: str) -> None:
        if data:
            self._stack[-1].children.append(data)


_SKIP_DOM_TAGS: Final[frozenset[str]] = frozenset({"script", "style", "head", "title"})
_BLOCK_DOM_TAGS: Final[frozenset[str]] = frozenset(
    {"p", "div", "blockquote", "tr", "li", "h1", "h2", "h3", "h4", "h5", "h6", "section", "article", "table"}
)
_SIGNATURE_CLASS_TOKENS: Final[tuple[str, ...]] = (
    "gmail_signature",
    "x_gmail_signature",
    "apple-mail-signature",
    "moz-signature",
    "yahoo_signature",
    "ms-outlook-mobile-signature",
    "protonmail_signature",
    "email-signature",
)
_QUOTE_WRAPPER_CLASS_TOKENS: Final[tuple[str, ...]] = (
    "gmail_quote",
    "x_gmail_quote",
    "yahoo_quoted",
    "protonmail_quote",
    "moz-cite-prefix",
    "gmail_attr",
)
_INLINE_REPLY_TOKENS: Final[tuple[str, ...]] = (
    "inline-reply",
    "reply-inline",
    "authored-inline",
)


def _node_classes_and_id(node: _DomNode) -> tuple[str, str]:
    cls = node.attrs.get("class", "").lower()
    elem_id = node.attrs.get("id", "").lower()
    return cls, elem_id


def _is_signature_node(node: _DomNode) -> bool:
    cls, elem_id = _node_classes_and_id(node)
    combined = f"{cls} {elem_id}"
    return any(tok in combined for tok in _SIGNATURE_CLASS_TOKENS) or elem_id == "signature"


def _is_explicit_inline_reply_node(node: _DomNode) -> bool:
    cls, elem_id = _node_classes_and_id(node)
    combined = f"{cls} {elem_id}"
    if any(tok in combined for tok in _INLINE_REPLY_TOKENS):
        return True
    return node.attrs.get("data-inline-reply", "").lower() == "true"


def _is_outlook_reply_fwd_header(node: _DomNode) -> bool:
    _, elem_id = _node_classes_and_id(node)
    return elem_id in {"divrplyfwdmsg", "x_divrplyfwdmsg"}


def _is_attribution_node(node: _DomNode, plain_text: str) -> bool:
    cls, _ = _node_classes_and_id(node)
    if "gmail_attr" in cls or "moz-cite-prefix" in cls:
        return True
    stripped = " ".join(plain_text.split())
    return bool(_ON_WROTE_LINE_RE.match(stripped) or _ORIG_OR_FWD_DIVIDER_RE.match(stripped))


def _render_node_plain(node: _DomNode, *, quote_depth: int = 0) -> str:
    """Render a DOM subtree to plain text (preserving nested `<blockquote>` as `>`)."""
    if node.tag in _SKIP_DOM_TAGS:
        return ""
    if node.tag == "br":
        return "\n"
    if node.tag == "hr":
        return "\n-----\n"

    next_depth = quote_depth + (1 if node.tag == "blockquote" else 0)
    parts: list[str] = []
    for child in node.children:
        if isinstance(child, str):
            parts.append(child)
        else:
            parts.append(_render_node_plain(child, quote_depth=next_depth))

    joined = "".join(parts)
    if node.tag == "blockquote":
        prefixed_lines = [
            f"> {ln}" if ln.strip() else ">"
            for ln in joined.strip("\n").splitlines()
        ]
        return "\n" + "\n".join(prefixed_lines) + "\n"
    if node.tag in _BLOCK_DOM_TAGS:
        return f"\n{joined}\n"
    return joined


def _contains_explicit_inline_reply_descendant(node: _DomNode) -> bool:
    if _is_explicit_inline_reply_node(node):
        return True
    for child in node.children:
        if isinstance(child, _DomNode) and _contains_explicit_inline_reply_descendant(child):
            return True
    return False


def _partition_html_dom(raw_html: str) -> tuple[str, str, int, bool]:
    """Partition HTML email into `(authored_text, quoted_chain_text, stripped_sig_chars, has_fwd_marker)`."""
    builder = _SimpleDomBuilder()
    builder.feed(raw_html)
    builder.close()

    authored_parts: list[str] = []
    quoted_parts: list[str] = []
    stripped_sig_chars = 0
    has_fwd_marker = bool(_BODY_FWD_DIVIDER_RE.search(raw_html))

    def _walk_container(container: _DomNode, *, inside_quote_wrapper: bool = False) -> None:
        nonlocal stripped_sig_chars, has_fwd_marker
        outlook_tail_triggered = False

        for child in container.children:
            if isinstance(child, str):
                if outlook_tail_triggered:
                    quoted_parts.append(child)
                elif inside_quote_wrapper:
                    # Unquoted raw text directly inside a quote wrapper: check if attribution vs inline reply
                    stripped_txt = child.strip()
                    if not stripped_txt:
                        authored_parts.append(child)
                    elif _ON_WROTE_LINE_RE.match(" ".join(stripped_txt.split())) or _ORIG_OR_FWD_DIVIDER_RE.match(stripped_txt):
                        if "forwarded message" in stripped_txt.lower():
                            has_fwd_marker = True
                        quoted_parts.append(f"\n{stripped_txt}\n")
                    else:
                        authored_parts.append(child)
                else:
                    authored_parts.append(child)
                continue

            if child.tag in _SKIP_DOM_TAGS:
                continue

            if child.tag == "br":
                if outlook_tail_triggered:
                    quoted_parts.append("\n")
                else:
                    authored_parts.append("\n")
                continue

            if outlook_tail_triggered:
                rendered = _render_node_plain(child)
                if "forwarded message" in rendered.lower():
                    has_fwd_marker = True
                quoted_parts.append(rendered)
                continue

            if _is_signature_node(child):
                sig_txt = _render_node_plain(child).strip()
                stripped_sig_chars += len(sig_txt)
                continue

            if _is_outlook_reply_fwd_header(child):
                outlook_tail_triggered = True
                hdr_txt = _render_node_plain(child).strip()
                if "forwarded message" in hdr_txt.lower():
                    has_fwd_marker = True
                quoted_parts.append(f"\n-----Original Message-----\n{hdr_txt}\n")
                continue

            if child.tag == "blockquote":
                if _contains_explicit_inline_reply_descendant(child):
                    _walk_blockquote_with_inline(child)
                else:
                    q_txt = _render_node_plain(child, quote_depth=0)
                    if "forwarded message" in q_txt.lower():
                        has_fwd_marker = True
                    quoted_parts.append(q_txt)
                continue

            cls, _ = _node_classes_and_id(child)
            is_quote_wrap = any(tok in cls for tok in _QUOTE_WRAPPER_CLASS_TOKENS)
            child_plain = _render_node_plain(child)

            if _is_attribution_node(child, child_plain):
                if "forwarded message" in child_plain.lower():
                    has_fwd_marker = True
                quoted_parts.append(f"\n{child_plain.strip()}\n")
                continue

            if is_quote_wrap:
                # Walk inside `gmail_quote` so inline reply blocks outside `<blockquote>` are preserved!
                _walk_container(child, inside_quote_wrapper=True)
                continue

            if child.tag in _BLOCK_DOM_TAGS:
                authored_parts.append("\n")
                _walk_container(child, inside_quote_wrapper=inside_quote_wrapper)
                authored_parts.append("\n")
            else:
                _walk_container(child, inside_quote_wrapper=inside_quote_wrapper)

    def _walk_blockquote_with_inline(bq_node: _DomNode) -> None:
        for sub in bq_node.children:
            if isinstance(sub, str):
                if sub.strip():
                    quoted_parts.append(f"\n> {sub.strip()}\n")
            elif _is_explicit_inline_reply_node(sub):
                authored_parts.append(f"\n{_render_node_plain(sub).strip()}\n")
            elif _contains_explicit_inline_reply_descendant(sub):
                _walk_blockquote_with_inline(sub)
            else:
                sub_txt = _render_node_plain(sub, quote_depth=1)
                quoted_parts.append(sub_txt)

    _walk_container(builder.root)

    authored_joined = re.sub(r"\n{3,}", "\n\n", "".join(authored_parts)).strip()
    quoted_joined = re.sub(r"\n{3,}", "\n\n", "".join(quoted_parts)).strip()
    return authored_joined, quoted_joined, stripped_sig_chars, has_fwd_marker


# ============================================================================
# Plain-Text Partitioner (Path B — Trailing Boundaries + Inline Replies)
# ============================================================================


def _find_plain_trailing_header_boundary(lines: list[str]) -> tuple[int | None, bool]:
    """Find the earliest explicit quote/forward header line index in plain text."""
    total = len(lines)
    for idx, raw_line in enumerate(lines):
        stripped = raw_line.strip()
        if not stripped:
            continue
        if _ORIG_OR_FWD_DIVIDER_RE.match(stripped):
            is_fwd = "forward" in stripped.lower()
            return idx, is_fwd
        if _ON_WROTE_LINE_RE.match(stripped):
            return idx, False
        if (
            _ON_WRAP_START_RE.match(stripped)
            and idx + 1 < total
            and _WROTE_WRAP_END_RE.match(lines[idx + 1].strip())
        ):
            return idx, False
        if _FROM_LINE_RE.match(stripped) and idx + 1 < total:
            for peek in range(idx + 1, min(idx + 4, total)):
                if _SENT_OR_DATE_LINE_RE.match(lines[peek].strip()):
                    return idx, False
    return None, False


def _partition_plain_text(raw_body: str) -> tuple[str, str, bool]:
    """Partition plain text into `(authored_candidate, trailing_quote_block, has_fwd_marker)`."""
    unescaped = html.unescape(raw_body).replace("\r\n", "\n").replace("\r", "\n")
    lines = unescaped.split("\n")

    hdr_idx, has_fwd = _find_plain_trailing_header_boundary(lines)
    if hdr_idx is not None:
        head_lines = lines[:hdr_idx]
        tail_block = "\n".join(lines[hdr_idx:]).strip()
        if _BODY_FWD_DIVIDER_RE.search(tail_block):
            has_fwd = True
    else:
        head_lines = lines
        tail_block = ""

    # Check `head_lines` for `^>+` lines:
    # - If `>= 2` contiguous `^>+` lines sit at the tail (with no authored answer lines after them),
    #   partition them into `tail_block` per `STEP_04A` § 1.1.
    # - If authored non-quote answer lines follow `^>+` lines (inline interleaved reply!),
    #   keep the authored inline answers in `authored_candidate` and route `^>+` lines to quote context.
    non_empty_indices = [i for i, ln in enumerate(head_lines) if ln.strip()]
    if non_empty_indices:
        # Check trailing contiguous quote block in `head_lines`
        tail_quote_start: int | None = None
        contiguous_q = 0
        idx_ptr = len(head_lines) - 1
        while idx_ptr >= 0:
            s_ln = head_lines[idx_ptr].strip()
            if not s_ln:
                idx_ptr -= 1
                continue
            if _QUOTE_LINE_RE.match(head_lines[idx_ptr]):
                contiguous_q += 1
                tail_quote_start = idx_ptr
                idx_ptr -= 1
            else:
                break

        if tail_quote_start is not None and contiguous_q >= 2:
            trailing_q_text = "\n".join(head_lines[tail_quote_start:]).strip()
            tail_block = (
                f"{trailing_q_text}\n\n{tail_block}".strip()
                if tail_block
                else trailing_q_text
            )
            head_lines = head_lines[:tail_quote_start]

    # Now separate any inline `^>+` prompt lines from interleaved authored answers in `head_lines`
    authored_kept: list[str] = []
    inline_quoted: list[str] = []
    for ln in head_lines:
        if _QUOTE_LINE_RE.match(ln):
            inline_quoted.append(ln)
        else:
            authored_kept.append(ln)

    if inline_quoted and not tail_block:
        tail_block = "\n".join(inline_quoted).strip()

    authored_text = "\n".join(authored_kept).strip()
    return authored_text, tail_block, has_fwd


# ============================================================================
# Signature, Disclaimer & 5-Word Shingle Boilerplate Filter (`STEP_04A` § 1.2)
# ============================================================================


def _strip_signatures_and_disclaimers(text: str) -> tuple[str, int]:
    """Strip trailing RFC `-- `, mobile signoffs, short name signoffs & legal disclaimers."""
    if not text.strip():
        return "", 0

    lines = text.split("\n")
    removed_chars = 0
    cut_idx: int | None = None

    for idx, raw_line in enumerate(lines):
        stripped = raw_line.strip()
        if _SIG_DELIMITER_RE.match(stripped) or _MOBILE_SIGN_OFF_RE.match(stripped):
            cut_idx = idx
            break

    if cut_idx is not None:
        removed_chars += sum(len(ln) for ln in lines[cut_idx:])
        lines = lines[:cut_idx]

    # Also check trailing Closing Salutation ("Thanks,\nAlice\nVP Finance") near the bottom
    if len(lines) >= 2:
        search_start = max(0, len(lines) - 6)
        for idx in range(search_start, len(lines)):
            if _CLOSING_SALUTATION_RE.match(lines[idx].strip()):
                tail_after = [ln.strip() for ln in lines[idx + 1 :] if ln.strip()]
                # Only treat as signature block if remaining lines are short name/title lines (no '?' or long sentences)
                if len(tail_after) <= 4 and all(
                    len(t.split()) <= 8 and "?" not in t for t in tail_after
                ):
                    removed_chars += sum(len(ln) for ln in lines[idx:])
                    lines = lines[:idx]
                    break

    paragraphs = re.split(r"\n\s*\n", "\n".join(lines).strip())
    kept_paragraphs: list[str] = []
    for para in paragraphs:
        p_strip = para.strip()
        if not p_strip:
            continue
        if _LEGAL_DISCLAIMER_RE.search(p_strip):
            removed_chars += len(p_strip)
            continue
        kept_paragraphs.append(p_strip)

    return "\n\n".join(kept_paragraphs).strip(), removed_chars


def compute_paragraph_shingle_hashes(paragraph: str) -> tuple[str, ...]:
    """Return deterministic SHA-256 hex digests of 5-word shingles in `paragraph`."""
    words = [w.lower() for w in _WORD_RE.findall(paragraph)]
    if not words:
        return ()
    if len(words) < 5:
        joined = " ".join(words)
        return (hashlib.sha256(joined.encode("utf-8")).hexdigest(),)
    hashes = [
        hashlib.sha256(" ".join(words[i : i + 5]).encode("utf-8")).hexdigest()
        for i in range(len(words) - 4)
    ]
    return tuple(hashes)


def compute_paragraph_primary_shingle(paragraph: str) -> str:
    """Return canonical primary shingle hash `h(P_i)` for paragraph `P_i` (`STEP_04A` § 1.2)."""
    words = [w.lower() for w in _WORD_RE.findall(paragraph)]
    if not words:
        return ""
    first_five = " ".join(words[:5])
    return hashlib.sha256(first_five.encode("utf-8")).hexdigest()


def _score_paragraph_shingle_boilerplate(
    paragraph: str,
    shingle_corpus_freq: Mapping[str, int],
    total_docs_n: int,
) -> float:
    """Compute `b_i = min(1.0, freq(h(P_i)) / max(N, 10))` (`STEP_04A` § 1.2)."""
    if not shingle_corpus_freq:
        return 0.0
    denom = float(max(total_docs_n, 10))
    words = [w.lower() for w in _WORD_RE.findall(paragraph)]
    if not words:
        return 0.0

    # Support lookup by SHA-256 of 5-word shingle, raw 5-word shingle text, or full normalized paragraph hash
    norm_para = " ".join(words)
    para_sha = hashlib.sha256(norm_para.encode("utf-8")).hexdigest()
    direct_freq = max(
        shingle_corpus_freq.get(para_sha, 0),
        shingle_corpus_freq.get(norm_para, 0),
    )

    if len(words) < 5:
        return min(1.0, direct_freq / denom)

    shingle_scores: list[float] = []
    for idx in range(len(words) - 4):
        raw_shingle = " ".join(words[idx : idx + 5])
        sha_shingle = hashlib.sha256(raw_shingle.encode("utf-8")).hexdigest()
        freq = max(
            shingle_corpus_freq.get(sha_shingle, 0),
            shingle_corpus_freq.get(raw_shingle, 0),
        )
        shingle_scores.append(min(1.0, freq / denom))

    mean_shingle_b = sum(shingle_scores) / len(shingle_scores)
    return max(min(1.0, direct_freq / denom), mean_shingle_b)


def _is_pure_forward(
    authored_body_clean: str,
    *,
    subject: str,
    has_fwd_divider: bool,
) -> bool:
    """Evaluate `STEP_04A` § 1.3 pure-forward predicate."""
    has_fwd_signal = has_fwd_divider or bool(_SUBJECT_FWD_PREFIX_RE.match(subject or ""))
    if not has_fwd_signal:
        return False
    if "?" in authored_body_clean:
        return False
    tokens = [t.lower() for t in _WORD_RE.findall(authored_body_clean)]
    if len(tokens) > 12:
        return False
    if any(tok in _DIRECTIVE_VERBS for tok in tokens):
        return False
    return True


def strip_quotes_and_boilerplate(
    raw_body: str,
    subject: str = "",
    is_first_seen_thread: bool = False,
    shingle_corpus_freq: Mapping[str, int] | None = None,
    total_docs_n: int = 0,
) -> QuoteStripResult:
    """Execute `PROC-N01`: Dual-Path Quote/Boilerplate Stripper & Quote-Chain Segmenter."""
    raw_total_chars = len((raw_body or "").strip())
    if raw_total_chars == 0:
        empty_fwd = _is_pure_forward("", subject=subject, has_fwd_divider=False)
        return QuoteStripResult(
            authored_body_clean="",
            boilerplate_weight=0.0,
            recovered_prior_segments=(),
            root_claim_hash=compute_root_claim_hash("", subject=subject),
            is_pure_forward=empty_fwd,
        )

    # Step 1: Partition HTML DOM vs plain-text quote boundaries (preserving inline replies)
    if _HTML_DETECTION_RE.search(raw_body):
        authored_stage1, quoted_tail, html_sig_chars, has_fwd_div = _partition_html_dom(raw_body)
        # Run plain-text pass over extracted authored text in case raw plain quotes remain inside HTML divs
        authored_stage1, extra_tail, plain_fwd = _partition_plain_text(authored_stage1)
        if extra_tail:
            quoted_tail = f"{extra_tail}\n\n{quoted_tail}".strip() if quoted_tail else extra_tail
        has_fwd_div = has_fwd_div or plain_fwd
    else:
        authored_stage1, quoted_tail, has_fwd_div = _partition_plain_text(raw_body)
        html_sig_chars = 0

    # Step 2 (Path A): Strip signatures/disclaimers & apply 5-word shingle frequency filter (`b_i < 0.80`)
    authored_no_sig, plain_sig_chars = _strip_signatures_and_disclaimers(authored_stage1)
    freq_map: Mapping[str, int] = shingle_corpus_freq if shingle_corpus_freq is not None else {}

    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", authored_no_sig) if p.strip()]
    retained_paragraphs: list[str] = []
    para_weights: list[tuple[int, float]] = []
    dropped_shingle_chars = 0

    for para in paragraphs:
        b_i = _score_paragraph_shingle_boilerplate(para, freq_map, total_docs_n)
        para_weights.append((len(para), b_i))
        if b_i < 0.80:
            retained_paragraphs.append(para)
        else:
            dropped_shingle_chars += len(para)

    authored_body_clean = "\n\n".join(retained_paragraphs).strip()

    # Compute overall `boilerplate_weight` in [0.0, 1.0]
    removed_total = html_sig_chars + plain_sig_chars + dropped_shingle_chars + len(quoted_tail)
    structural_ratio = min(1.0, removed_total / max(1, len(authored_body_clean) + removed_total))
    shingle_weighted = (
        sum(length * b_val for length, b_val in para_weights)
        / max(1, sum(length for length, _ in para_weights))
        if para_weights
        else 0.0
    )
    boilerplate_weight = round(min(1.0, max(structural_ratio, shingle_weighted)), 6)

    # Step 3: Pure-forward flag
    pure_forward = _is_pure_forward(
        authored_body_clean,
        subject=subject,
        has_fwd_divider=has_fwd_div,
    )

    # Step 4 (Path B — Late Loop-In Quote Recovery) & Step 5 (Root Claim Hash)
    segmented_chain: tuple[HistoricalQuoteSegment, ...] = ()
    if quoted_tail and (is_first_seen_thread or pure_forward):
        segmented_chain = segment_quote_chain(quoted_tail)

    recovered_segments: tuple[HistoricalQuoteSegment, ...] = (
        segmented_chain if is_first_seen_thread else ()
    )

    if pure_forward and segmented_chain:
        # `segmented_chain[0]` is `turn_index = 1` (the deepest chronological root turn)
        deepest_nonempty = segmented_chain[0].body_clean
        root_hash = compute_root_claim_hash(deepest_nonempty, subject=subject)
    else:
        root_hash = compute_root_claim_hash(authored_body_clean, subject=subject)

    return QuoteStripResult(
        authored_body_clean=authored_body_clean,
        boilerplate_weight=boilerplate_weight,
        recovered_prior_segments=recovered_segments,
        root_claim_hash=root_hash,
        is_pure_forward=pure_forward,
    )


proc_n01_strip_quotes = strip_quotes_and_boilerplate

__all__ = [
    "compute_paragraph_primary_shingle",
    "compute_paragraph_shingle_hashes",
    "proc_n01_strip_quotes",
    "strip_quotes_and_boilerplate",
]
