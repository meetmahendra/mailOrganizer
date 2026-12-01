# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Chat micro-turn burst bundler, topic disentangler, issue-resolution linker & staff-chase guard.

Implements `STEP_04A` § 3 (`PROC-N03`):
1. Affinity Bundling (`W(i, j) >= 0.42` with `W = 1.0` on `reply_to_msg_id` else
   `0.55 * exp(-dt / 45) + 0.45 * Jaccard(E_i, E_j)`, plus single-speaker `<= 45s` burst links
   when hard IDs do not conflict, attaching media & voice-note micro-turns).
2. Issue-Resolution Pair Linker (`t_b - t_a <= 72h`, `I_a & I_b != empty` -> `issue_resolution_pair_id`).
3. Concurrent Staff-Query Disambiguator (`>= 2` open chases with `S(c*) < 0.90` or
   `S(c*) - S(c^(2)) < 0.25` -> `StaffChaseStatus.AMBIGUOUS_DISAMBIG`, halting fact binding).

100% pure deterministic functions (zero I/O, zero SQL, zero network, zero LLM calls).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import math
import re
from typing import Final

from mail_organizer_v1.contracts import (
    AttachmentMetaDto,
    ChatBurstQuietSeconds,
    RawIngressEnvelope,
    RedactedStaffAskSpec,
    StaffChaseStatus,
)
from mail_organizer_v1.normalizers.claim_fingerprint import (
    extract_identifier_codes,
    token_jaccard_similarity,
)

AFFINITY_EDGE_THRESHOLD: Final[float] = 0.42
ISSUE_RESOLUTION_MAX_HOURS: Final[float] = 72.0
STAFF_CHASE_MIN_TOP_SCORE: Final[float] = 0.90
STAFF_CHASE_MIN_MARGIN: Final[float] = 0.25

_CHAT_STOPWORDS: Final[frozenset[str]] = frozenset(
    {
        "a",
        "about",
        "actually",
        "all",
        "also",
        "am",
        "an",
        "and",
        "any",
        "are",
        "as",
        "at",
        "be",
        "been",
        "bro",
        "but",
        "by",
        "can",
        "check",
        "could",
        "did",
        "do",
        "does",
        "for",
        "from",
        "get",
        "got",
        "had",
        "has",
        "have",
        "hello",
        "here",
        "hey",
        "hi",
        "how",
        "i",
        "if",
        "in",
        "is",
        "it",
        "its",
        "just",
        "know",
        "let",
        "me",
        "my",
        "need",
        "no",
        "now",
        "of",
        "ok",
        "okay",
        "on",
        "or",
        "our",
        "please",
        "pls",
        "plz",
        "see",
        "send",
        "sent",
        "so",
        "some",
        "sure",
        "team",
        "tell",
        "thank",
        "thanks",
        "that",
        "the",
        "their",
        "them",
        "then",
        "there",
        "these",
        "they",
        "this",
        "thx",
        "to",
        "up",
        "us",
        "very",
        "was",
        "we",
        "well",
        "what",
        "when",
        "where",
        "which",
        "who",
        "will",
        "with",
        "would",
        "ya",
        "yeah",
        "yep",
        "yes",
        "you",
        "your",
    }
)

_ISSUE_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:error|errors|broken|down|failed|failing|failure|bug|issue|problem|"
    r"blocked|stuck|missing|mismatch|outage|crash|crashed|crashing|timeout|"
    r"500|502|503|504|403|404|delayed|urgent|not\s+working|can'?t|cannot|unable)\b",
    re.IGNORECASE,
)

_RESOLUTION_CUE_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:fixed|resolved|solved|sorted|working\s+now|back\s+up|restored|"
    r"patched|deployed\s+fix|cleared|completed|closed|all\s+good\s+now|unblocked)\b",
    re.IGNORECASE,
)

_EXPLICIT_TOPIC_SWITCH_RE: Final[re.Pattern[str]] = re.compile(
    r"^\s*(?:separate\s+topic|on\s+another\s+note|unrelated(?:\s+question)?|"
    r"switching\s+gears|different\s+topic)\b",
    re.IGNORECASE,
)

_WORD_RE: Final[re.Pattern[str]] = re.compile(r"\b[a-zA-Z0-9][a-zA-Z0-9\-_/#@.]*\b")


@dataclass(frozen=True, slots=True)
class ChatTurnInput:
    """Normalized chat/WhatsApp/Slack micro-turn input for `PROC-N03`."""

    msg_id: str
    sender_handle: str
    body_text: str
    occurred_at_utc: datetime
    reply_to_msg_id: str | None = None
    attachments: tuple[AttachmentMetaDto, ...] = ()
    voice_transcript_text: str | None = None
    explicit_entities: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ChatSubthreadBundle:
    """Coherent disentangled chat subthread bundle produced by `PROC-N03`."""

    subthread_bundle_id: str
    message_ids: tuple[str, ...]
    turns: tuple[ChatTurnInput, ...]
    participant_handles: tuple[str, ...]
    combined_text: str
    attachments: tuple[AttachmentMetaDto, ...]
    topic_entities: tuple[str, ...]
    hard_identifiers: tuple[str, ...]
    started_at_utc: datetime
    ended_at_utc: datetime
    has_issue_signal: bool
    has_resolution_signal: bool
    issue_resolution_pair_id: str | None = None


@dataclass(frozen=True, slots=True)
class ChatDisentangleResult:
    """Output of `PROC-N03` bundling & issue-resolution pairing."""

    bundles: tuple[ChatSubthreadBundle, ...]
    msg_to_bundle_id: dict[str, str]
    issue_resolution_pairs: dict[str, tuple[str, str]]


@dataclass(frozen=True, slots=True)
class OpenStaffChaseCandidate:
    """Open `mo2_staff_chases` item evaluated against an inbound delegate reply."""

    chase_id: str
    delegate_contact_id: str
    question_text: str
    expected_entities: tuple[str, ...] = ()
    outbound_msg_id: str | None = None


@dataclass(frozen=True, slots=True)
class StaffChaseMatchDecision:
    """`PROC-N03` § 3.3 concurrent staff-query disambiguation result."""

    status: StaffChaseStatus | None
    matched_chase_id: str | None
    allow_fact_binding: bool
    top_score: float
    top2_margin: float
    candidate_scores: tuple[tuple[str, float], ...]


def chat_turn_from_envelope(
    env: RawIngressEnvelope,
    *,
    voice_transcript_text: str | None = None,
) -> ChatTurnInput:
    """Convert a `RawIngressEnvelope` (`SHARED_02` § 3) into `ChatTurnInput`."""
    reply_anchor = env.in_reply_to_msg_id or env.headers_map.get("context_msg_id")
    return ChatTurnInput(
        msg_id=env.external_msg_id,
        sender_handle=env.sender_handle,
        body_text=env.body_text,
        occurred_at_utc=env.occurred_at_utc,
        reply_to_msg_id=reply_anchor,
        attachments=env.attachments,
        voice_transcript_text=voice_transcript_text,
    )


def _turn_effective_text(turn: ChatTurnInput) -> str:
    parts: list[str] = []
    if turn.body_text and turn.body_text.strip():
        parts.append(turn.body_text.strip())
    if turn.voice_transcript_text and turn.voice_transcript_text.strip():
        parts.append(turn.voice_transcript_text.strip())
    for att in turn.attachments:
        if att.extracted_summary and att.extracted_summary.strip():
            parts.append(att.extracted_summary.strip())
        elif att.filename and att.filename.strip():
            parts.append(att.filename.strip())
    return "\n".join(parts)


def _extract_turn_entities_and_hard_ids(
    turn: ChatTurnInput,
) -> tuple[frozenset[str], frozenset[str]]:
    """Return `(all_topic_entities E_i, hard_alphanumeric_ids H_i)` for a chat turn."""
    eff_text = _turn_effective_text(turn)
    hard_ids = set(extract_identifier_codes(eff_text))
    entities: set[str] = { item.lower().strip() for item in turn.explicit_entities if item.strip() }
    entities.update(hard_ids)

    for raw_tok in _WORD_RE.findall(eff_text.lower()):
        tok = raw_tok.strip(".,;:!?()[]\"'")
        if not tok or tok in _CHAT_STOPWORDS:
            continue
        if len(tok) <= 2 and not any(ch.isdigit() for ch in tok):
            continue
        entities.add(tok)

    return frozenset(entities), frozenset(hard_ids)


def compute_turn_pair_affinity(
    turn_i: ChatTurnInput,
    turn_j: ChatTurnInput,
    *,
    entities_i: frozenset[str] | None = None,
    hard_ids_i: frozenset[str] | None = None,
    entities_j: frozenset[str] | None = None,
    hard_ids_j: frozenset[str] | None = None,
    known_msg_ids: frozenset[str] = frozenset(),
) -> float:
    """Compute `STEP_04A` § 3.1 pairwise affinity weight `W(i, j)` in `[0.0, 1.0]`."""
    # 1. Explicit `reply_to_msg_id` (`context_msg_id`) hard link -> W = 1.0
    if (
        turn_j.reply_to_msg_id is not None and turn_j.reply_to_msg_id == turn_i.msg_id
    ) or (
        turn_i.reply_to_msg_id is not None and turn_i.reply_to_msg_id == turn_j.msg_id
    ):
        return 1.0

    e_i, h_i = (
        (entities_i, hard_ids_i)
        if entities_i is not None and hard_ids_i is not None
        else _extract_turn_entities_and_hard_ids(turn_i)
    )
    e_j, h_j = (
        (entities_j, hard_ids_j)
        if entities_j is not None and hard_ids_j is not None
        else _extract_turn_entities_and_hard_ids(turn_j)
    )

    # 2. If `turn_j` explicitly replies to a DIFFERENT known message `m_k` and shares zero entities with `turn_i`,
    #    prevent accidental temporal bridging across interleaved subthreads.
    if (
        turn_j.reply_to_msg_id is not None
        and turn_j.reply_to_msg_id in known_msg_ids
        and turn_j.reply_to_msg_id != turn_i.msg_id
        and not (e_i & e_j)
    ):
        return 0.0

    # 3. Conflicting hard alphanumeric IDs (e.g., INV-101 vs INV-202) -> never merge temporally
    if h_i and h_j and not (h_i & h_j):
        return 0.0

    # 4. Explicit topic-switch marker on the later turn with zero entity overlap
    later_turn = turn_j if turn_j.occurred_at_utc >= turn_i.occurred_at_utc else turn_i
    if _EXPLICIT_TOPIC_SWITCH_RE.match(later_turn.body_text or "") and not (e_i & e_j):
        return 0.0

    dt_seconds = abs(
        (
            turn_j.occurred_at_utc.astimezone(timezone.utc)
            - turn_i.occurred_at_utc.astimezone(timezone.utc)
        ).total_seconds()
    )
    jaccard = token_jaccard_similarity(e_i, e_j) if (e_i or e_j) else 0.0
    same_speaker = turn_i.sender_handle.strip().lower() == turn_j.sender_handle.strip().lower()

    # Cross-speaker interleaved topic guard: if two DIFFERENT speakers both state >= 2 substantive
    # topic entities with ZERO entity overlap and neither is a media/ack micro-turn, do not bridge purely on dt < 12s.
    if not same_speaker and jaccard == 0.0 and len(e_i) >= 2 and len(e_j) >= 2:
        return 0.0

    weight = 0.55 * math.exp(-dt_seconds / float(ChatBurstQuietSeconds)) + 0.45 * jaccard

    # Single-speaker `<= 45s` (`ChatBurstQuietSeconds`) micro-turn / media / voice-note burst link
    if same_speaker and dt_seconds <= float(ChatBurstQuietSeconds):
        # Allow burst link unless both turns introduce disjoint multi-entity topics
        if jaccard > 0.0 or len(e_i) <= 1 or len(e_j) <= 1 or bool(turn_j.attachments) or bool(turn_i.attachments) or turn_j.voice_transcript_text is not None or turn_i.voice_transcript_text is not None:
            weight = max(weight, 0.55)

    return min(1.0, weight)


class _UnionFind:
    def __init__(self, n: int) -> None:
        self.parent = list(range(n))

    def find(self, x: int) -> int:
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a: int, b: int) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            if ra < rb:
                self.parent[rb] = ra
            else:
                self.parent[ra] = rb


def bundle_and_disentangle_chat(
    turns: Sequence[ChatTurnInput | RawIngressEnvelope],
) -> ChatDisentangleResult:
    """Execute `PROC-N03` §§ 3.1–3.2: Chat-Burst Disentangler & Issue-Resolution Linker."""
    if not turns:
        return ChatDisentangleResult(bundles=(), msg_to_bundle_id={}, issue_resolution_pairs={})

    norm_turns: list[ChatTurnInput] = [
        t if isinstance(t, ChatTurnInput) else chat_turn_from_envelope(t)
        for t in turns
    ]
    # Sort chronologically (preserving input index on exact timestamp ties)
    indexed = sorted(
        enumerate(norm_turns),
        key=lambda item: (item[1].occurred_at_utc.astimezone(timezone.utc), item[0]),
    )
    ordered_turns = [item[1] for item in indexed]
    n = len(ordered_turns)
    known_ids = frozenset(t.msg_id for t in ordered_turns)

    extracted = [_extract_turn_entities_and_hard_ids(t) for t in ordered_turns]
    uf = _UnionFind(n)

    for j in range(n):
        t_j = ordered_turns[j]
        e_j, h_j = extracted[j]
        # Track best consecutive single-speaker predecessor vs all prior turns
        for i in range(j - 1, -1, -1):
            t_i = ordered_turns[i]
            e_i, h_i = extracted[i]
            # Single-speaker `<= 45s` burst applies to adjacent turns of that speaker;
            # longer-range links rely on `W(i, j)` (`reply_to` or `0.55*exp(-dt/45) + 0.45*Jaccard`).
            is_prev_for_speaker = all(
                ordered_turns[k].sender_handle.strip().lower() != t_j.sender_handle.strip().lower()
                for k in range(i + 1, j)
            )
            w = compute_turn_pair_affinity(
                t_i,
                t_j,
                entities_i=e_i,
                hard_ids_i=h_i,
                entities_j=e_j,
                hard_ids_j=h_j,
                known_msg_ids=known_ids,
            )
            if not is_prev_for_speaker and t_j.reply_to_msg_id != t_i.msg_id:
                # Recompute pure `0.55*exp + 0.45*Jaccard` without non-adjacent burst boost
                dt_s = abs(
                    (
                        t_j.occurred_at_utc.astimezone(timezone.utc)
                        - t_i.occurred_at_utc.astimezone(timezone.utc)
                    ).total_seconds()
                )
                jac = token_jaccard_similarity(e_i, e_j) if (e_i or e_j) else 0.0
                if h_i and h_j and not (h_i & h_j):
                    w = 0.0
                else:
                    w = 0.55 * math.exp(-dt_s / float(ChatBurstQuietSeconds)) + 0.45 * jac

            if w >= AFFINITY_EDGE_THRESHOLD:
                uf.union(i, j)

    # Group connected components in chronological order of their first message
    comp_map: dict[int, list[int]] = {}
    for idx in range(n):
        root = uf.find(idx)
        comp_map.setdefault(root, []).append(idx)

    draft_bundles: list[ChatSubthreadBundle] = []
    for root_idx in sorted(comp_map.keys()):
        member_indices = comp_map[root_idx]
        member_turns = tuple(ordered_turns[i] for i in member_indices)
        msg_ids = tuple(t.msg_id for t in member_turns)
        bundle_seed = "|".join(msg_ids)
        bundle_id = f"stb_{hashlib.sha256(bundle_seed.encode('utf-8')).hexdigest()[:16]}"

        participants = tuple(
            dict.fromkeys(t.sender_handle.strip().lower() for t in member_turns if t.sender_handle.strip())
        )
        combined_lines = [
            eff for t in member_turns if (eff := _turn_effective_text(t))
        ]
        combined_text = "\n".join(combined_lines)
        all_attachments = tuple(att for t in member_turns for att in t.attachments)

        union_entities: set[str] = set()
        union_hard_ids: set[str] = set()
        for i in member_indices:
            union_entities.update(extracted[i][0])
            union_hard_ids.update(extracted[i][1])

        has_issue = bool(_ISSUE_CUE_RE.search(combined_text))
        has_resolution = bool(_RESOLUTION_CUE_RE.search(combined_text))

        draft_bundles.append(
            ChatSubthreadBundle(
                subthread_bundle_id=bundle_id,
                message_ids=msg_ids,
                turns=member_turns,
                participant_handles=participants,
                combined_text=combined_text,
                attachments=all_attachments,
                topic_entities=tuple(sorted(union_entities)),
                hard_identifiers=tuple(sorted(union_hard_ids)),
                started_at_utc=member_turns[0].occurred_at_utc.astimezone(timezone.utc),
                ended_at_utc=member_turns[-1].occurred_at_utc.astimezone(timezone.utc),
                has_issue_signal=has_issue,
                has_resolution_signal=has_resolution,
                issue_resolution_pair_id=None,
            )
        )

    # Step 2 (`STEP_04A` § 3.2): Issue-Resolution Pair Linker (`t_b - t_a <= 72h`, `I_a & I_b != empty`)
    pair_ids_by_bundle_idx: dict[int, str] = {}
    pairs_out: dict[str, tuple[str, str]] = {}
    max_delta = timedelta(hours=ISSUE_RESOLUTION_MAX_HOURS)

    for a_idx, b_a in enumerate(draft_bundles):
        if not b_a.has_issue_signal or a_idx in pair_ids_by_bundle_idx:
            continue
        anchors_a = set(b_a.hard_identifiers) if b_a.hard_identifiers else (
            set(b_a.topic_entities) - {"error", "errors", "broken", "down", "failed", "bug", "issue", "problem", "outage"}
        )
        if not anchors_a:
            continue

        for b_idx in range(a_idx + 1, len(draft_bundles)):
            if b_idx in pair_ids_by_bundle_idx:
                continue
            b_b = draft_bundles[b_idx]
            if not b_b.has_resolution_signal:
                continue
            time_gap = b_b.started_at_utc - b_a.ended_at_utc
            if time_gap < timedelta(0) or time_gap > max_delta:
                continue
            anchors_b = set(b_b.hard_identifiers) if (b_a.hard_identifiers and b_b.hard_identifiers) else set(b_b.topic_entities)
            if anchors_a & anchors_b:
                pair_seed = f"{b_a.subthread_bundle_id}:{b_b.subthread_bundle_id}"
                pair_id = f"irp_{hashlib.sha256(pair_seed.encode('utf-8')).hexdigest()[:16]}"
                pair_ids_by_bundle_idx[a_idx] = pair_id
                pair_ids_by_bundle_idx[b_idx] = pair_id
                pairs_out[pair_id] = (b_a.subthread_bundle_id, b_b.subthread_bundle_id)
                break

    final_bundles: list[ChatSubthreadBundle] = []
    msg_to_bundle: dict[str, str] = {}
    for idx, b in enumerate(draft_bundles):
        p_id = pair_ids_by_bundle_idx.get(idx)
        resolved_b = (
            ChatSubthreadBundle(
                subthread_bundle_id=b.subthread_bundle_id,
                message_ids=b.message_ids,
                turns=b.turns,
                participant_handles=b.participant_handles,
                combined_text=b.combined_text,
                attachments=b.attachments,
                topic_entities=b.topic_entities,
                hard_identifiers=b.hard_identifiers,
                started_at_utc=b.started_at_utc,
                ended_at_utc=b.ended_at_utc,
                has_issue_signal=b.has_issue_signal,
                has_resolution_signal=b.has_resolution_signal,
                issue_resolution_pair_id=p_id,
            )
            if p_id is not None
            else b
        )
        final_bundles.append(resolved_b)
        for mid in resolved_b.message_ids:
            msg_to_bundle[mid] = resolved_b.subthread_bundle_id

    return ChatDisentangleResult(
        bundles=tuple(final_bundles),
        msg_to_bundle_id=msg_to_bundle,
        issue_resolution_pairs=pairs_out,
    )


# ============================================================================
# Step 3 (`STEP_04A` § 3.3): Concurrent Staff-Query Disambiguator
# ============================================================================


def _coerce_chase_candidate(item: OpenStaffChaseCandidate | RedactedStaffAskSpec) -> OpenStaffChaseCandidate:
    if isinstance(item, OpenStaffChaseCandidate):
        return item
    return OpenStaffChaseCandidate(
        chase_id=item.chase_id,
        delegate_contact_id=item.delegate_contact_id,
        question_text=item.redacted_question_1line,
    )


def _score_reply_against_chase(
    reply_text: str,
    reply_entities: frozenset[str],
    reply_hard_ids: frozenset[str],
    chase: OpenStaffChaseCandidate,
    *,
    reply_to_msg_id: str | None = None,
    selected_button_chase_id: str | None = None,
) -> float:
    """Compute deterministic match score `S(c)` in `[0.0, 1.0]` for an open staff chase."""
    if selected_button_chase_id is not None:
        return 1.0 if selected_button_chase_id == chase.chase_id else 0.0
    if (
        reply_to_msg_id is not None
        and chase.outbound_msg_id is not None
        and reply_to_msg_id == chase.outbound_msg_id
    ):
        return 1.0

    q_turn = ChatTurnInput(
        msg_id=chase.chase_id,
        sender_handle=chase.delegate_contact_id,
        body_text=chase.question_text,
        occurred_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
        explicit_entities=chase.expected_entities,
    )
    q_entities, q_hard_ids = _extract_turn_entities_and_hard_ids(q_turn)
    expected_lower = {e.lower().strip() for e in chase.expected_entities if e.strip()}
    q_anchors = q_hard_ids | expected_lower

    # Exact hard ID or expected entity match in reply
    if q_anchors and (q_anchors & (reply_hard_ids | reply_entities)):
        overlap_ratio = len(q_anchors & (reply_hard_ids | reply_entities)) / len(q_anchors)
        jac = token_jaccard_similarity(q_entities, reply_entities)
        return min(1.0, 0.88 + 0.12 * max(overlap_ratio, jac))

    if q_hard_ids and reply_hard_ids and not (q_hard_ids & reply_hard_ids):
        return 0.05

    if not q_entities or not reply_entities:
        return 0.20 if reply_text.strip() else 0.0

    jac = token_jaccard_similarity(q_entities, reply_entities)
    overlap_q = len(q_entities & reply_entities) / max(1, len(q_entities))
    return min(0.95, 0.55 * overlap_q + 0.45 * jac)


def disambiguate_concurrent_staff_chases(
    reply_text: str,
    open_chases: Sequence[OpenStaffChaseCandidate | RedactedStaffAskSpec],
    *,
    reply_to_msg_id: str | None = None,
    selected_button_chase_id: str | None = None,
) -> StaffChaseMatchDecision:
    """`PROC-N03` § 3.3: Guard concurrent open `mo2_staff_chases` from ambiguous replies.

    When `>= 2` open chases exist for the sender and `S(c*) < 0.90` or `S(c*) - S(c^(2)) < 0.25`,
    returns `StaffChaseStatus.AMBIGUOUS_DISAMBIG` with `allow_fact_binding = False`.
    """
    candidates = [_coerce_chase_candidate(c) for c in open_chases]
    if not candidates:
        return StaffChaseMatchDecision(
            status=None,
            matched_chase_id=None,
            allow_fact_binding=False,
            top_score=0.0,
            top2_margin=0.0,
            candidate_scores=(),
        )

    if len(candidates) == 1:
        only = candidates[0]
        return StaffChaseMatchDecision(
            status=StaffChaseStatus.ANSWERED,
            matched_chase_id=only.chase_id,
            allow_fact_binding=True,
            top_score=1.0,
            top2_margin=1.0,
            candidate_scores=((only.chase_id, 1.0),),
        )

    dummy_reply_turn = ChatTurnInput(
        msg_id="reply",
        sender_handle="delegate",
        body_text=reply_text,
        occurred_at_utc=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    r_entities, r_hard_ids = _extract_turn_entities_and_hard_ids(dummy_reply_turn)

    scored: list[tuple[str, float]] = [
        (
            c.chase_id,
            round(
                _score_reply_against_chase(
                    reply_text,
                    r_entities,
                    r_hard_ids,
                    c,
                    reply_to_msg_id=reply_to_msg_id,
                    selected_button_chase_id=selected_button_chase_id,
                ),
                6,
            ),
        )
        for c in candidates
    ]
    scored.sort(key=lambda item: (-item[1], item[0]))

    top_id, top_score = scored[0]
    second_score = scored[1][1]
    margin = round(top_score - second_score, 6)

    if top_score < STAFF_CHASE_MIN_TOP_SCORE or margin < STAFF_CHASE_MIN_MARGIN:
        return StaffChaseMatchDecision(
            status=StaffChaseStatus.AMBIGUOUS_DISAMBIG,
            matched_chase_id=None,
            allow_fact_binding=False,
            top_score=top_score,
            top2_margin=margin,
            candidate_scores=tuple(scored),
        )

    return StaffChaseMatchDecision(
        status=StaffChaseStatus.ANSWERED,
        matched_chase_id=top_id,
        allow_fact_binding=True,
        top_score=top_score,
        top2_margin=margin,
        candidate_scores=tuple(scored),
    )


proc_n03_disentangle_chat = bundle_and_disentangle_chat

__all__ = [
    "AFFINITY_EDGE_THRESHOLD",
    "ISSUE_RESOLUTION_MAX_HOURS",
    "STAFF_CHASE_MIN_MARGIN",
    "STAFF_CHASE_MIN_TOP_SCORE",
    "ChatDisentangleResult",
    "ChatSubthreadBundle",
    "ChatTurnInput",
    "OpenStaffChaseCandidate",
    "StaffChaseMatchDecision",
    "bundle_and_disentangle_chat",
    "chat_turn_from_envelope",
    "compute_turn_pair_affinity",
    "disambiguate_concurrent_staff_chases",
    "proc_n03_disentangle_chat",
]
