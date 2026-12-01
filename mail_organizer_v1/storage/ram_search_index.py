# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Volatile `:memory:` 4-Way Hybrid Reciprocal Rank Fusion (`RRF`) Search Index (`STEP_02` § 4).

Fuses 4 orthogonal retrieval modalities strictly in RAM (`<= 64 MB`, `<= 15,000` chunks, `< 5ms`):
1. `:memory:` SQLite `FTS5` `BM25` lexical ranking (`ram_fts_index`)
2. Sparse token / handle / entity / ID inverted-index matching
3. Contiguous `NumPy` `float32` L2-normalized cosine similarity
4. 1-hop situation / project / contact graph neighborhood + temporal recency decay

Formula: `RRF(d) = sum_m 1 / (60 + rank_m(d))` (`RrfConstantK = 60`).
Enforces strict `DekScope.PERSONAL` exclusion during Mode B continuity handover or `WORK`-only queries,
and zeroes all `NumPy` buffers + drops `:memory:` SQLite on lock/eviction/shutdown.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
import json
import math
import re
import sqlite3
from typing import Any, Final

import numpy as np
from sqlalchemy import select

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    DecayLambdaPerDay,
    DefaultVolatileTtlHours,
    DekScope,
    EvidenceTier,
    FactVolatility,
    MaxRamFtsChunks,
    MaxRamIndexBytes,
    MemoryTier,
    RrfConstantK,
    WikiStaleDays,
)
from mail_organizer_v1.contracts.envelopes import HybridSearchHit
from mail_organizer_v1.contracts.errors import PrivacyScopeSealedError
from mail_organizer_v1.contracts.ports import VaultCipherPort
from mail_organizer_v1.contracts.privacy import AadCoordinates, UnlockedVaultKeys
from mail_organizer_v1.platform_ext.vault_pool import parse_utc_iso
from mail_organizer_v1.storage.migrations import (
    bootstrap_ram_fts_index,
    close_and_wipe_ram_fts,
    create_ram_fts_connection,
)
from mail_organizer_v1.storage.vault_models import (
    InteractionEventModel,
    PersonalKnowledgeChunkModel,
    ProjectModel,
    RAM_FTS5_TABLE_NAME,
    SemanticAtomModel,
)

_WORD_OR_HANDLE_RE: Final[re.Pattern[str]] = re.compile(
    r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}"
    r"|\+\d{7,15}"
    r"|[a-zA-Z0-9]+(?:[-_/][a-zA-Z0-9]+)+"
    r"|[a-zA-Z0-9]{2,}"
)
_FTS_TOKEN_RE: Final[re.Pattern[str]] = re.compile(r"[\w]+", re.UNICODE)


def extract_sparse_tokens(text_value: str) -> tuple[str, ...]:
    """Extract normalized lowercase sparse tokens, handles, E.164 phones, and compound IDs."""
    if not text_value:
        return ()
    seen: dict[str, None] = {}
    for match in _WORD_OR_HANDLE_RE.finditer(text_value.lower()):
        tok = match.group(0).strip("._-")
        if len(tok) >= 2:
            seen[tok] = None
    return tuple(seen.keys())


def build_safe_fts5_match_expr(raw_query: str, max_terms: int = 24) -> str:
    """Build an injection/syntax-error-proof FTS5 `MATCH` expression from arbitrary user text."""
    tokens: list[str] = []
    seen: set[str] = set()
    for match in _FTS_TOKEN_RE.finditer(raw_query.lower()):
        tok = match.group(0).strip("_")
        if len(tok) >= 2 and tok not in seen:
            seen.add(tok)
            escaped = tok.replace('"', '""')
            tokens.append(f'"{escaped}"')
            if len(tokens) >= max_terms:
                break
    return " OR ".join(tokens)


def _coerce_unit_float32(
    raw_embedding: Sequence[float] | np.ndarray[Any, Any] | bytes | None,
) -> np.ndarray[Any, np.dtype[np.float32]] | None:
    if raw_embedding is None:
        return None
    if isinstance(raw_embedding, bytes):
        if len(raw_embedding) < 4 or len(raw_embedding) % 4 != 0:
            return None
        arr = np.frombuffer(raw_embedding, dtype=np.float32).copy()
    elif isinstance(raw_embedding, np.ndarray):
        if raw_embedding.size == 0:
            return None
        arr = raw_embedding.astype(np.float32, copy=True).ravel()
    else:
        if len(raw_embedding) == 0:
            return None
        arr = np.asarray(raw_embedding, dtype=np.float32).ravel()

    norm = float(np.linalg.norm(arr))
    if norm <= 1e-12 or not math.isfinite(norm):
        return None
    arr /= norm
    return arr


@dataclass
class RamIndexDocument:
    """In-RAM indexed item metadata (never persisted to disk)."""

    item_id: str
    item_kind: str
    dek_scope: DekScope
    evidence_tier: EvidenceTier
    title_text: str
    body_text: str
    valid_from_utc: datetime
    situation_id: str | None = None
    project_id: str | None = None
    contact_ids: tuple[str, ...] = ()
    sparse_terms: tuple[str, ...] = ()
    embedding: Sequence[float] | np.ndarray[Any, Any] | bytes | None = None
    volatility_class: FactVolatility = FactVolatility.DURABLE_CONTRACT
    freshness_ttl_hours: int | None = None
    is_archived_or_draft: bool = False
    memory_tier: MemoryTier = MemoryTier.HOT_ACTIVE
    activation_score: float = 1.0


@dataclass
class _StoredRamDoc:
    item_id: str
    item_kind: str
    dek_scope: DekScope
    evidence_tier: EvidenceTier
    situation_id: str | None
    project_id: str | None
    contact_ids: tuple[str, ...]
    title_text: str
    snippet_text: str
    explicit_sparse_set: frozenset[str]
    all_sparse_tokens: tuple[str, ...]
    valid_from_utc: datetime
    valid_from_epoch: float
    volatility_class: FactVolatility
    freshness_ttl_hours: int | None
    is_archived_or_draft: bool
    activation_score: float
    estimated_bytes: int
    vec_row_index: int | None = None


class RamHybridSearchIndex:
    """Volatile `:memory:` 4-way RRF search engine (`FTS5` + sparse + `NumPy` cosine + 1-hop graph)."""

    def __init__(
        self,
        ram_conn: sqlite3.Connection | None = None,
        *,
        clock: ClockPort | None = None,
        max_chunks: int = MaxRamFtsChunks,
        max_index_bytes: int = MaxRamIndexBytes,
        rrf_k: int = RrfConstantK,
        owns_connection: bool | None = None,
    ) -> None:
        if ram_conn is None:
            self._ram_conn: sqlite3.Connection = create_ram_fts_connection()
            self._owns_conn: bool = True if owns_connection is None else owns_connection
        else:
            bootstrap_ram_fts_index(ram_conn)
            self._ram_conn = ram_conn
            self._owns_conn = False if owns_connection is None else owns_connection

        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._max_chunks: int = max_chunks
        self._max_bytes: int = max_index_bytes
        self._rrf_k: int = rrf_k

        self._docs: dict[str, _StoredRamDoc] = {}
        self._sparse_inverted: dict[str, set[str]] = {}
        self._by_situation: dict[str, set[str]] = {}
        self._by_project: dict[str, set[str]] = {}
        self._by_contact: dict[str, set[str]] = {}

        # Contiguous float32 unit-norm matrix for <1ms BLAS cosine similarity
        self._vec_dim: int | None = None
        self._unit_matrix: np.ndarray[Any, np.dtype[np.float32]] = np.zeros(
            (0, 0), dtype=np.float32
        )
        self._vec_count: int = 0
        self._vec_item_ids: list[str] = []
        self._used_bytes: int = 0
        self._closed: bool = False

    @property
    def document_count(self) -> int:
        return len(self._docs)

    @property
    def used_bytes(self) -> int:
        return self._used_bytes

    @property
    def embedding_matrix(self) -> np.ndarray[Any, np.dtype[np.float32]]:
        return self._unit_matrix[: self._vec_count]

    @property
    def ram_fts_conn(self) -> sqlite3.Connection:
        return self._ram_conn

    @property
    def is_closed(self) -> bool:
        return self._closed

    # ========================================================================
    # Document Mutation, Eviction & Vault Hydration
    # ========================================================================

    def upsert_document(self, doc: RamIndexDocument) -> bool:
        """Insert or update a single document in `:memory:` FTS5, sparse, graph & vector stores."""
        if self._closed:
            raise RuntimeError("RamHybridSearchIndex has been closed and zeroed.")
        if doc.memory_tier == MemoryTier.CONDENSED_ARCHIVE:
            self.remove_document(doc.item_id)
            return False

        if doc.item_id in self._docs:
            self.remove_document(doc.item_id)

        unit_vec = _coerce_unit_float32(doc.embedding)
        if unit_vec is not None and self._vec_dim is not None and unit_vec.shape[0] != self._vec_dim:
            unit_vec = None

        explicit_sparse = tuple(t.strip().lower() for t in doc.sparse_terms if t.strip())
        extracted_tokens = extract_sparse_tokens(
            f"{doc.title_text} {doc.body_text} {' '.join(explicit_sparse)}"
        )
        merged_sparse: dict[str, None] = {t: None for t in explicit_sparse}
        for tok in extracted_tokens:
            merged_sparse[tok] = None
        all_sparse = tuple(merged_sparse.keys())
        sparse_joined = " ".join(all_sparse)

        vec_bytes = int(unit_vec.nbytes) if unit_vec is not None else 0
        est_bytes = (
            len(doc.title_text.encode("utf-8"))
            + len(doc.body_text.encode("utf-8"))
            + len(sparse_joined.encode("utf-8"))
            + vec_bytes
            + 128
        )
        if est_bytes > self._max_bytes:
            return False

        self._evict_until_fits(est_bytes)

        snippet = doc.body_text.strip()
        if len(snippet) > 280:
            snippet = snippet[:277] + "..."

        vec_idx: int | None = None
        if unit_vec is not None:
            vec_idx = self._append_unit_vector(doc.item_id, unit_vec)

        stored = _StoredRamDoc(
            item_id=doc.item_id,
            item_kind=doc.item_kind,
            dek_scope=doc.dek_scope,
            evidence_tier=doc.evidence_tier,
            situation_id=doc.situation_id,
            project_id=doc.project_id,
            contact_ids=tuple(c for c in doc.contact_ids if c),
            title_text=doc.title_text,
            snippet_text=snippet,
            explicit_sparse_set=frozenset(explicit_sparse),
            all_sparse_tokens=all_sparse,
            valid_from_utc=doc.valid_from_utc,
            valid_from_epoch=doc.valid_from_utc.timestamp(),
            volatility_class=doc.volatility_class,
            freshness_ttl_hours=doc.freshness_ttl_hours,
            is_archived_or_draft=doc.is_archived_or_draft,
            activation_score=doc.activation_score,
            estimated_bytes=est_bytes,
            vec_row_index=vec_idx,
        )
        self._docs[doc.item_id] = stored
        self._used_bytes += est_bytes

        for tok in all_sparse:
            self._sparse_inverted.setdefault(tok, set()).add(doc.item_id)
        if doc.situation_id:
            self._by_situation.setdefault(doc.situation_id, set()).add(doc.item_id)
        if doc.project_id:
            self._by_project.setdefault(doc.project_id, set()).add(doc.item_id)
        for cid in stored.contact_ids:
            self._by_contact.setdefault(cid, set()).add(doc.item_id)

        self._ram_conn.execute(
            f"INSERT INTO {RAM_FTS5_TABLE_NAME} "
            "(item_id, item_kind, evidence_tier, situation_id, project_id, title_text, body_text, sparse_terms) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                doc.item_id,
                doc.item_kind,
                doc.evidence_tier.value,
                doc.situation_id or "",
                doc.project_id or "",
                doc.title_text,
                doc.body_text,
                sparse_joined,
            ),
        )
        self._ram_conn.commit()
        return True

    def upsert_batch(self, docs: Sequence[RamIndexDocument]) -> int:
        """Bulk insert/update documents in a single `:memory:` SQLite transaction."""
        if self._closed:
            raise RuntimeError("RamHybridSearchIndex has been closed and zeroed.")
        inserted = 0
        fts_rows: list[tuple[str, str, str, str, str, str, str, str]] = []

        for doc in docs:
            if doc.memory_tier == MemoryTier.CONDENSED_ARCHIVE:
                self.remove_document(doc.item_id)
                continue
            if doc.item_id in self._docs:
                self.remove_document(doc.item_id)

            unit_vec = _coerce_unit_float32(doc.embedding)
            if (
                unit_vec is not None
                and self._vec_dim is not None
                and unit_vec.shape[0] != self._vec_dim
            ):
                unit_vec = None

            explicit_sparse = tuple(t.strip().lower() for t in doc.sparse_terms if t.strip())
            extracted_tokens = extract_sparse_tokens(
                f"{doc.title_text} {doc.body_text} {' '.join(explicit_sparse)}"
            )
            merged_sparse: dict[str, None] = {t: None for t in explicit_sparse}
            for tok in extracted_tokens:
                merged_sparse[tok] = None
            all_sparse = tuple(merged_sparse.keys())
            sparse_joined = " ".join(all_sparse)

            vec_bytes = int(unit_vec.nbytes) if unit_vec is not None else 0
            est_bytes = (
                len(doc.title_text.encode("utf-8"))
                + len(doc.body_text.encode("utf-8"))
                + len(sparse_joined.encode("utf-8"))
                + vec_bytes
                + 128
            )
            if est_bytes > self._max_bytes:
                continue
            self._evict_until_fits(est_bytes)

            snippet = doc.body_text.strip()
            if len(snippet) > 280:
                snippet = snippet[:277] + "..."

            vec_idx = (
                self._append_unit_vector(doc.item_id, unit_vec)
                if unit_vec is not None
                else None
            )
            stored = _StoredRamDoc(
                item_id=doc.item_id,
                item_kind=doc.item_kind,
                dek_scope=doc.dek_scope,
                evidence_tier=doc.evidence_tier,
                situation_id=doc.situation_id,
                project_id=doc.project_id,
                contact_ids=tuple(c for c in doc.contact_ids if c),
                title_text=doc.title_text,
                snippet_text=snippet,
                explicit_sparse_set=frozenset(explicit_sparse),
                all_sparse_tokens=all_sparse,
                valid_from_utc=doc.valid_from_utc,
                valid_from_epoch=doc.valid_from_utc.timestamp(),
                volatility_class=doc.volatility_class,
                freshness_ttl_hours=doc.freshness_ttl_hours,
                is_archived_or_draft=doc.is_archived_or_draft,
                activation_score=doc.activation_score,
                estimated_bytes=est_bytes,
                vec_row_index=vec_idx,
            )
            self._docs[doc.item_id] = stored
            self._used_bytes += est_bytes
            for tok in all_sparse:
                self._sparse_inverted.setdefault(tok, set()).add(doc.item_id)
            if doc.situation_id:
                self._by_situation.setdefault(doc.situation_id, set()).add(doc.item_id)
            if doc.project_id:
                self._by_project.setdefault(doc.project_id, set()).add(doc.item_id)
            for cid in stored.contact_ids:
                self._by_contact.setdefault(cid, set()).add(doc.item_id)

            fts_rows.append(
                (
                    doc.item_id,
                    doc.item_kind,
                    doc.evidence_tier.value,
                    doc.situation_id or "",
                    doc.project_id or "",
                    doc.title_text,
                    doc.body_text,
                    sparse_joined,
                )
            )
            inserted += 1

        if fts_rows:
            self._ram_conn.executemany(
                f"INSERT INTO {RAM_FTS5_TABLE_NAME} "
                "(item_id, item_kind, evidence_tier, situation_id, project_id, title_text, body_text, sparse_terms) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                fts_rows,
            )
            self._ram_conn.commit()
        return inserted

    def remove_document(self, item_id: str) -> bool:
        """Remove `item_id` from `:memory:` FTS5, sparse, graph, and dense vector structures."""
        stored = self._docs.pop(item_id, None)
        if stored is None:
            return False

        self._used_bytes = max(0, self._used_bytes - stored.estimated_bytes)
        for tok in stored.all_sparse_tokens:
            bucket = self._sparse_inverted.get(tok)
            if bucket is not None:
                bucket.discard(item_id)
                if not bucket:
                    self._sparse_inverted.pop(tok, None)

        if stored.situation_id and stored.situation_id in self._by_situation:
            self._by_situation[stored.situation_id].discard(item_id)
        if stored.project_id and stored.project_id in self._by_project:
            self._by_project[stored.project_id].discard(item_id)
        for cid in stored.contact_ids:
            if cid in self._by_contact:
                self._by_contact[cid].discard(item_id)

        if stored.vec_row_index is not None:
            self._swap_remove_vector_row(stored.vec_row_index)

        self._ram_conn.execute(
            f"DELETE FROM {RAM_FTS5_TABLE_NAME} WHERE item_id = ?",
            (item_id,),
        )
        self._ram_conn.commit()
        return True

    def rebuild_from_vault(
        self,
        session: Any,
        cipher: VaultCipherPort,
        keys: UnlockedVaultKeys,
        *,
        now_utc: datetime | None = None,
    ) -> int:
        """Hydrate `:memory:` index from unlocked `vault.db` rows (`memory_tier != CONDENSED_ARCHIVE`).

        Strictly excludes `DekScope.PERSONAL` rows when `keys.is_break_glass_handover` is True
        or `keys.dek_personal` is `None`.
        """
        self.clear_and_zero_ram()
        allow_personal = keys.dek_personal is not None and not keys.is_break_glass_handover
        docs_batch: list[RamIndexDocument] = []

        # 1. Active semantic atoms (`memory_tier != CONDENSED_ARCHIVE`)
        atom_stmt = select(SemanticAtomModel).where(
            SemanticAtomModel.memory_tier != MemoryTier.CONDENSED_ARCHIVE.value
        )
        if not allow_personal:
            atom_stmt = atom_stmt.where(SemanticAtomModel.dek_scope == DekScope.WORK.value)
        atom_stmt = atom_stmt.order_by(
            SemanticAtomModel.activation_score.desc(),
            SemanticAtomModel.valid_from_utc.desc(),
        ).limit(self._max_chunks)

        for atom in session.scalars(atom_stmt).all():
            scope = DekScope(atom.dek_scope)
            title_pt = cipher.decrypt_text(
                atom.citation_prose_atom_enc,
                AadCoordinates(
                    tenant_id=keys.tenant_id,
                    user_id=keys.user_id,
                    table_name="mo2_semantic_atoms",
                    row_pk=atom.atom_id,
                    column_name="citation_prose_atom_enc",
                    dek_scope=scope,
                ),
                keys,
            )
            quote_pt = cipher.decrypt_text(
                atom.evidence_quote_span_enc,
                AadCoordinates(
                    tenant_id=keys.tenant_id,
                    user_id=keys.user_id,
                    table_name="mo2_semantic_atoms",
                    row_pk=atom.atom_id,
                    column_name="evidence_quote_span_enc",
                    dek_scope=scope,
                ),
                keys,
            )
            rev_pt = cipher.decrypt_text(
                atom.rev_current_value_enc,
                AadCoordinates(
                    tenant_id=keys.tenant_id,
                    user_id=keys.user_id,
                    table_name="mo2_semantic_atoms",
                    row_pk=atom.atom_id,
                    column_name="rev_current_value_enc",
                    dek_scope=scope,
                ),
                keys,
            )
            contacts_list: list[str] = []
            if atom.speaker_contact_id:
                contacts_list.append(atom.speaker_contact_id)
            slot_sparse: list[str] = []
            if atom.believed_by_enc:
                believed_raw = cipher.decrypt_text(
                    atom.believed_by_enc,
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_semantic_atoms",
                        row_pk=atom.atom_id,
                        column_name="believed_by_enc",
                        dek_scope=scope,
                    ),
                    keys,
                )
                try:
                    parsed_bel = json.loads(believed_raw)
                    if isinstance(parsed_bel, dict):
                        for c_id in parsed_bel.get("contact_ids", []):
                            contacts_list.append(str(c_id))
                        slot_key = parsed_bel.get("entity_slot_key")
                        if slot_key:
                            slot_sparse.append(str(slot_key))
                    elif isinstance(parsed_bel, list):
                        contacts_list.extend(str(x) for x in parsed_bel)
                except json.JSONDecodeError:
                    pass

            docs_batch.append(
                RamIndexDocument(
                    item_id=atom.atom_id,
                    item_kind="ATOM",
                    dek_scope=scope,
                    evidence_tier=EvidenceTier.G1_WRITTEN_THREAD,
                    title_text=title_pt,
                    body_text=f"{quote_pt} {rev_pt}".strip(),
                    valid_from_utc=parse_utc_iso(atom.valid_from_utc),
                    situation_id=atom.situation_id,
                    project_id=atom.project_id,
                    contact_ids=tuple(dict.fromkeys(contacts_list)),
                    sparse_terms=tuple(slot_sparse),
                    volatility_class=FactVolatility(atom.volatility_class),
                    freshness_ttl_hours=atom.freshness_ttl_hours,
                    memory_tier=MemoryTier(atom.memory_tier),
                    activation_score=float(atom.activation_score),
                )
            )

        # 2. Interaction events from non-archived projects
        archived_proj_ids = set(
            session.scalars(
                select(ProjectModel.project_id).where(
                    ProjectModel.memory_tier == MemoryTier.CONDENSED_ARCHIVE.value
                )
            ).all()
        )
        evt_stmt = select(InteractionEventModel)
        if not allow_personal:
            evt_stmt = evt_stmt.where(InteractionEventModel.dek_scope == DekScope.WORK.value)
        evt_stmt = evt_stmt.order_by(InteractionEventModel.occurred_at_utc.desc()).limit(
            self._max_chunks
        )

        for evt in session.scalars(evt_stmt).all():
            if evt.project_id is not None and evt.project_id in archived_proj_ids:
                continue
            scope = DekScope(evt.dek_scope)
            norm_pt = cipher.decrypt_text(
                evt.normalized_text_enc,
                AadCoordinates(
                    tenant_id=keys.tenant_id,
                    user_id=keys.user_id,
                    table_name="mo2_interaction_events",
                    row_pk=evt.event_id,
                    column_name="normalized_text_enc",
                    dek_scope=scope,
                ),
                keys,
            )
            sparse_raw = cipher.decrypt_text(
                evt.sparse_terms_enc,
                AadCoordinates(
                    tenant_id=keys.tenant_id,
                    user_id=keys.user_id,
                    table_name="mo2_interaction_events",
                    row_pk=evt.event_id,
                    column_name="sparse_terms_enc",
                    dek_scope=scope,
                ),
                keys,
            )
            try:
                parsed_terms = json.loads(sparse_raw)
                sparse_tuple = (
                    tuple(str(x) for x in parsed_terms)
                    if isinstance(parsed_terms, list)
                    else extract_sparse_tokens(sparse_raw)
                )
            except json.JSONDecodeError:
                sparse_tuple = extract_sparse_tokens(sparse_raw)

            emb_bytes: bytes | None = None
            if evt.dense_embedding_enc is not None:
                emb_bytes = cipher.decrypt_blob(
                    evt.dense_embedding_enc,
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_interaction_events",
                        row_pk=evt.event_id,
                        column_name="dense_embedding_enc",
                        dek_scope=scope,
                    ),
                    keys,
                )

            ev_tier = (
                EvidenceTier.G2_CALL_OR_MEETING
                if evt.channel in {"VOICE_CALL", "MEETING_AUDIO"}
                else EvidenceTier.G3_WHATSAPP_OR_ZIP
                if evt.channel in {"WHATSAPP", "WHATSAPP_ZIP"}
                else EvidenceTier.G1_WRITTEN_THREAD
            )
            docs_batch.append(
                RamIndexDocument(
                    item_id=evt.event_id,
                    item_kind="EVENT",
                    dek_scope=scope,
                    evidence_tier=ev_tier,
                    title_text=norm_pt[:100],
                    body_text=norm_pt,
                    valid_from_utc=parse_utc_iso(evt.occurred_at_utc),
                    situation_id=evt.situation_id,
                    project_id=evt.project_id,
                    contact_ids=(evt.sender_contact_id,) if evt.sender_contact_id else (),
                    sparse_terms=sparse_tuple,
                    embedding=emb_bytes,
                )
            )

        # 3. Personal K1 knowledge chunks (strictly skipped when PERSONAL scope is sealed!)
        if allow_personal:
            pchunk_stmt = select(PersonalKnowledgeChunkModel).limit(self._max_chunks)
            for pchunk in session.scalars(pchunk_stmt).all():
                p_scope = (
                    DekScope.WORK
                    if pchunk.doc_title_enc.startswith("MO2:v1:W:")
                    else DekScope.PERSONAL
                )
                p_title = cipher.decrypt_text(
                    pchunk.doc_title_enc,
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_personal_knowledge_chunks",
                        row_pk=pchunk.pchunk_id,
                        column_name="doc_title_enc",
                        dek_scope=p_scope,
                    ),
                    keys,
                )
                p_body = cipher.decrypt_text(
                    pchunk.chunk_text_enc,
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_personal_knowledge_chunks",
                        row_pk=pchunk.pchunk_id,
                        column_name="chunk_text_enc",
                        dek_scope=p_scope,
                    ),
                    keys,
                )
                p_emb = cipher.decrypt_blob(
                    pchunk.embedding_enc,
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_personal_knowledge_chunks",
                        row_pk=pchunk.pchunk_id,
                        column_name="embedding_enc",
                        dek_scope=p_scope,
                    ),
                    keys,
                )
                docs_batch.append(
                    RamIndexDocument(
                        item_id=pchunk.pchunk_id,
                        item_kind="PERSONAL_K1",
                        dek_scope=p_scope,
                        evidence_tier=EvidenceTier.K1_APPROVED_WIKI_SOP,
                        title_text=p_title,
                        body_text=p_body,
                        valid_from_utc=parse_utc_iso(pchunk.doc_updated_at_utc),
                        embedding=p_emb,
                        is_archived_or_draft=bool(pchunk.is_archived_or_draft),
                    )
                )

        _ = now_utc
        return self.upsert_batch(docs_batch)

    # ========================================================================
    # 4-Way Reciprocal Rank Fusion Search (`< 5ms` Target)
    # ========================================================================

    def search(
        self,
        query_text: str,
        *,
        query_embedding: Sequence[float] | np.ndarray[Any, Any] | bytes | None = None,
        query_sparse_terms: Sequence[str] = (),
        anchor_situation_id: str | None = None,
        anchor_project_id: str | None = None,
        anchor_contact_ids: Sequence[str] = (),
        keys: UnlockedVaultKeys | None = None,
        allowed_scopes: frozenset[DekScope] | None = None,
        top_k: int = 10,
        now_utc: datetime | None = None,
    ) -> list[HybridSearchHit]:
        """Execute 4-way RRF (`FTS5 BM25` + sparse/handle + `NumPy` cosine + 1-hop graph/recency)."""
        if self._closed or top_k <= 0 or not self._docs:
            return []

        ref_now = now_utc if now_utc is not None else self._clock.now_utc()
        effective_scopes = self._resolve_allowed_scopes(keys, allowed_scopes)
        candidate_cap = max(top_k * 5, 64)
        rrf_k = float(self._rrf_k)
        rrf_scores: dict[str, float] = {}

        # --- Modality 1: `:memory:` FTS5 BM25 Lexical Ranking ---
        fts_ranked = self._rank_fts5_bm25(query_text, effective_scopes, candidate_cap)
        for rank_1based, item_id in enumerate(fts_ranked, start=1):
            rrf_scores[item_id] = rrf_scores.get(item_id, 0.0) + (1.0 / (rrf_k + rank_1based))

        # --- Modality 2: Sparse Token / Entity / Handle / ID Exact Match ---
        sparse_ranked = self._rank_sparse_handles(
            query_text, query_sparse_terms, effective_scopes, candidate_cap
        )
        for rank_1based, item_id in enumerate(sparse_ranked, start=1):
            rrf_scores[item_id] = rrf_scores.get(item_id, 0.0) + (1.0 / (rrf_k + rank_1based))

        # --- Modality 3: Contiguous NumPy Float32 L2 Cosine Similarity ---
        dense_ranked = self._rank_dense_cosine(query_embedding, effective_scopes, candidate_cap)
        for rank_1based, item_id in enumerate(dense_ranked, start=1):
            rrf_scores[item_id] = rrf_scores.get(item_id, 0.0) + (1.0 / (rrf_k + rank_1based))

        # --- Modality 4: 1-Hop Situation/Project/Contact Graph + Temporal Recency ---
        seed_ids = list(
            dict.fromkeys(fts_ranked[:5] + sparse_ranked[:5] + dense_ranked[:5])
        )
        graph_recency_ranked = self._rank_graph_and_recency(
            seed_ids=seed_ids,
            matched_pool=rrf_scores.keys(),
            anchor_situation_id=anchor_situation_id,
            anchor_project_id=anchor_project_id,
            anchor_contact_ids=anchor_contact_ids,
            effective_scopes=effective_scopes,
            now_epoch=ref_now.timestamp(),
            limit=candidate_cap,
        )
        for rank_1based, item_id in enumerate(graph_recency_ranked, start=1):
            rrf_scores[item_id] = rrf_scores.get(item_id, 0.0) + (1.0 / (rrf_k + rank_1based))

        if not rrf_scores:
            return []

        # Deterministic sort: highest RRF score -> EvidenceTier precedence -> valid_from_utc -> item_id
        ranked_items = sorted(
            rrf_scores.items(),
            key=lambda kv: (
                kv[1],
                self._docs[kv[0]].evidence_tier.precedence_rank,
                self._docs[kv[0]].valid_from_epoch,
                kv[0],
            ),
            reverse=True,
        )[:top_k]

        hits: list[HybridSearchHit] = []
        wiki_cutoff = ref_now - timedelta(days=WikiStaleDays)
        for item_id, score in ranked_items:
            doc = self._docs[item_id]
            ttl_hours = (
                doc.freshness_ttl_hours
                if doc.freshness_ttl_hours is not None
                else DefaultVolatileTtlHours
            )
            is_stale_vol = (
                doc.volatility_class == FactVolatility.VOLATILE_LIVE_STATE
                and (ref_now - doc.valid_from_utc) > timedelta(hours=ttl_hours)
            )
            is_wiki_item = (
                doc.evidence_tier == EvidenceTier.K1_APPROVED_WIKI_SOP
                or doc.item_kind in {"PERSONAL_K1", "SHARED_K1", "WIKI"}
                or doc.is_archived_or_draft
            )
            is_stale_wk = is_wiki_item and (
                doc.is_archived_or_draft or doc.valid_from_utc < wiki_cutoff
            )

            hits.append(
                HybridSearchHit(
                    item_id=doc.item_id,
                    item_kind=doc.item_kind,
                    evidence_tier=doc.evidence_tier,
                    situation_id=doc.situation_id,
                    rrf_score=round(score, 8),
                    title_text=doc.title_text,
                    snippet_text=doc.snippet_text,
                    valid_from_utc=doc.valid_from_utc,
                    is_stale_volatile=is_stale_vol,
                    is_stale_wiki=is_stale_wk,
                )
            )
        return hits

    # ========================================================================
    # Zeroing & Lifecycle Cleanup
    # ========================================================================

    def clear_and_zero_ram(self) -> None:
        """Zero dense `NumPy` vectors and clear `:memory:` FTS5 rows without closing `ram_conn`."""
        if self._unit_matrix.size > 0:
            self._unit_matrix.fill(0.0)
        self._unit_matrix = np.zeros((0, 0), dtype=np.float32)
        self._vec_dim = None
        self._vec_count = 0
        self._vec_item_ids.clear()
        self._docs.clear()
        self._sparse_inverted.clear()
        self._by_situation.clear()
        self._by_project.clear()
        self._by_contact.clear()
        self._used_bytes = 0

        if not self._closed:
            self._ram_conn.execute(f"DELETE FROM {RAM_FTS5_TABLE_NAME};")
            self._ram_conn.commit()

    def zero_and_close(self) -> None:
        """Zero all `NumPy` buffers, clear inverted indexes, and wipe/close `:memory:` SQLite."""
        if self._closed:
            return
        self.clear_and_zero_ram()
        self._closed = True
        if self._owns_conn:
            close_and_wipe_ram_fts(self._ram_conn)

    # ========================================================================
    # Internal Modality Ranking & Vector Matrix Helpers
    # ========================================================================

    def _resolve_allowed_scopes(
        self,
        keys: UnlockedVaultKeys | None,
        allowed_scopes: frozenset[DekScope] | None,
    ) -> frozenset[DekScope]:
        if keys is not None:
            if (
                keys.lease_expires_utc is not None
                and self._clock.now_utc() >= keys.lease_expires_utc
            ):
                raise PrivacyScopeSealedError("Continuity handover lease has expired.")
            if keys.is_break_glass_handover or keys.dek_personal is None:
                if allowed_scopes is not None and allowed_scopes == frozenset({DekScope.PERSONAL}):
                    raise PrivacyScopeSealedError(
                        "PERSONAL compartment cannot be searched during Mode B continuity handover."
                    )
                return frozenset({DekScope.WORK})

        if allowed_scopes is not None:
            return allowed_scopes
        return frozenset({DekScope.WORK, DekScope.PERSONAL})

    def _rank_fts5_bm25(
        self,
        query_text: str,
        effective_scopes: frozenset[DekScope],
        limit: int,
    ) -> list[str]:
        match_expr = build_safe_fts5_match_expr(query_text)
        if not match_expr:
            return []
        rows = self._ram_conn.execute(
            f"SELECT item_id FROM {RAM_FTS5_TABLE_NAME} "
            f"WHERE {RAM_FTS5_TABLE_NAME} MATCH ? "
            f"ORDER BY bm25({RAM_FTS5_TABLE_NAME}) ASC "
            f"LIMIT ?",
            (match_expr, limit * 2),
        ).fetchall()
        ranked: list[str] = []
        for (raw_id,) in rows:
            item_id = str(raw_id)
            doc = self._docs.get(item_id)
            if doc is not None and doc.dek_scope in effective_scopes:
                ranked.append(item_id)
                if len(ranked) >= limit:
                    break
        return ranked

    def _rank_sparse_handles(
        self,
        query_text: str,
        query_sparse_terms: Sequence[str],
        effective_scopes: frozenset[DekScope],
        limit: int,
    ) -> list[str]:
        explicit_q = {t.strip().lower() for t in query_sparse_terms if t.strip()}
        text_q = set(extract_sparse_tokens(query_text))
        all_q = explicit_q | text_q
        if not all_q:
            return []

        scores: dict[str, float] = {}
        for tok in all_q:
            matched_ids = self._sparse_inverted.get(tok)
            if not matched_ids:
                continue
            is_high_signal = (
                tok in explicit_q or "@" in tok or tok.startswith("+") or "-" in tok
            )
            base_w = 2.5 if is_high_signal else 1.0
            for item_id in matched_ids:
                doc = self._docs.get(item_id)
                if doc is None or doc.dek_scope not in effective_scopes:
                    continue
                bonus = 1.5 if tok in doc.explicit_sparse_set else 1.0
                scores[item_id] = scores.get(item_id, 0.0) + (base_w * bonus)

        if not scores:
            return []

        ordered = sorted(
            scores.items(),
            key=lambda kv: (kv[1], self._docs[kv[0]].valid_from_epoch),
            reverse=True,
        )
        return [kv[0] for kv in ordered[:limit]]

    def _rank_dense_cosine(
        self,
        query_embedding: Sequence[float] | np.ndarray[Any, Any] | bytes | None,
        effective_scopes: frozenset[DekScope],
        limit: int,
    ) -> list[str]:
        if self._vec_count == 0 or self._vec_dim is None:
            return []
        q_unit = _coerce_unit_float32(query_embedding)
        if q_unit is None or int(q_unit.shape[0]) != self._vec_dim:
            return []

        sims = self._unit_matrix[: self._vec_count] @ q_unit
        k_take = min(self._vec_count, limit * 2)
        if k_take < self._vec_count:
            top_idx = np.argpartition(sims, -k_take)[-k_take:]
            sorted_idx = top_idx[np.argsort(sims[top_idx])[::-1]]
        else:
            sorted_idx = np.argsort(sims)[::-1]

        ranked: list[str] = []
        for idx in sorted_idx:
            score = float(sims[int(idx)])
            if score <= 0.0:
                break
            item_id = self._vec_item_ids[int(idx)]
            doc = self._docs.get(item_id)
            if doc is not None and doc.dek_scope in effective_scopes:
                ranked.append(item_id)
                if len(ranked) >= limit:
                    break
        return ranked

    def _rank_graph_and_recency(
        self,
        *,
        seed_ids: Sequence[str],
        matched_pool: Any,
        anchor_situation_id: str | None,
        anchor_project_id: str | None,
        anchor_contact_ids: Sequence[str],
        effective_scopes: frozenset[DekScope],
        now_epoch: float,
        limit: int,
    ) -> list[str]:
        graph_scores: dict[str, float] = {}

        # 1. Explicit caller anchor neighborhood
        if anchor_situation_id:
            for item_id in self._by_situation.get(anchor_situation_id, ()):
                graph_scores[item_id] = graph_scores.get(item_id, 0.0) + 3.0
        if anchor_project_id:
            for item_id in self._by_project.get(anchor_project_id, ()):
                graph_scores[item_id] = graph_scores.get(item_id, 0.0) + 2.0
        for cid in anchor_contact_ids:
            if cid:
                for item_id in self._by_contact.get(cid, ()):
                    graph_scores[item_id] = graph_scores.get(item_id, 0.0) + 2.0

        # 2. 1-hop graph expansion from top lexical/sparse/dense seeds
        for seed_id in seed_ids:
            seed_doc = self._docs.get(seed_id)
            if seed_doc is None or seed_doc.dek_scope not in effective_scopes:
                continue
            if seed_doc.situation_id:
                for nbr_id in self._by_situation.get(seed_doc.situation_id, ()):
                    graph_scores[nbr_id] = graph_scores.get(nbr_id, 0.0) + 1.5
            if seed_doc.project_id:
                for nbr_id in self._by_project.get(seed_doc.project_id, ()):
                    graph_scores[nbr_id] = graph_scores.get(nbr_id, 0.0) + 1.0
            for cid in seed_doc.contact_ids:
                for nbr_id in self._by_contact.get(cid, ()):
                    graph_scores[nbr_id] = graph_scores.get(nbr_id, 0.0) + 1.0

        # 3. Combine 1-hop graph affinity with continuous temporal recency decay
        candidates: set[str] = set(graph_scores.keys()) | set(matched_pool)
        if not candidates:
            return []

        combined: list[tuple[float, float, str]] = []
        for item_id in candidates:
            doc = self._docs.get(item_id)
            if doc is None or doc.dek_scope not in effective_scopes:
                continue
            age_days = max(0.0, (now_epoch - doc.valid_from_epoch) / 86_400.0)
            recency_weight = math.exp(-DecayLambdaPerDay * age_days)
            total_signal = graph_scores.get(item_id, 0.0) + recency_weight
            combined.append((total_signal, doc.valid_from_epoch, item_id))

        combined.sort(reverse=True)
        return [item[2] for item in combined[:limit]]

    def _append_unit_vector(
        self,
        item_id: str,
        unit_vec: np.ndarray[Any, np.dtype[np.float32]],
    ) -> int:
        dim = int(unit_vec.shape[0])
        if self._vec_dim is None:
            self._vec_dim = dim
            init_cap = min(max(64, self._max_chunks), 256)
            self._unit_matrix = np.zeros((init_cap, dim), dtype=np.float32)

        if self._vec_count >= self._unit_matrix.shape[0]:
            new_cap = max(self._vec_count + 1, self._unit_matrix.shape[0] * 2)
            grown = np.zeros((new_cap, dim), dtype=np.float32)
            if self._vec_count > 0:
                grown[: self._vec_count] = self._unit_matrix[: self._vec_count]
                self._unit_matrix.fill(0.0)
            self._unit_matrix = grown

        row_idx = self._vec_count
        self._unit_matrix[row_idx] = unit_vec
        self._vec_item_ids.append(item_id)
        self._vec_count += 1
        return row_idx

    def _swap_remove_vector_row(self, row_idx: int) -> None:
        if self._vec_count <= 0 or row_idx >= self._vec_count:
            return
        last_idx = self._vec_count - 1
        if row_idx != last_idx:
            moved_id = self._vec_item_ids[last_idx]
            self._unit_matrix[row_idx] = self._unit_matrix[last_idx]
            self._vec_item_ids[row_idx] = moved_id
            moved_doc = self._docs.get(moved_id)
            if moved_doc is not None:
                moved_doc.vec_row_index = row_idx
        self._unit_matrix[last_idx].fill(0.0)
        self._vec_item_ids.pop()
        self._vec_count -= 1

    def _evict_until_fits(self, incoming_bytes: int) -> None:
        while self._docs and (
            len(self._docs) >= self._max_chunks
            or (self._used_bytes + incoming_bytes) > self._max_bytes
        ):
            # Evict lowest activation_score, then oldest valid_from_epoch
            victim_id = min(
                self._docs.keys(),
                key=lambda k: (self._docs[k].activation_score, self._docs[k].valid_from_epoch),
            )
            self.remove_document(victim_id)


RamSearchIndex = RamHybridSearchIndex

__all__ = [
    "RamHybridSearchIndex",
    "RamIndexDocument",
    "RamSearchIndex",
    "build_safe_fts5_match_expr",
    "extract_sparse_tokens",
]
