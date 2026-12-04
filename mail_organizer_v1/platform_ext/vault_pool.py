# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Per-user single-writer LRU `SovereignVaultPool` (`VaultHandlePool`) (`STEP_02` § 1 & `SHARED_03` § 2).

Level-1 (`platform_ext`) horizontal service:
- Strictly ZERO imports from `mail_organizer_v1.storage` or mail domain modules.
- Capped at `MaxActiveVaultHandles = 25` (LRU) with `VaultIdleEvictSeconds = 1_800` idle eviction.
- Opens per-user `vault.db` in SQLite `WAL` mode, hydrates `:memory:` FTS5 + dense `NumPy` vectors
  for rows where `memory_tier != 'CONDENSED_ARCHIVE'` (`<= 15,000` items, `<= 64 MB`).
- Serializes writers per user via `asyncio.Lock` while permitting concurrent WAL readers,
  syncing staged `:memory:` mutations inside the write lock upon commit.
- Zeroes `NumPy` float32 matrices (`arr.fill(0.0)`) and key `bytearray` buffers via `memoryview`,
  drops `:memory:` SQLite, and disposes `vault.db` handles on lock, eviction, crypto-shred, or shutdown.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import re
import sqlite3
from typing import Any, Final

from cryptography.hazmat.primitives.asymmetric import rsa
import numpy as np
from sqlalchemy import Engine, create_engine, event, text
from sqlalchemy.orm import Session, sessionmaker

from core_platform.app.telemetry.audit_engine import AuditEngine

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    BreakGlassAuditEventType,
    DekScope,
    EvidenceTier,
    MaxActiveVaultHandles,
    MaxRamFtsChunks,
    MaxRamIndexBytes,
    MemoryTier,
    PrivacyMode,
    VaultIdleEvictSeconds,
)
from mail_organizer_v1.contracts.errors import (
    InvalidHandoverPayloadError,
    PrivacyScopeSealedError,
)
from mail_organizer_v1.contracts.privacy import (
    AadCoordinates,
    ContinuityHandoverRequest,
    TenantAadCoordinates,
    UnlockedVaultKeys,
)
from mail_organizer_v1.platform_ext.vault_cipher import (
    VaultCipher,
    unwrap_mode_b_escrow,
)

_ACTIVE_WRITE_HANDLES: ContextVar[
    tuple[tuple[int, str, int, object, "ActiveVaultSessionHandle"], ...]
] = ContextVar("_ACTIVE_WRITE_HANDLES", default=())

_POOL_SQLITE_PRAGMAS: Final[tuple[str, ...]] = (
    "PRAGMA journal_mode = WAL;",
    "PRAGMA synchronous = NORMAL;",
    "PRAGMA foreign_keys = ON;",
    "PRAGMA busy_timeout = 5000;",
    "PRAGMA temp_store = MEMORY;",
)

_VAULT_HEADER_DDL: Final[str] = """
CREATE TABLE IF NOT EXISTS mo2_vault_header (
    singleton_id INTEGER NOT NULL PRIMARY KEY,
    schema_version INTEGER NOT NULL,
    privacy_mode TEXT NOT NULL,
    wrapped_dek_work BLOB NOT NULL,
    wrapped_dek_personal BLOB NOT NULL,
    wrapped_dek_work_escrow BLOB,
    hmac_salt BLOB NOT NULL,
    created_at_utc TEXT NOT NULL,
    rotated_at_utc TEXT,
    CONSTRAINT ck_mo2_vault_header_singleton CHECK (singleton_id = 1),
    CONSTRAINT ck_mo2_vault_header_mode_a_no_escrow CHECK (
        privacy_mode != 'MODE_A_STRICT_ZERO_KNOWLEDGE' OR wrapped_dek_work_escrow IS NULL
    )
);
""".strip()

_RAM_FTS5_BOOTSTRAP_SQL: Final[str] = """
CREATE VIRTUAL TABLE IF NOT EXISTS ram_fts_index USING fts5(
    item_id UNINDEXED,
    item_kind UNINDEXED,
    evidence_tier UNINDEXED,
    situation_id UNINDEXED,
    project_id UNINDEXED,
    title_text,
    body_text,
    sparse_terms,
    tokenize = 'unicode61 remove_diacritics 2'
);
""".strip()

_SAFE_SEGMENT_RE: Final[re.Pattern[str]] = re.compile(r"[^a-zA-Z0-9._-]+")


def format_utc_iso(dt: datetime) -> str:
    """Format a timezone-aware datetime as fixed-width canonical UTC ISO-8601 (`YYYY-MM-DDTHH:MM:SS.ffffffZ`)."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("UTC timestamp must be timezone-aware.")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_utc_iso(raw: str) -> datetime:
    """Parse an ISO-8601 UTC string into a timezone-aware `timezone.utc` datetime."""
    cleaned = raw.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    parsed = datetime.fromisoformat(cleaned)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def zero_bytearray(buf: bytearray | None) -> None:
    """Cryptographically zero a mutable `bytearray` in-place via `memoryview`."""
    if buf is not None and len(buf) > 0:
        with memoryview(buf) as mv:
            mv[:] = b"\x00" * len(mv)


def validate_handover_request_step_a(req: ContinuityHandoverRequest) -> None:
    """Step A (`HTTP 422`): Validate handover payload completeness & separation of duties."""
    email_clean = req.backup_assignee_email.strip()
    if (
        not req.tenant_id.strip()
        or req.admin_user_id <= 0
        or req.target_user_id <= 0
        or req.admin_user_id == req.target_user_id
        or not req.reason_code.strip()
        or not req.ticket_reference.strip()
        or not email_clean
        or "@" not in email_clean
    ):
        raise InvalidHandoverPayloadError(
            "ContinuityHandoverRequest requires non-empty reason_code, ticket_reference, "
            "valid backup_assignee_email, and distinct positive admin_user_id / target_user_id."
        )


@dataclass
class _RegisteredKeyBuffers:
    """Mutable key buffer holder so cached keys can be deterministically zeroed via `memoryview`."""

    unlocked_keys: UnlockedVaultKeys
    dek_work_buf: bytearray
    dek_personal_buf: bytearray | None
    k_hmac_buf: bytearray

    @classmethod
    def from_keys(cls, keys: UnlockedVaultKeys) -> _RegisteredKeyBuffers:
        return cls(
            unlocked_keys=keys,
            dek_work_buf=bytearray(keys.dek_work),
            dek_personal_buf=(
                bytearray(keys.dek_personal) if keys.dek_personal is not None else None
            ),
            k_hmac_buf=bytearray(keys.k_hmac),
        )

    def zero(self) -> None:
        zero_bytearray(self.dek_work_buf)
        zero_bytearray(self.dek_personal_buf)
        zero_bytearray(self.k_hmac_buf)


@dataclass
class ActiveVaultEntry:
    """LRU pool entry holding a per-user `vault.db` engine, `:memory:` FTS5, and RAM buffers."""

    tenant_id: str
    user_id: int
    vault_path: Path
    engine: Engine
    session_factory: sessionmaker[Session]
    ram_fts_conn: sqlite3.Connection
    write_lock: asyncio.Lock
    dek_work_buf: bytearray
    dek_personal_buf: bytearray | None
    k_hmac_buf: bytearray
    unlocked_keys: UnlockedVaultKeys | None
    embedding_matrix: np.ndarray[Any, np.dtype[np.float32]]
    embedding_item_ids: list[str]
    last_used_utc: datetime
    hydrated_count: int = 0
    ram_index_obj: Any = None
    active_pins: int = 0
    is_closed: bool = False


class ActiveVaultSessionHandle:
    """Concrete `VaultSessionHandle` yielded by `SovereignVaultPool.acquire_user_session`."""

    def __init__(
        self,
        *,
        entry: ActiveVaultEntry,
        session: Session,
        is_write: bool,
        now_utc: datetime,
    ) -> None:
        self._entry: ActiveVaultEntry = entry
        self._session: Session = session
        self._is_write: bool = is_write
        self._now_utc: datetime = now_utc
        self._staged_ram_mutations: list[Callable[[], Any]] = []

    @property
    def tenant_id(self) -> str:
        return self._entry.tenant_id

    @property
    def user_id(self) -> int:
        return self._entry.user_id

    @property
    def session(self) -> Session:
        return self._session

    @property
    def ram_fts_conn(self) -> sqlite3.Connection:
        return self._entry.ram_fts_conn

    @property
    def is_write(self) -> bool:
        return self._is_write

    @property
    def keys(self) -> UnlockedVaultKeys:
        keys = self._entry.unlocked_keys
        if keys is None:
            raise PrivacyScopeSealedError("User vault keys are locked or not initialized.")
        if keys.lease_expires_utc is not None and self._now_utc >= keys.lease_expires_utc:
            raise PrivacyScopeSealedError("Continuity handover lease has expired.")
        return keys

    @property
    def ram_index(self) -> Any:
        return self._entry.ram_index_obj

    def attach_ram_index(self, ram_index: Any) -> None:
        """Bind a higher-level `:memory:` search index object so pool eviction zeroes it too."""
        self._entry.ram_index_obj = ram_index

    def stage_ram_mutation(self, mutation: Callable[[], Any]) -> None:
        """Queue a `:memory:` index mutation to run atomically inside `write_lock` post-commit."""
        if not self._is_write:
            raise RuntimeError("Cannot stage RAM mutations on a read-only vault session.")
        self._staged_ram_mutations.append(mutation)

    def flush_ram_mutations(self) -> None:
        """Execute and clear queued `:memory:` mutations (invoked by pool inside `write_lock`)."""
        callbacks = list(self._staged_ram_mutations)
        self._staged_ram_mutations.clear()
        for fn in callbacks:
            fn()


def _create_pool_sqlite_engine(vault_path: Path) -> Engine:
    vault_path.parent.mkdir(parents=True, exist_ok=True)
    url = f"sqlite:///{vault_path.as_posix()}"
    engine = create_engine(
        url,
        future=True,
        connect_args={"check_same_thread": False},
    )

    @event.listens_for(engine, "connect")
    def _set_sqlite_pragmas(dbapi_conn: Any, _record: Any) -> None:
        cursor = dbapi_conn.cursor()
        try:
            for stmt in _POOL_SQLITE_PRAGMAS:
                cursor.execute(stmt)
        finally:
            cursor.close()

    return engine


def _open_ram_fts_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    db_list = conn.execute("PRAGMA database_list;").fetchall()
    for _seq, name, file_path in db_list:
        if name == "main" and file_path:
            conn.close()
            raise ValueError("RAM FTS5 connection must strictly reside in ':memory:'.")
    conn.execute("PRAGMA temp_store = MEMORY;")
    conn.execute(_RAM_FTS5_BOOTSTRAP_SQL)
    conn.commit()
    return conn


def _wipe_and_close_ram_fts_conn(conn: sqlite3.Connection) -> None:
    try:
        has_tbl = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ram_fts_index'"
        ).fetchone()
        if has_tbl is not None:
            conn.execute("DELETE FROM ram_fts_index;")
            conn.commit()
            conn.execute("VACUUM;")
    except sqlite3.Error:
        pass
    finally:
        try:
            conn.close()
        except sqlite3.Error:
            pass


def _overwrite_and_fsync(path: Path) -> None:
    if not path.exists() or not path.is_file():
        return
    total_len = max(path.stat().st_size, 4096)
    with path.open("r+b") as fh:
        fh.seek(0)
        rem = total_len
        while rem > 0:
            step = min(rem, 65_536)
            fh.write(os.urandom(step))
            rem -= step
        fh.flush()
        os.fsync(fh.fileno())


class SovereignVaultPool:
    """Bounded LRU per-user SQLite `vault.db` + `:memory:` index pool (`SovereignVaultPort`)."""

    def __init__(
        self,
        vaults_root_dir: Path | str,
        platform_master_key_bytes: bytes | None = None,
        *,
        cipher: VaultCipher | None = None,
        clock: ClockPort | None = None,
        max_active_handles: int = MaxActiveVaultHandles,
        idle_evict_seconds: int = VaultIdleEvictSeconds,
        user_salt_resolver: Callable[[str, int], bytes] | None = None,
        schema_initializer: Callable[[Engine], Any] | None = None,
        ram_index_hydrator: (
            Callable[[Session, sqlite3.Connection, UnlockedVaultKeys], Any] | None
        ) = None,
        escrow_private_key_pem: rsa.RSAPrivateKey | bytes | str | None = None,
    ) -> None:
        if cipher is None:
            if platform_master_key_bytes is None:
                raise ValueError("Provide either `platform_master_key_bytes` or `cipher`.")
            self._cipher: VaultCipher = VaultCipher(platform_master_key_bytes)
        else:
            self._cipher = cipher

        if max_active_handles < 1:
            raise ValueError("max_active_handles must be >= 1.")

        self._vaults_root: Path = Path(vaults_root_dir)
        self._vaults_root.mkdir(parents=True, exist_ok=True)
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._max_handles: int = max_active_handles
        self._idle_evict_seconds: int = idle_evict_seconds
        self._user_salt_resolver = user_salt_resolver
        self._schema_initializer = schema_initializer
        self._ram_index_hydrator = ram_index_hydrator
        self._escrow_private_key = escrow_private_key_pem

        self._handles: OrderedDict[tuple[str, int], ActiveVaultEntry] = OrderedDict()
        self._registered_keys: dict[tuple[str, int], _RegisteredKeyBuffers] = {}
        self._known_26table_vaults: set[tuple[str, int]] = set()
        self._explicitly_locked_coords: set[tuple[str, int]] = set()
        self._pool_lock: asyncio.Lock = asyncio.Lock()

    @property
    def cipher(self) -> VaultCipher:
        return self._cipher

    @property
    def active_handle_count(self) -> int:
        return len(self._handles)

    @property
    def active_handle_keys(self) -> tuple[tuple[str, int], ...]:
        return tuple(self._handles.keys())

    def get_active_entry(self, tenant_id: str, user_id: int) -> ActiveVaultEntry | None:
        return self._handles.get((tenant_id.strip(), user_id))

    def resolve_vault_path(self, tenant_id: str, user_id: int) -> Path:
        """Resolve canonical isolated on-disk path `<root>/<tenant_id>/user_<user_id>/vault.db`."""
        cleaned_tenant = _SAFE_SEGMENT_RE.sub("_", tenant_id.strip())
        if not cleaned_tenant:
            raise ValueError("tenant_id must not be empty.")
        if user_id <= 0:
            raise ValueError("user_id must be a positive integer.")
        return self._vaults_root / cleaned_tenant / f"user_{user_id}" / "vault.db"

    def list_known_vault_coords(self) -> list[tuple[str, int]]:
        """Return deduplicated `(tenant_id, user_id)` pairs from pool RAM and disk layout."""
        coords: dict[tuple[str, int], None] = {}
        for key in self._handles:
            coords[key] = None
        for key in self._registered_keys:
            coords[key] = None
        if self._vaults_root.exists():
            for tenant_dir in sorted(self._vaults_root.iterdir()):
                if not tenant_dir.is_dir():
                    continue
                t_id = tenant_dir.name
                for user_dir in sorted(tenant_dir.iterdir()):
                    if not user_dir.is_dir() or not user_dir.name.startswith("user_"):
                        continue
                    suffix = user_dir.name[len("user_") :]
                    if suffix.isdigit() and (user_dir / "vault.db").is_file():
                        coords[(t_id, int(suffix))] = None
        return list(coords.keys())

    # ========================================================================
    # VaultCipherPort Delegation (`SHARED_03` § 2)
    # ========================================================================

    def encrypt_text(
        self,
        plaintext: str,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> str:
        return self._cipher.encrypt_text(
            plaintext, aad, keys, now_utc=self._clock.now_utc()
        )

    def decrypt_text(
        self,
        ciphertext: str,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> str:
        return self._cipher.decrypt_text(
            ciphertext, aad, keys, now_utc=self._clock.now_utc()
        )

    def encrypt_blob(
        self,
        raw: bytes,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> bytes:
        return self._cipher.encrypt_blob(raw, aad, keys, now_utc=self._clock.now_utc())

    def decrypt_blob(
        self,
        cipher: bytes,
        aad: AadCoordinates,
        keys: UnlockedVaultKeys,
    ) -> bytes:
        return self._cipher.decrypt_blob(
            cipher, aad, keys, now_utc=self._clock.now_utc()
        )

    def encrypt_tenant_text(self, plaintext: str, aad: TenantAadCoordinates) -> str:
        return self._cipher.encrypt_tenant_text(plaintext, aad)

    def decrypt_tenant_text(self, ciphertext: str, aad: TenantAadCoordinates) -> str:
        return self._cipher.decrypt_tenant_text(ciphertext, aad)

    def encrypt_tenant_blob(self, raw: bytes, aad: TenantAadCoordinates) -> bytes:
        return self._cipher.encrypt_tenant_blob(raw, aad)

    def decrypt_tenant_blob(self, cipher: bytes, aad: TenantAadCoordinates) -> bytes:
        return self._cipher.decrypt_tenant_blob(cipher, aad)

    def blind_hmac(self, canonical_value: str, k_hmac: bytes) -> str:
        return self._cipher.blind_hmac(canonical_value, k_hmac)

    # ========================================================================
    # Vault Provisioning, Unlocking, Mode B Handover & Crypto-Shredding
    # ========================================================================

    def provision_user_vault(
        self,
        *,
        tenant_id: str,
        user_id: int,
        privacy_mode: PrivacyMode,
        user_secret_salt_bytes: bytes,
        created_at_utc: datetime | None = None,
        escrow_rsa4096_pub: rsa.RSAPublicKey | bytes | str | None = None,
        template_bytes: bytes | None = None,
    ) -> UnlockedVaultKeys:
        """Initialize `vault.db`, write singleton `mo2_vault_header`, and register unlocked keys."""
        clean_tid = tenant_id.strip()
        ts = created_at_utc if created_at_utc is not None else self._clock.now_utc()
        bundle = self._cipher.initialize_user_vault(
            tenant_id=clean_tid,
            user_id=user_id,
            privacy_mode=privacy_mode,
            user_secret_salt_bytes=user_secret_salt_bytes,
            created_at_utc=ts,
            escrow_rsa4096_pub=escrow_rsa4096_pub,
        )

        vault_path = self.resolve_vault_path(clean_tid, user_id)
        vault_path.parent.mkdir(parents=True, exist_ok=True)
        coord = (clean_tid, user_id)

        seed_bytes: bytes | None = None
        if template_bytes is not None and not vault_path.exists():
            seed_bytes = template_bytes
        elif (
            vault_path.is_file()
            and coord not in self._handles
            and not Path(f"{vault_path}-wal").exists()
            and vault_path.stat().st_size >= 4096
        ):
            seed_bytes = vault_path.read_bytes()

        has_all_tables = False
        if seed_bytes is not None and hasattr(sqlite3.Connection, "deserialize"):
            mem_conn = sqlite3.connect(":memory:")
            try:
                mem_conn.deserialize(seed_bytes)
                cnt_row = mem_conn.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name LIKE 'mo2_%'"
                ).fetchone()
                thr_cols = {
                    str(r[1])
                    for r in mem_conn.execute("PRAGMA table_info(mo2_threads);").fetchall()
                }
                drf_cols = {
                    str(r[1])
                    for r in mem_conn.execute("PRAGMA table_info(mo2_staged_drafts);").fetchall()
                }
                has_all_tables = (
                    cnt_row is not None
                    and int(cnt_row[0]) >= 26
                    and "external_thread_id_enc" in thr_cols
                    and "overlay_meta_enc" in thr_cols
                    and "ai_baseline_body_enc" in drf_cols
                )
                if has_all_tables:
                    mem_conn.execute(_VAULT_HEADER_DDL)
                    mem_conn.execute(
                        """
                        INSERT INTO mo2_vault_header (
                            singleton_id, schema_version, privacy_mode,
                            wrapped_dek_work, wrapped_dek_personal,
                            wrapped_dek_work_escrow, hmac_salt,
                            created_at_utc, rotated_at_utc
                        ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(singleton_id) DO UPDATE SET
                            schema_version = excluded.schema_version,
                            privacy_mode = excluded.privacy_mode,
                            wrapped_dek_work = excluded.wrapped_dek_work,
                            wrapped_dek_personal = excluded.wrapped_dek_personal,
                            wrapped_dek_work_escrow = excluded.wrapped_dek_work_escrow,
                            hmac_salt = excluded.hmac_salt,
                            rotated_at_utc = excluded.rotated_at_utc
                        """,
                        (
                            bundle.schema_version,
                            bundle.privacy_mode.value,
                            bundle.wrapped_dek_work,
                            bundle.wrapped_dek_personal,
                            bundle.wrapped_dek_work_escrow,
                            bundle.hmac_salt,
                            format_utc_iso(bundle.created_at_utc),
                            (
                                format_utc_iso(bundle.rotated_at_utc)
                                if bundle.rotated_at_utc is not None
                                else None
                            ),
                        ),
                    )
                    mem_conn.commit()
                    vault_path.write_bytes(mem_conn.serialize())
                    self._known_26table_vaults.add(coord)
            finally:
                mem_conn.close()
        elif vault_path.is_file() and vault_path.stat().st_size >= 4096:
            probe = sqlite3.connect(str(vault_path))
            try:
                for stmt in _POOL_SQLITE_PRAGMAS:
                    probe.execute(stmt)
                cnt_row = probe.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name LIKE 'mo2_%'"
                ).fetchone()
                thr_cols = {
                    str(r[1])
                    for r in probe.execute("PRAGMA table_info(mo2_threads);").fetchall()
                }
                drf_cols = {
                    str(r[1])
                    for r in probe.execute("PRAGMA table_info(mo2_staged_drafts);").fetchall()
                }
                has_all_tables = (
                    cnt_row is not None
                    and int(cnt_row[0]) >= 26
                    and "external_thread_id_enc" in thr_cols
                    and "overlay_meta_enc" in thr_cols
                    and "ai_baseline_body_enc" in drf_cols
                )
                if has_all_tables:
                    probe.execute(_VAULT_HEADER_DDL)
                    probe.execute(
                        """
                        INSERT INTO mo2_vault_header (
                            singleton_id, schema_version, privacy_mode,
                            wrapped_dek_work, wrapped_dek_personal,
                            wrapped_dek_work_escrow, hmac_salt,
                            created_at_utc, rotated_at_utc
                        ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(singleton_id) DO UPDATE SET
                            schema_version = excluded.schema_version,
                            privacy_mode = excluded.privacy_mode,
                            wrapped_dek_work = excluded.wrapped_dek_work,
                            wrapped_dek_personal = excluded.wrapped_dek_personal,
                            wrapped_dek_work_escrow = excluded.wrapped_dek_work_escrow,
                            hmac_salt = excluded.hmac_salt,
                            rotated_at_utc = excluded.rotated_at_utc
                        """,
                        (
                            bundle.schema_version,
                            bundle.privacy_mode.value,
                            bundle.wrapped_dek_work,
                            bundle.wrapped_dek_personal,
                            bundle.wrapped_dek_work_escrow,
                            bundle.hmac_salt,
                            format_utc_iso(bundle.created_at_utc),
                            (
                                format_utc_iso(bundle.rotated_at_utc)
                                if bundle.rotated_at_utc is not None
                                else None
                            ),
                        ),
                    )
                    probe.commit()
                    self._known_26table_vaults.add(coord)
            finally:
                probe.close()

        if not has_all_tables:
            engine = _create_pool_sqlite_engine(vault_path)
            try:
                if self._schema_initializer is not None:
                    self._schema_initializer(engine)
                with engine.begin() as conn:
                    conn.exec_driver_sql(_VAULT_HEADER_DDL)
                    conn.execute(
                        text(
                            """
                            INSERT INTO mo2_vault_header (
                                singleton_id, schema_version, privacy_mode,
                                wrapped_dek_work, wrapped_dek_personal,
                                wrapped_dek_work_escrow, hmac_salt,
                                created_at_utc, rotated_at_utc
                            ) VALUES (
                                1, :schema_version, :privacy_mode,
                                :wrapped_dek_work, :wrapped_dek_personal,
                                :wrapped_dek_work_escrow, :hmac_salt,
                                :created_at_utc, :rotated_at_utc
                            )
                            ON CONFLICT(singleton_id) DO UPDATE SET
                                schema_version = excluded.schema_version,
                                privacy_mode = excluded.privacy_mode,
                                wrapped_dek_work = excluded.wrapped_dek_work,
                                wrapped_dek_personal = excluded.wrapped_dek_personal,
                                wrapped_dek_work_escrow = excluded.wrapped_dek_work_escrow,
                                hmac_salt = excluded.hmac_salt,
                                rotated_at_utc = excluded.rotated_at_utc
                            """
                        ),
                        {
                            "schema_version": bundle.schema_version,
                            "privacy_mode": bundle.privacy_mode.value,
                            "wrapped_dek_work": bundle.wrapped_dek_work,
                            "wrapped_dek_personal": bundle.wrapped_dek_personal,
                            "wrapped_dek_work_escrow": bundle.wrapped_dek_work_escrow,
                            "hmac_salt": bundle.hmac_salt,
                            "created_at_utc": format_utc_iso(bundle.created_at_utc),
                            "rotated_at_utc": (
                                format_utc_iso(bundle.rotated_at_utc)
                                if bundle.rotated_at_utc is not None
                                else None
                            ),
                        },
                    )
            finally:
                engine.dispose()

        self.register_unlocked_keys(bundle.unlocked_keys)
        return bundle.unlocked_keys

    def read_vault_header(
        self,
        tenant_id: str,
        user_id: int,
    ) -> tuple[PrivacyMode, bytes | None, bytes]:
        """Read `(privacy_mode, wrapped_dek_work_escrow, hmac_salt)` from `mo2_vault_header`."""
        clean_tid = tenant_id.strip()
        vault_path = self.resolve_vault_path(clean_tid, user_id)
        if not vault_path.is_file():
            raise PrivacyScopeSealedError(f"Vault file not found for ({clean_tid}, {user_id}).")

        conn = sqlite3.connect(str(vault_path))
        try:
            has_tbl = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mo2_vault_header'"
            ).fetchone()
            if has_tbl is None:
                raise PrivacyScopeSealedError("Vault header table is not initialized.")
            row = conn.execute(
                "SELECT privacy_mode, wrapped_dek_work_escrow, hmac_salt "
                "FROM mo2_vault_header WHERE singleton_id = 1"
            ).fetchone()
            if row is None:
                raise PrivacyScopeSealedError("Vault header singleton row is missing.")
            mode = PrivacyMode(str(row[0]))
            escrow_bytes = bytes(row[1]) if row[1] is not None else None
            hmac_salt = bytes(row[2])
            return mode, escrow_bytes, hmac_salt
        finally:
            conn.close()

    def unlock_user_vault(
        self,
        *,
        tenant_id: str,
        user_id: int,
        user_secret_salt_bytes: bytes,
    ) -> UnlockedVaultKeys:
        """Unwrap full user DEKs (`WORK` + `PERSONAL`) from `mo2_vault_header` and register in RAM."""
        clean_tid = tenant_id.strip()
        vault_path = self.resolve_vault_path(clean_tid, user_id)
        if not vault_path.is_file():
            raise PrivacyScopeSealedError(f"Vault file not found for ({clean_tid}, {user_id}).")

        conn = sqlite3.connect(str(vault_path))
        try:
            row = conn.execute(
                "SELECT privacy_mode, wrapped_dek_work, wrapped_dek_personal, hmac_salt "
                "FROM mo2_vault_header WHERE singleton_id = 1"
            ).fetchone()
            if row is None:
                raise PrivacyScopeSealedError("Vault header singleton row is missing.")
            unlocked = self._cipher.unlock_user_vault(
                tenant_id=clean_tid,
                user_id=user_id,
                privacy_mode=PrivacyMode(str(row[0])),
                wrapped_dek_work=bytes(row[1]),
                wrapped_dek_personal=bytes(row[2]),
                hmac_salt=bytes(row[3]),
                user_secret_salt_bytes=user_secret_salt_bytes,
            )
        finally:
            conn.close()

        self.register_unlocked_keys(unlocked)
        return unlocked

    def register_unlocked_keys(self, keys: UnlockedVaultKeys) -> None:
        """Register or replace active unlocked key material for `(keys.tenant_id, keys.user_id)`."""
        coord = (keys.tenant_id.strip(), keys.user_id)
        self._explicitly_locked_coords.discard(coord)
        old_reg = self._registered_keys.pop(coord, None)
        if old_reg is not None:
            old_reg.zero()
        self._registered_keys[coord] = _RegisteredKeyBuffers.from_keys(keys)

        existing = self._handles.get(coord)
        if existing is not None and existing.active_pins == 0:
            # Re-scope cached handle on next acquire (e.g. Mode B handover vs full owner unlock)
            self._handles.pop(coord, None)
            self._close_and_zero_entry(existing)

    def get_registered_keys(self, tenant_id: str, user_id: int) -> UnlockedVaultKeys | None:
        reg = self._registered_keys.get((tenant_id.strip(), user_id))
        return reg.unlocked_keys if reg is not None else None

    def can_access_vault_in_background(self, tenant_id: str, user_id: int) -> bool:
        """Return True if vault is unlocked in RAM or auto-unlockable on cold boot (`not explicitly locked`)."""
        clean_tid = tenant_id.strip()
        uid = int(user_id)
        coord = (clean_tid, uid)
        if self.get_registered_keys(clean_tid, uid) is not None:
            return True
        if coord in self._explicitly_locked_coords:
            return False
        return (
            self._user_salt_resolver is not None
            and self.resolve_vault_path(clean_tid, uid).is_file()
        )

    def open_mode_b_handover_lease(
        self,
        req: ContinuityHandoverRequest,
        now_utc: datetime,
        *,
        escrow_rsa4096_priv: rsa.RSAPrivateKey | bytes | str | None = None,
        audit_engine: AuditEngine | None = None,
        admin_authorizer: Callable[[ContinuityHandoverRequest], bool] | None = None,
        lease_hours: int = 24,
    ) -> UnlockedVaultKeys:
        """Execute Mode B continuity break-glass unwrap (`STEP_02` § 3.4: 422 vs 403 + AuditEngine)."""
        # Step A (HTTP 422): Payload completeness & separation of duties
        validate_handover_request_step_a(req)

        # Step B (HTTP 403): Authorization & Mode B privacy scope verification
        if admin_authorizer is not None and not admin_authorizer(req):
            raise PrivacyScopeSealedError(
                "Admin operator is not authorized for dual-control continuity handover."
            )

        privacy_mode, wrapped_escrow, hmac_salt = self.read_vault_header(
            req.tenant_id, req.target_user_id
        )
        if privacy_mode != PrivacyMode.MODE_B_AUDITED_CONTINUITY_ESCROW or wrapped_escrow is None:
            raise PrivacyScopeSealedError(
                "Continuity handover is forbidden unless vault is in MODE_B_AUDITED_CONTINUITY_ESCROW."
            )

        priv_key = escrow_rsa4096_priv if escrow_rsa4096_priv is not None else self._escrow_private_key
        if priv_key is None:
            raise PrivacyScopeSealedError("Escrow RSA-4096 private key is unavailable.")

        lease_expires = now_utc + timedelta(hours=lease_hours)
        break_glass_keys = unwrap_mode_b_escrow(
            privacy_mode=privacy_mode,
            wrapped_dek_work_escrow=wrapped_escrow,
            hmac_salt=hmac_salt,
            escrow_rsa4096_priv=priv_key,
            request=req,
            now_utc=now_utc,
            lease_expires_utc=lease_expires,
        )

        # Step C: Immutable SHA-256 chained audit event (`BREAK_GLASS_CONTINUITY_UNWRAP`)
        engine_inst = audit_engine if audit_engine is not None else AuditEngine.get_instance()
        engine_inst.record_event(
            action_type=BreakGlassAuditEventType,
            payload_summary={
                "tenant_id": req.tenant_id.strip(),
                "admin_user_id": req.admin_user_id,
                "target_user_id": req.target_user_id,
                "backup_assignee_email": req.backup_assignee_email.strip().lower(),
                "reason_code": req.reason_code.strip(),
                "ticket_reference": req.ticket_reference.strip(),
                "lease_expires_utc": format_utc_iso(lease_expires),
                "unwrapped_scope": DekScope.WORK.value,
                "personal_scope_sealed": True,
            },
            operator_id=str(req.admin_user_id),
        )

        self.register_unlocked_keys(break_glass_keys)
        return break_glass_keys

    async def lock_user_vault(self, tenant_id: str, user_id: int) -> bool:
        """Evict `(tenant_id, user_id)` handle and zero all in-RAM DEK & vector buffers."""
        coord = (tenant_id.strip(), user_id)
        async with self._pool_lock:
            self._explicitly_locked_coords.add(coord)
            removed = False
            reg = self._registered_keys.pop(coord, None)
            if reg is not None:
                reg.zero()
                removed = True
            entry = self._handles.pop(coord, None)
            if entry is not None:
                self._close_and_zero_entry(entry)
                removed = True
            return removed

    async def crypto_shred_user_vault(self, tenant_id: str, user_id: int) -> bool:
        """Lock/zero RAM, destroy wrapped DEKs in `mo2_vault_header`, fsync random bytes & unlink."""
        await self.lock_user_vault(tenant_id, user_id)
        vault_path = self.resolve_vault_path(tenant_id, user_id)
        wal_path = Path(f"{vault_path}-wal")
        shm_path = Path(f"{vault_path}-shm")

        if not (vault_path.exists() or wal_path.exists() or shm_path.exists()):
            return False

        if vault_path.is_file():
            try:
                conn = sqlite3.connect(str(vault_path))
                try:
                    has_hdr = conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mo2_vault_header'"
                    ).fetchone()
                    if has_hdr is not None:
                        conn.execute(
                            "UPDATE mo2_vault_header SET "
                            "wrapped_dek_work = ?, "
                            "wrapped_dek_personal = ?, "
                            "wrapped_dek_work_escrow = NULL, "
                            "hmac_salt = ?",
                            (os.urandom(60), os.urandom(60), os.urandom(32)),
                        )
                        conn.commit()
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                finally:
                    conn.close()
            except sqlite3.Error:
                pass

        for target in (wal_path, shm_path, vault_path):
            if target.exists():
                _overwrite_and_fsync(target)
                target.unlink(missing_ok=True)

        return True

    # ========================================================================
    # SovereignVaultPort Pool Acquisition, Idle Eviction & Shutdown Zeroing
    # ========================================================================

    def acquire_user_session(
        self,
        tenant_id: str,
        user_id: int,
        write: bool = False,
    ) -> AbstractAsyncContextManager[ActiveVaultSessionHandle]:
        """Acquire a per-user `vault.db` + `:memory:` session (`write=True` serialized per user)."""
        return self._acquire_user_session_cm(tenant_id=tenant_id, user_id=user_id, write=write)

    @asynccontextmanager
    async def _acquire_user_session_cm(
        self,
        *,
        tenant_id: str,
        user_id: int,
        write: bool,
    ) -> AsyncIterator[ActiveVaultSessionHandle]:
        clean_tid = tenant_id.strip()
        coord = (clean_tid, user_id)
        curr_task = asyncio.current_task()
        if curr_task is not None:
            for pool_id, active_tid, active_uid, owner_task, active_handle in _ACTIVE_WRITE_HANDLES.get():
                if (
                    pool_id == id(self)
                    and active_tid == clean_tid
                    and active_uid == user_id
                    and owner_task is curr_task
                ):
                    yield active_handle
                    if write:
                        active_handle.session.flush()
                    return

        now_utc = self._clock.now_utc()

        async with self._pool_lock:
            entry = self._handles.get(coord)
            if entry is not None:
                if (
                    entry.unlocked_keys is not None
                    and entry.unlocked_keys.lease_expires_utc is not None
                    and now_utc >= entry.unlocked_keys.lease_expires_utc
                ):
                    self._handles.pop(coord, None)
                    self._close_and_zero_entry(entry)
                    old_reg = self._registered_keys.pop(coord, None)
                    if old_reg is not None:
                        old_reg.zero()
                    raise PrivacyScopeSealedError("Continuity handover lease has expired.")
                self._handles.move_to_end(coord)
                entry.last_used_utc = now_utc
                entry.active_pins += 1
            else:
                self._evict_lru_if_needed_locked()
                entry = self._open_and_hydrate_entry_locked(clean_tid, user_id, now_utc)
                entry.active_pins = 1
                self._handles[coord] = entry

        try:
            if write:
                async with entry.write_lock:
                    session = entry.session_factory()
                    handle = ActiveVaultSessionHandle(
                        entry=entry,
                        session=session,
                        is_write=True,
                        now_utc=self._clock.now_utc(),
                    )
                    ctx_tok = (
                        _ACTIVE_WRITE_HANDLES.set(
                            (
                                *_ACTIVE_WRITE_HANDLES.get(),
                                (id(self), clean_tid, user_id, curr_task, handle),
                            )
                        )
                        if curr_task is not None
                        else None
                    )
                    try:
                        yield handle
                        session.commit()
                        # Sync staged :memory: index mutations strictly inside write_lock
                        handle.flush_ram_mutations()
                    except BaseException:
                        session.rollback()
                        raise
                    finally:
                        if ctx_tok is not None:
                            _ACTIVE_WRITE_HANDLES.reset(ctx_tok)
                        session.close()
            else:
                session = entry.session_factory()
                handle = ActiveVaultSessionHandle(
                    entry=entry,
                    session=session,
                    is_write=False,
                    now_utc=self._clock.now_utc(),
                )
                try:
                    yield handle
                finally:
                    session.close()
        finally:
            async with self._pool_lock:
                entry.active_pins = max(0, entry.active_pins - 1)
                entry.last_used_utc = self._clock.now_utc()

    async def evict_idle_handles(self, now_utc: datetime) -> int:
        """Evict unpinned handles idle for `>= VaultIdleEvictSeconds` (`1800s`) or expired leases."""
        evicted_count = 0
        async with self._pool_lock:
            stale_coords: list[tuple[str, int]] = []
            for coord, entry in self._handles.items():
                if entry.active_pins > 0:
                    continue
                idle_secs = (now_utc - entry.last_used_utc).total_seconds()
                lease_expired = (
                    entry.unlocked_keys is not None
                    and entry.unlocked_keys.lease_expires_utc is not None
                    and now_utc >= entry.unlocked_keys.lease_expires_utc
                )
                if idle_secs >= self._idle_evict_seconds or lease_expired:
                    stale_coords.append(coord)

            for coord in stale_coords:
                entry = self._handles.pop(coord)
                if (
                    entry.unlocked_keys is not None
                    and entry.unlocked_keys.lease_expires_utc is not None
                    and now_utc >= entry.unlocked_keys.lease_expires_utc
                ):
                    reg = self._registered_keys.pop(coord, None)
                    if reg is not None:
                        reg.zero()
                self._close_and_zero_entry(entry)
                evicted_count += 1

        return evicted_count

    async def evict_handle_if_unpinned(self, tenant_id: str, user_id: int) -> bool:
        """Close & zero `:memory:` handle for `(tenant_id, user_id)` if currently unpinned."""
        coord = (tenant_id.strip(), int(user_id))
        async with self._pool_lock:
            entry = self._handles.get(coord)
            if entry is None or entry.active_pins > 0:
                return False
            self._handles.pop(coord, None)
            self._close_and_zero_entry(entry)
            return True

    async def close_all_and_zero_ram(self) -> None:
        """Zero all RAM vectors & DEK bytearrays, drop `:memory:` SQLite, and close all `vault.db`s."""
        async with self._pool_lock:
            entries = list(self._handles.values())
            self._handles.clear()
            for entry in entries:
                self._close_and_zero_entry(entry)

            regs = list(self._registered_keys.values())
            self._registered_keys.clear()
            for reg in regs:
                reg.zero()

    # ========================================================================
    # Internal Handle Open, `:memory:` Hydration & Zeroing Helpers
    # ========================================================================

    def _evict_lru_if_needed_locked(self) -> None:
        while len(self._handles) >= self._max_handles:
            victim_coord: tuple[str, int] | None = None
            for coord, candidate in self._handles.items():
                if candidate.active_pins == 0:
                    victim_coord = coord
                    break
            if victim_coord is None:
                break
            victim = self._handles.pop(victim_coord)
            self._close_and_zero_entry(victim)

    def _resolve_keys_for_open_locked(
        self,
        tenant_id: str,
        user_id: int,
        vault_path: Path,
        now_utc: datetime,
    ) -> UnlockedVaultKeys | None:
        coord = (tenant_id, user_id)
        reg = self._registered_keys.get(coord)
        if reg is not None:
            keys = reg.unlocked_keys
            if keys.lease_expires_utc is not None and now_utc >= keys.lease_expires_utc:
                self._registered_keys.pop(coord, None)
                reg.zero()
                raise PrivacyScopeSealedError("Continuity handover lease has expired.")
            return keys

        if self._user_salt_resolver is not None and vault_path.is_file():
            salt_bytes = self._user_salt_resolver(tenant_id, user_id)
            return self.unlock_user_vault(
                tenant_id=tenant_id,
                user_id=user_id,
                user_secret_salt_bytes=salt_bytes,
            )
        return None

    def _open_and_hydrate_entry_locked(
        self,
        tenant_id: str,
        user_id: int,
        now_utc: datetime,
    ) -> ActiveVaultEntry:
        vault_path = self.resolve_vault_path(tenant_id, user_id)
        engine = _create_pool_sqlite_engine(vault_path)
        coord = (tenant_id, user_id)
        if coord in self._known_26table_vaults and vault_path.is_file():
            already_provisioned = True
        else:
            with engine.connect() as probe_c:
                cnt_row = probe_c.exec_driver_sql(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name LIKE 'mo2_%'"
                ).fetchone()
                thr_cols = {
                    str(r[1])
                    for r in probe_c.exec_driver_sql(
                        "PRAGMA table_info(mo2_threads);"
                    ).fetchall()
                }
                drf_cols = {
                    str(r[1])
                    for r in probe_c.exec_driver_sql(
                        "PRAGMA table_info(mo2_staged_drafts);"
                    ).fetchall()
                }
                already_provisioned = (
                    cnt_row is not None
                    and int(cnt_row[0]) >= 26
                    and "external_thread_id_enc" in thr_cols
                    and "overlay_meta_enc" in thr_cols
                    and "ai_baseline_body_enc" in drf_cols
                )
            if already_provisioned:
                self._known_26table_vaults.add(coord)
        if not already_provisioned:
            if self._schema_initializer is not None:
                self._schema_initializer(engine)
            with engine.begin() as conn:
                conn.exec_driver_sql(_VAULT_HEADER_DDL)
            self._known_26table_vaults.add(coord)

        unlocked_keys = self._resolve_keys_for_open_locked(
            tenant_id, user_id, vault_path, now_utc
        )
        session_factory = sessionmaker(bind=engine, expire_on_commit=False)
        ram_conn = _open_ram_fts_conn()

        dek_work_buf = (
            bytearray(unlocked_keys.dek_work) if unlocked_keys is not None else bytearray(32)
        )
        dek_personal_buf = (
            bytearray(unlocked_keys.dek_personal)
            if unlocked_keys is not None and unlocked_keys.dek_personal is not None
            else None
        )
        k_hmac_buf = (
            bytearray(unlocked_keys.k_hmac) if unlocked_keys is not None else bytearray(32)
        )

        embedding_matrix = np.zeros((0, 0), dtype=np.float32)
        embedding_ids: list[str] = []
        hydrated_count = 0
        ram_index_obj: Any = None

        if unlocked_keys is not None:
            init_session = session_factory()
            try:
                if self._ram_index_hydrator is not None:
                    ram_index_obj = self._ram_index_hydrator(
                        init_session, ram_conn, unlocked_keys
                    )
                    if hasattr(ram_index_obj, "document_count"):
                        hydrated_count = int(ram_index_obj.document_count)
                    if hasattr(ram_index_obj, "embedding_matrix"):
                        mat = ram_index_obj.embedding_matrix
                        if isinstance(mat, np.ndarray):
                            embedding_matrix = mat
                else:
                    hydrated_count, embedding_matrix, embedding_ids = (
                        self._default_hydrate_ram_index(
                            init_session, ram_conn, unlocked_keys, now_utc
                        )
                    )
            finally:
                init_session.close()

        return ActiveVaultEntry(
            tenant_id=tenant_id,
            user_id=user_id,
            vault_path=vault_path,
            engine=engine,
            session_factory=session_factory,
            ram_fts_conn=ram_conn,
            write_lock=asyncio.Lock(),
            dek_work_buf=dek_work_buf,
            dek_personal_buf=dek_personal_buf,
            k_hmac_buf=k_hmac_buf,
            unlocked_keys=unlocked_keys,
            embedding_matrix=embedding_matrix,
            embedding_item_ids=embedding_ids,
            last_used_utc=now_utc,
            hydrated_count=hydrated_count,
            ram_index_obj=ram_index_obj,
        )

    def _default_hydrate_ram_index(
        self,
        session: Session,
        ram_conn: sqlite3.Connection,
        keys: UnlockedVaultKeys,
        now_utc: datetime,
    ) -> tuple[int, np.ndarray[Any, np.dtype[np.float32]], list[str]]:
        """Hydrate `:memory:` FTS5 + float32 vectors from non-archived rows (`<= 15,000`, `<= 64 MB`)."""
        existing_tables = {
            str(r[0])
            for r in session.execute(
                text("SELECT name FROM sqlite_master WHERE type='table'")
            ).fetchall()
        }
        allow_personal = keys.dek_personal is not None and not keys.is_break_glass_handover
        count = 0
        used_bytes = 0
        vectors: list[np.ndarray[Any, np.dtype[np.float32]]] = []
        vec_ids: list[str] = []
        target_dim: int | None = None

        # 1. Hydrate semantic atoms where memory_tier != 'CONDENSED_ARCHIVE'
        if "mo2_semantic_atoms" in existing_tables and count < MaxRamFtsChunks:
            scope_clause = "" if allow_personal else "AND dek_scope = 'WORK'"
            atom_rows = session.execute(
                text(
                    f"SELECT atom_id, project_id, situation_id, dek_scope, "
                    f"citation_prose_atom_enc, evidence_quote_span_enc "
                    f"FROM mo2_semantic_atoms "
                    f"WHERE memory_tier != :archived {scope_clause} "
                    f"ORDER BY activation_score DESC, valid_from_utc DESC "
                    f"LIMIT :lim"
                ),
                {"archived": MemoryTier.CONDENSED_ARCHIVE.value, "lim": MaxRamFtsChunks},
            ).fetchall()

            for row in atom_rows:
                if count >= MaxRamFtsChunks or used_bytes >= MaxRamIndexBytes:
                    break
                atom_id = str(row[0])
                proj_id = str(row[1]) if row[1] is not None else ""
                sit_id = str(row[2]) if row[2] is not None else ""
                scope = DekScope(str(row[3]))
                title_pt = self._cipher.decrypt_text(
                    str(row[4]),
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_semantic_atoms",
                        row_pk=atom_id,
                        column_name="citation_prose_atom_enc",
                        dek_scope=scope,
                    ),
                    keys,
                    now_utc=now_utc,
                )
                quote_pt = self._cipher.decrypt_text(
                    str(row[5]),
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_semantic_atoms",
                        row_pk=atom_id,
                        column_name="evidence_quote_span_enc",
                        dek_scope=scope,
                    ),
                    keys,
                    now_utc=now_utc,
                )
                est_bytes = len(title_pt.encode("utf-8")) + len(quote_pt.encode("utf-8")) + 128
                if used_bytes + est_bytes > MaxRamIndexBytes:
                    break
                ram_conn.execute(
                    "INSERT INTO ram_fts_index "
                    "(item_id, item_kind, evidence_tier, situation_id, project_id, title_text, body_text, sparse_terms) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        atom_id,
                        "ATOM",
                        EvidenceTier.G1_WRITTEN_THREAD.value,
                        sit_id,
                        proj_id,
                        title_pt,
                        quote_pt,
                        "",
                    ),
                )
                used_bytes += est_bytes
                count += 1

        # 2. Hydrate interaction events linked to non-archived projects
        if "mo2_interaction_events" in existing_tables and count < MaxRamFtsChunks:
            scope_clause = "" if allow_personal else "AND e.dek_scope = 'WORK'"
            proj_join = (
                "LEFT JOIN mo2_projects p ON e.project_id = p.project_id"
                if "mo2_projects" in existing_tables
                else ""
            )
            proj_filter = (
                "AND (p.memory_tier IS NULL OR p.memory_tier != :archived)"
                if "mo2_projects" in existing_tables
                else ""
            )
            remaining = MaxRamFtsChunks - count
            evt_rows = session.execute(
                text(
                    f"SELECT e.event_id, e.project_id, e.situation_id, e.channel, e.dek_scope, "
                    f"e.normalized_text_enc, e.sparse_terms_enc, e.dense_embedding_enc "
                    f"FROM mo2_interaction_events e {proj_join} "
                    f"WHERE 1=1 {proj_filter} {scope_clause} "
                    f"ORDER BY e.occurred_at_utc DESC "
                    f"LIMIT :lim"
                ),
                {"archived": MemoryTier.CONDENSED_ARCHIVE.value, "lim": remaining},
            ).fetchall()

            for row in evt_rows:
                if count >= MaxRamFtsChunks or used_bytes >= MaxRamIndexBytes:
                    break
                evt_id = str(row[0])
                proj_id = str(row[1]) if row[1] is not None else ""
                sit_id = str(row[2]) if row[2] is not None else ""
                channel_str = str(row[3])
                scope = DekScope(str(row[4]))
                norm_pt = self._cipher.decrypt_text(
                    str(row[5]),
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_interaction_events",
                        row_pk=evt_id,
                        column_name="normalized_text_enc",
                        dek_scope=scope,
                    ),
                    keys,
                    now_utc=now_utc,
                )
                sparse_pt = self._cipher.decrypt_text(
                    str(row[6]),
                    AadCoordinates(
                        tenant_id=keys.tenant_id,
                        user_id=keys.user_id,
                        table_name="mo2_interaction_events",
                        row_pk=evt_id,
                        column_name="sparse_terms_enc",
                        dek_scope=scope,
                    ),
                    keys,
                    now_utc=now_utc,
                )
                vec_arr: np.ndarray[Any, np.dtype[np.float32]] | None = None
                if row[7] is not None:
                    raw_vec = self._cipher.decrypt_blob(
                        bytes(row[7]),
                        AadCoordinates(
                            tenant_id=keys.tenant_id,
                            user_id=keys.user_id,
                            table_name="mo2_interaction_events",
                            row_pk=evt_id,
                            column_name="dense_embedding_enc",
                            dek_scope=scope,
                        ),
                        keys,
                        now_utc=now_utc,
                    )
                    if len(raw_vec) >= 4 and len(raw_vec) % 4 == 0:
                        candidate_vec = np.frombuffer(raw_vec, dtype=np.float32).copy()
                        if target_dim is None:
                            target_dim = int(candidate_vec.shape[0])
                        if int(candidate_vec.shape[0]) == target_dim:
                            vec_arr = candidate_vec

                vec_nbytes = int(vec_arr.nbytes) if vec_arr is not None else 0
                est_bytes = (
                    len(norm_pt.encode("utf-8"))
                    + len(sparse_pt.encode("utf-8"))
                    + vec_nbytes
                    + 128
                )
                if used_bytes + est_bytes > MaxRamIndexBytes:
                    break

                ev_tier = (
                    EvidenceTier.G2_CALL_OR_MEETING.value
                    if channel_str in {"VOICE_CALL", "MEETING_AUDIO"}
                    else EvidenceTier.G3_WHATSAPP_OR_ZIP.value
                    if channel_str in {"WHATSAPP", "WHATSAPP_ZIP"}
                    else EvidenceTier.G1_WRITTEN_THREAD.value
                )
                ram_conn.execute(
                    "INSERT INTO ram_fts_index "
                    "(item_id, item_kind, evidence_tier, situation_id, project_id, title_text, body_text, sparse_terms) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (evt_id, "EVENT", ev_tier, sit_id, proj_id, norm_pt[:120], norm_pt, sparse_pt),
                )
                if vec_arr is not None:
                    vectors.append(vec_arr)
                    vec_ids.append(evt_id)
                used_bytes += est_bytes
                count += 1

        ram_conn.commit()
        if vectors:
            matrix = np.vstack(vectors).astype(np.float32, copy=False)
        else:
            matrix = np.zeros((0, 0), dtype=np.float32)
        return count, matrix, vec_ids

    @staticmethod
    def _close_and_zero_entry(entry: ActiveVaultEntry) -> None:
        if entry.is_closed:
            return
        entry.is_closed = True
        entry.unlocked_keys = None

        # 1. Zero NumPy dense float32 arrays
        if entry.embedding_matrix.size > 0:
            entry.embedding_matrix.fill(0.0)
        entry.embedding_item_ids.clear()

        # 2. Zero mutable key bytearrays via memoryview
        zero_bytearray(entry.dek_work_buf)
        zero_bytearray(entry.dek_personal_buf)
        zero_bytearray(entry.k_hmac_buf)

        # 3. Zero attached higher-level RAM index object if present
        if entry.ram_index_obj is not None:
            zero_fn = getattr(entry.ram_index_obj, "zero_and_close", None)
            if callable(zero_fn):
                zero_fn()
            entry.ram_index_obj = None

        # 4. Drop :memory: FTS5 SQLite connection
        _wipe_and_close_ram_fts_conn(entry.ram_fts_conn)

        # 5. Dispose per-user vault.db SQLAlchemy engine
        entry.engine.dispose()


# Spec alias (`STEP_02` § 1 refers to `VaultHandlePool`, `SHARED_03` / Pass 2 to `SovereignVaultPool`)
VaultHandlePool = SovereignVaultPool

__all__ = [
    "ActiveVaultEntry",
    "ActiveVaultSessionHandle",
    "SovereignVaultPool",
    "VaultHandlePool",
    "format_utc_iso",
    "parse_utc_iso",
    "validate_handover_request_step_a",
    "zero_bytearray",
]
