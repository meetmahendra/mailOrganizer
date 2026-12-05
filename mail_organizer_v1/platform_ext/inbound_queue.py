# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Per-user durable `<100ms` idempotent inbound queue & bootstrap watermark gate (`STEP_02` § 2).

Level-1 (`platform_ext`) horizontal service:
- Zero imports from `mail_organizer_v1.storage` or mail domain logic.
- Persists AES-256-GCM AAD-encrypted job payloads inside `mo2_enrichment_queue` (`vault.db`).
- Deduplicates via `idempotency_hmac = blind_hmac(f"{job_kind}:{idempotency_key}", k_hmac)` (`INSERT OR IGNORE`).
- Holds non-`BOOTSTRAP` live delta jobs while `mo2_user_profiles.bootstrap_completed_utc IS NULL`.
- Stamps `lease_expires_utc = now_utc + 90s` (`QueueLeaseSeconds`), retries with exponential backoff
  up to `QueueMaxAttempts = 5` before `DEAD_LETTER`, and reaps stale `RUNNING` leases.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import sqlite3
from typing import Any, Final
import uuid

from sqlalchemy import text
from sqlalchemy.orm import Session

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import (
    DekScope,
    QueueJobKind,
    QueueJobStatus,
    QueueLeaseSeconds,
    QueueMaxAttempts,
)
from mail_organizer_v1.contracts.envelopes import ClaimedQueueJob
from mail_organizer_v1.contracts.ports import SovereignVaultPort
from mail_organizer_v1.contracts.privacy import AadCoordinates, UnlockedVaultKeys
from mail_organizer_v1.platform_ext.vault_pool import (
    SovereignVaultPool,
    format_utc_iso,
    parse_utc_iso,
)

_ENRICHMENT_QUEUE_DDL: Final[tuple[str, ...]] = (
    """
    CREATE TABLE IF NOT EXISTS mo2_enrichment_queue (
        job_id TEXT NOT NULL PRIMARY KEY,
        idempotency_hmac TEXT NOT NULL,
        job_kind TEXT NOT NULL,
        status TEXT NOT NULL,
        priority INTEGER NOT NULL DEFAULT 5,
        attempt_count INTEGER NOT NULL DEFAULT 0,
        next_run_utc TEXT NOT NULL,
        lease_expires_utc TEXT,
        payload_enc TEXT NOT NULL,
        error_code TEXT,
        created_at_utc TEXT NOT NULL,
        CONSTRAINT uq_mo2_queue_idempotency_hmac UNIQUE (idempotency_hmac)
    );
    """.strip(),
    """
    CREATE INDEX IF NOT EXISTS idx_mo2_queue_status_prio_next
    ON mo2_enrichment_queue (status, priority, next_run_utc);
    """.strip(),
    """
    CREATE TABLE IF NOT EXISTS mo2_user_profiles (
        user_id INTEGER NOT NULL PRIMARY KEY,
        current_title_enc TEXT NOT NULL,
        self_aliases_enc TEXT NOT NULL,
        owned_domains_enc TEXT NOT NULL,
        cohort_style_priors_enc TEXT NOT NULL,
        is_solo_operator INTEGER NOT NULL DEFAULT 0,
        initial_history_id TEXT,
        last_history_id TEXT,
        last_wa_inbound_utc TEXT,
        bootstrap_completed_utc TEXT,
        day0_confirmed_utc TEXT
    );
    """.strip(),
)

_MAX_BACKOFF_SECONDS: Final[int] = 300


def _compute_backoff_seconds(attempt_count: int) -> int:
    """Compute deterministic exponential backoff in seconds (`2^attempt`, capped at `300s`)."""
    exponent = max(1, min(attempt_count, 9))
    return min(_MAX_BACKOFF_SECONDS, 1 << exponent)


class DurableInboundQueue:
    """Encrypted idempotent SQLite inbound queue implementing `DurableInboundQueuePort`."""

    def __init__(
        self,
        vault_pool: SovereignVaultPort,
        *,
        clock: ClockPort | None = None,
        lease_seconds: int = QueueLeaseSeconds,
        max_attempts: int = QueueMaxAttempts,
    ) -> None:
        self._vault_pool: SovereignVaultPort = vault_pool
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()
        self._lease_seconds: int = lease_seconds
        self._max_attempts: int = max_attempts
        self._job_owner_map: dict[str, tuple[str, int]] = {}
        self._verified_binds: set[int] = set()

    def _ensure_queue_tables(self, session: Session) -> None:
        bind_key = id(session.get_bind())
        if bind_key in self._verified_binds:
            return
        has_both = session.execute(
            text(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' "
                "AND name IN ('mo2_enrichment_queue', 'mo2_user_profiles')"
            )
        ).scalar()
        if int(has_both or 0) < 2:
            for ddl in _ENRICHMENT_QUEUE_DDL:
                session.execute(text(ddl))
        self._verified_binds.add(bind_key)

    @staticmethod
    def _extract_keys(handle: Any) -> UnlockedVaultKeys:
        keys_obj = getattr(handle, "keys", None)
        if not isinstance(keys_obj, UnlockedVaultKeys):
            raise RuntimeError("VaultSessionHandle did not expose UnlockedVaultKeys.")
        return keys_obj

    async def set_bootstrap_watermark(
        self,
        tenant_id: str,
        user_id: int,
        *,
        initial_history_id: str | None = None,
        bootstrap_completed_utc: datetime | None = None,
        last_history_id: str | None = None,
    ) -> None:
        """Create or update `mo2_user_profiles` bootstrap watermark state for queue gating."""
        clean_tid = tenant_id.strip()
        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session: Session = handle.session
            self._ensure_queue_tables(session)
            keys = self._extract_keys(handle)
            existing = session.execute(
                text("SELECT user_id FROM mo2_user_profiles WHERE user_id = :uid"),
                {"uid": user_id},
            ).fetchone()

            completed_iso = (
                format_utc_iso(bootstrap_completed_utc)
                if bootstrap_completed_utc is not None
                else None
            )
            if existing is None:
                pk_str = str(user_id)
                title_enc = self._vault_pool.encrypt_text(
                    "",
                    AadCoordinates(
                        tenant_id=clean_tid,
                        user_id=user_id,
                        table_name="mo2_user_profiles",
                        row_pk=pk_str,
                        column_name="current_title_enc",
                        dek_scope=DekScope.WORK,
                    ),
                    keys,
                )
                aliases_enc = self._vault_pool.encrypt_text(
                    "[]",
                    AadCoordinates(
                        tenant_id=clean_tid,
                        user_id=user_id,
                        table_name="mo2_user_profiles",
                        row_pk=pk_str,
                        column_name="self_aliases_enc",
                        dek_scope=DekScope.WORK,
                    ),
                    keys,
                )
                domains_enc = self._vault_pool.encrypt_text(
                    "[]",
                    AadCoordinates(
                        tenant_id=clean_tid,
                        user_id=user_id,
                        table_name="mo2_user_profiles",
                        row_pk=pk_str,
                        column_name="owned_domains_enc",
                        dek_scope=DekScope.WORK,
                    ),
                    keys,
                )
                priors_enc = self._vault_pool.encrypt_text(
                    "{}",
                    AadCoordinates(
                        tenant_id=clean_tid,
                        user_id=user_id,
                        table_name="mo2_user_profiles",
                        row_pk=pk_str,
                        column_name="cohort_style_priors_enc",
                        dek_scope=DekScope.WORK,
                    ),
                    keys,
                )
                session.execute(
                    text(
                        """
                        INSERT INTO mo2_user_profiles (
                            user_id, current_title_enc, self_aliases_enc,
                            owned_domains_enc, cohort_style_priors_enc,
                            is_solo_operator, initial_history_id,
                            last_history_id, bootstrap_completed_utc
                        ) VALUES (
                            :uid, :title_enc, :aliases_enc,
                            :domains_enc, :priors_enc,
                            0, :init_hist, :last_hist, :boot_utc
                        )
                        """
                    ),
                    {
                        "uid": user_id,
                        "title_enc": title_enc,
                        "aliases_enc": aliases_enc,
                        "domains_enc": domains_enc,
                        "priors_enc": priors_enc,
                        "init_hist": initial_history_id,
                        "last_hist": last_history_id or initial_history_id,
                        "boot_utc": completed_iso,
                    },
                )
            else:
                session.execute(
                    text(
                        """
                        UPDATE mo2_user_profiles
                        SET initial_history_id = COALESCE(:init_hist, initial_history_id),
                            last_history_id = COALESCE(:last_hist, last_history_id),
                            bootstrap_completed_utc = COALESCE(:boot_utc, bootstrap_completed_utc)
                        WHERE user_id = :uid
                        """
                    ),
                    {
                        "uid": user_id,
                        "init_hist": initial_history_id,
                        "last_hist": last_history_id,
                        "boot_utc": completed_iso,
                    },
                )

    async def enqueue_idempotent(
        self,
        tenant_id: str,
        user_id: int,
        job_kind: QueueJobKind,
        idempotency_key: str,
        payload_json: str,
        priority: int = 5,
    ) -> str:
        """Idempotently enqueue an encrypted inbound job (`INSERT OR IGNORE`, `<100ms`)."""
        clean_tid = tenant_id.strip()
        clean_idem_key = idempotency_key.strip()
        if not clean_idem_key:
            raise ValueError("idempotency_key must not be empty.")

        now_iso = format_utc_iso(self._clock.now_utc())
        candidate_job_id = str(uuid.uuid4())

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session: Session = handle.session
            self._ensure_queue_tables(session)
            keys = self._extract_keys(handle)

            idem_hmac = self._vault_pool.blind_hmac(
                f"{job_kind.value}:{clean_idem_key}",
                keys.k_hmac,
            )
            payload_enc = self._vault_pool.encrypt_text(
                payload_json,
                AadCoordinates(
                    tenant_id=clean_tid,
                    user_id=user_id,
                    table_name="mo2_enrichment_queue",
                    row_pk=candidate_job_id,
                    column_name="payload_enc",
                    dek_scope=DekScope.WORK,
                ),
                keys,
            )

            session.execute(
                text(
                    """
                    INSERT OR IGNORE INTO mo2_enrichment_queue (
                        job_id, idempotency_hmac, job_kind, status,
                        priority, attempt_count, next_run_utc,
                        lease_expires_utc, payload_enc, error_code, created_at_utc
                    ) VALUES (
                        :job_id, :idempotency_hmac, :job_kind, :status,
                        :priority, 0, :next_run_utc,
                        NULL, :payload_enc, NULL, :created_at_utc
                    )
                    """
                ),
                {
                    "job_id": candidate_job_id,
                    "idempotency_hmac": idem_hmac,
                    "job_kind": job_kind.value,
                    "status": QueueJobStatus.PENDING.value,
                    "priority": priority,
                    "next_run_utc": now_iso,
                    "payload_enc": payload_enc,
                    "created_at_utc": now_iso,
                },
            )

            row = session.execute(
                text(
                    "SELECT job_id FROM mo2_enrichment_queue "
                    "WHERE idempotency_hmac = :idempotency_hmac"
                ),
                {"idempotency_hmac": idem_hmac},
            ).fetchone()
            if row is None:
                raise RuntimeError("Failed to retrieve persisted job_id after INSERT OR IGNORE.")
            persisted_job_id = str(row[0])
            self._job_owner_map[persisted_job_id] = (clean_tid, user_id)
            return persisted_job_id

    async def claim_next_batch(
        self,
        tenant_id: str,
        user_id: int,
        limit: int,
        now_utc: datetime,
    ) -> list[ClaimedQueueJob]:
        """Claim up to `limit` runnable jobs, holding live deltas until bootstrap completes."""
        if limit <= 0:
            return []
        clean_tid = tenant_id.strip()
        now_iso = format_utc_iso(now_utc)
        lease_dt = now_utc + timedelta(seconds=self._lease_seconds)
        lease_iso = format_utc_iso(lease_dt)

        async with self._vault_pool.acquire_user_session(
            clean_tid, user_id, write=True
        ) as handle:
            session: Session = handle.session
            self._ensure_queue_tables(session)
            keys = self._extract_keys(handle)

            prof_row = session.execute(
                text(
                    "SELECT bootstrap_completed_utc FROM mo2_user_profiles WHERE user_id = :uid"
                ),
                {"uid": user_id},
            ).fetchone()
            bootstrap_completed = prof_row is not None and prof_row[0] is not None

            kind_filter = (
                "" if bootstrap_completed else "AND job_kind = :bootstrap_kind"
            )
            params: dict[str, Any] = {
                "pending": QueueJobStatus.PENDING.value,
                "retry": QueueJobStatus.RETRY_BACKOFF.value,
                "now_iso": now_iso,
                "limit": limit,
            }
            if not bootstrap_completed:
                params["bootstrap_kind"] = QueueJobKind.BOOTSTRAP.value

            rows = session.execute(
                text(
                    f"""
                    SELECT job_id, idempotency_hmac, job_kind, priority,
                           attempt_count, next_run_utc, payload_enc, created_at_utc
                    FROM mo2_enrichment_queue
                    WHERE status IN (:pending, :retry)
                      AND next_run_utc <= :now_iso
                      {kind_filter}
                    ORDER BY priority ASC, next_run_utc ASC, created_at_utc ASC
                    LIMIT :limit
                    """
                ),
                params,
            ).fetchall()

            claimed: list[ClaimedQueueJob] = []
            for row in rows:
                job_id = str(row[0])
                idem_hmac = str(row[1])
                j_kind = QueueJobKind(str(row[2]))
                prio = int(row[3])
                new_attempt = int(row[4]) + 1
                next_run_dt = parse_utc_iso(str(row[5]))
                payload_enc = str(row[6])
                created_dt = parse_utc_iso(str(row[7]))

                session.execute(
                    text(
                        """
                        UPDATE mo2_enrichment_queue
                        SET status = :running,
                            attempt_count = :attempt_count,
                            lease_expires_utc = :lease_iso
                        WHERE job_id = :job_id
                        """
                    ),
                    {
                        "running": QueueJobStatus.RUNNING.value,
                        "attempt_count": new_attempt,
                        "lease_iso": lease_iso,
                        "job_id": job_id,
                    },
                )

                payload_json = self._vault_pool.decrypt_text(
                    payload_enc,
                    AadCoordinates(
                        tenant_id=clean_tid,
                        user_id=user_id,
                        table_name="mo2_enrichment_queue",
                        row_pk=job_id,
                        column_name="payload_enc",
                        dek_scope=DekScope.WORK,
                    ),
                    keys,
                )
                self._job_owner_map[job_id] = (clean_tid, user_id)
                claimed.append(
                    ClaimedQueueJob(
                        job_id=job_id,
                        tenant_id=clean_tid,
                        user_id=user_id,
                        job_kind=j_kind,
                        status=QueueJobStatus.RUNNING,
                        priority=prio,
                        attempt_count=new_attempt,
                        idempotency_hmac=idem_hmac,
                        payload_json=payload_json,
                        next_run_utc=next_run_dt,
                        lease_expires_utc=lease_dt,
                        created_at_utc=created_dt,
                    )
                )
            return claimed

    async def mark_done(self, job_id: str) -> None:
        """Mark a leased job `DONE` and clear its active lease."""
        coord = self._resolve_job_owner(job_id)
        if coord is None:
            raise KeyError(f"Unknown queue job_id: {job_id}")
        tenant_id, user_id = coord
        async with self._vault_pool.acquire_user_session(
            tenant_id, user_id, write=True
        ) as handle:
            session: Session = handle.session
            session.execute(
                text(
                    """
                    UPDATE mo2_enrichment_queue
                    SET status = :done,
                        lease_expires_utc = NULL,
                        error_code = NULL
                    WHERE job_id = :job_id
                      AND status = :running
                    """
                ),
                {
                    "done": QueueJobStatus.DONE.value,
                    "job_id": job_id,
                    "running": QueueJobStatus.RUNNING.value,
                },
            )

    async def mark_failed_or_retry(
        self,
        job_id: str,
        error_code: str,
        now_utc: datetime,
    ) -> QueueJobStatus:
        """Transition failed job to `RETRY_BACKOFF` (`< 5` attempts) or `DEAD_LETTER` (`>= 5`)."""
        coord = self._resolve_job_owner(job_id)
        if coord is None:
            raise KeyError(f"Unknown queue job_id: {job_id}")
        tenant_id, user_id = coord
        clean_err = error_code.strip() or "UNKNOWN_ERROR"

        async with self._vault_pool.acquire_user_session(
            tenant_id, user_id, write=True
        ) as handle:
            session: Session = handle.session
            row = session.execute(
                text(
                    "SELECT attempt_count FROM mo2_enrichment_queue WHERE job_id = :job_id"
                ),
                {"job_id": job_id},
            ).fetchone()
            if row is None:
                raise KeyError(f"Queue job_id not found in vault: {job_id}")

            attempts = max(1, int(row[0]))
            if attempts >= self._max_attempts:
                target_status = QueueJobStatus.DEAD_LETTER
                session.execute(
                    text(
                        """
                        UPDATE mo2_enrichment_queue
                        SET status = :status,
                            attempt_count = :attempts,
                            lease_expires_utc = NULL,
                            error_code = :error_code
                        WHERE job_id = :job_id
                          AND status = :running
                        """
                    ),
                    {
                        "status": target_status.value,
                        "attempts": attempts,
                        "error_code": clean_err,
                        "job_id": job_id,
                        "running": QueueJobStatus.RUNNING.value,
                    },
                )
                return target_status

            backoff_secs = _compute_backoff_seconds(attempts)
            next_run_iso = format_utc_iso(now_utc + timedelta(seconds=backoff_secs))
            target_status = QueueJobStatus.RETRY_BACKOFF
            session.execute(
                text(
                    """
                    UPDATE mo2_enrichment_queue
                    SET status = :status,
                        attempt_count = :attempts,
                        next_run_utc = :next_run_utc,
                        lease_expires_utc = NULL,
                        error_code = :error_code
                    WHERE job_id = :job_id
                      AND status = :running
                    """
                ),
                {
                    "status": target_status.value,
                    "attempts": attempts,
                    "next_run_utc": next_run_iso,
                    "error_code": clean_err,
                    "job_id": job_id,
                    "running": QueueJobStatus.RUNNING.value,
                },
            )
            return target_status

    async def reap_expired_leases(self, now_utc: datetime) -> int:
        """Reclaim stale `RUNNING` jobs across known user vaults (`RETRY_BACKOFF` or `DEAD_LETTER`)."""
        now_iso = format_utc_iso(now_utc)
        reclaimed = 0
        for tenant_id, user_id in self._iter_known_vault_coords():
            if not self._vault_has_expired_running_jobs(tenant_id, user_id, now_iso):
                continue
            reclaimed += await self._reap_single_vault(tenant_id, user_id, now_utc, now_iso)
        return reclaimed

    async def get_job_status(
        self,
        tenant_id: str,
        user_id: int,
        job_id: str,
    ) -> tuple[QueueJobStatus, int, str | None] | None:
        """Inspect `(status, attempt_count, error_code)` for `job_id`."""
        async with self._vault_pool.acquire_user_session(
            tenant_id.strip(), user_id, write=False
        ) as handle:
            session: Session = handle.session
            row = session.execute(
                text(
                    "SELECT status, attempt_count, error_code "
                    "FROM mo2_enrichment_queue WHERE job_id = :job_id"
                ),
                {"job_id": job_id},
            ).fetchone()
            if row is None:
                return None
            return (
                QueueJobStatus(str(row[0])),
                int(row[1]),
                str(row[2]) if row[2] is not None else None,
            )

    # ========================================================================
    # Internal Vault Discovery & Stale-Lease Recovery Helpers
    # ========================================================================

    def _iter_known_vault_coords(self) -> list[tuple[str, int]]:
        coords: dict[tuple[str, int], None] = {}
        for owner in self._job_owner_map.values():
            coords[owner] = None
        if isinstance(self._vault_pool, SovereignVaultPool):
            for known in self._vault_pool.list_known_vault_coords():
                coords[known] = None
        return list(coords.keys())

    def _resolve_job_owner(self, job_id: str) -> tuple[str, int] | None:
        cached = self._job_owner_map.get(job_id)
        if cached is not None:
            return cached
        if isinstance(self._vault_pool, SovereignVaultPool):
            for tenant_id, user_id in self._vault_pool.list_known_vault_coords():
                vault_path = self._vault_pool.resolve_vault_path(tenant_id, user_id)
                if not vault_path.is_file():
                    continue
                conn = sqlite3.connect(str(vault_path))
                try:
                    has_q = conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mo2_enrichment_queue'"
                    ).fetchone()
                    if has_q is None:
                        continue
                    found = conn.execute(
                        "SELECT 1 FROM mo2_enrichment_queue WHERE job_id = ?",
                        (job_id,),
                    ).fetchone()
                    if found is not None:
                        coord = (tenant_id, user_id)
                        self._job_owner_map[job_id] = coord
                        return coord
                finally:
                    conn.close()
        return None

    def _vault_has_expired_running_jobs(
        self,
        tenant_id: str,
        user_id: int,
        now_iso: str,
    ) -> bool:
        if isinstance(self._vault_pool, SovereignVaultPool):
            vault_path = self._vault_pool.resolve_vault_path(tenant_id, user_id)
            if not vault_path.is_file():
                return False
            conn = sqlite3.connect(str(vault_path))
            try:
                has_q = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mo2_enrichment_queue'"
                ).fetchone()
                if has_q is None:
                    return False
                row = conn.execute(
                    "SELECT 1 FROM mo2_enrichment_queue "
                    "WHERE status = ? AND lease_expires_utc IS NOT NULL AND lease_expires_utc <= ? "
                    "LIMIT 1",
                    (QueueJobStatus.RUNNING.value, now_iso),
                ).fetchone()
                return row is not None
            finally:
                conn.close()
        return True

    async def _reap_single_vault(
        self,
        tenant_id: str,
        user_id: int,
        now_utc: datetime,
        now_iso: str,
    ) -> int:
        # If vault is unlocked in pool, update via serialized write session; otherwise direct SQLite
        # status update works without needing DEKs because status/attempt_count/next_run_utc are metadata!
        if (
            isinstance(self._vault_pool, SovereignVaultPool)
            and self._vault_pool.get_registered_keys(tenant_id, user_id) is None
        ):
            async with self._vault_pool._pool_lock:
                vault_path = self._vault_pool.resolve_vault_path(tenant_id, user_id)
                conn = sqlite3.connect(str(vault_path), timeout=5.0)
                try:
                    rows = conn.execute(
                        "SELECT job_id, attempt_count FROM mo2_enrichment_queue "
                        "WHERE status = ? AND lease_expires_utc IS NOT NULL AND lease_expires_utc <= ?",
                        (QueueJobStatus.RUNNING.value, now_iso),
                    ).fetchall()
                    for r_job_id, r_attempts in rows:
                        attempts = max(1, int(r_attempts))
                        if attempts >= self._max_attempts:
                            conn.execute(
                                "UPDATE mo2_enrichment_queue "
                                "SET status = ?, lease_expires_utc = NULL, "
                                "error_code = COALESCE(error_code, 'LEASE_EXPIRED') "
                                "WHERE job_id = ? AND status = ?",
                                (
                                    QueueJobStatus.DEAD_LETTER.value,
                                    str(r_job_id),
                                    QueueJobStatus.RUNNING.value,
                                ),
                            )
                        else:
                            next_iso = format_utc_iso(
                                now_utc + timedelta(seconds=_compute_backoff_seconds(attempts))
                            )
                            conn.execute(
                                "UPDATE mo2_enrichment_queue "
                                "SET status = ?, next_run_utc = ?, lease_expires_utc = NULL, "
                                "error_code = COALESCE(error_code, 'LEASE_EXPIRED') "
                                "WHERE job_id = ? AND status = ?",
                                (
                                    QueueJobStatus.RETRY_BACKOFF.value,
                                    next_iso,
                                    str(r_job_id),
                                    QueueJobStatus.RUNNING.value,
                                ),
                            )
                    conn.commit()
                    return len(rows)
                finally:
                    conn.close()

        async with self._vault_pool.acquire_user_session(
            tenant_id, user_id, write=True
        ) as handle:
            session: Session = handle.session
            sa_rows = session.execute(
                text(
                    """
                    SELECT job_id, attempt_count
                    FROM mo2_enrichment_queue
                    WHERE status = :running
                      AND lease_expires_utc IS NOT NULL
                      AND lease_expires_utc <= :now_iso
                    """
                ),
                {"running": QueueJobStatus.RUNNING.value, "now_iso": now_iso},
            ).fetchall()

            for row in sa_rows:
                j_id = str(row[0])
                attempts = max(1, int(row[1]))
                if attempts >= self._max_attempts:
                    session.execute(
                        text(
                            """
                            UPDATE mo2_enrichment_queue
                            SET status = :dlq,
                                lease_expires_utc = NULL,
                                error_code = COALESCE(error_code, 'LEASE_EXPIRED')
                            WHERE job_id = :job_id
                            """
                        ),
                        {"dlq": QueueJobStatus.DEAD_LETTER.value, "job_id": j_id},
                    )
                else:
                    next_iso = format_utc_iso(
                        now_utc + timedelta(seconds=_compute_backoff_seconds(attempts))
                    )
                    session.execute(
                        text(
                            """
                            UPDATE mo2_enrichment_queue
                            SET status = :retry,
                                next_run_utc = :next_iso,
                                lease_expires_utc = NULL,
                                error_code = COALESCE(error_code, 'LEASE_EXPIRED')
                            WHERE job_id = :job_id
                            """
                        ),
                        {
                            "retry": QueueJobStatus.RETRY_BACKOFF.value,
                            "next_iso": next_iso,
                            "job_id": j_id,
                        },
                    )
            return len(sa_rows)


__all__ = ["DurableInboundQueue"]
