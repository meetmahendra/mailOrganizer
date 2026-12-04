# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Idempotent schema provisioning, SQLite PRAGMAs, `:memory:` FTS5 bootstrap & crypto-shredding (`STEP_01` §§ 1 & 5)."""

from __future__ import annotations

import os
from pathlib import Path
import sqlite3
from typing import Any, Final

from sqlalchemy import Connection, Engine, create_engine, event, inspect, text

from mail_organizer_v1.storage.tenant_models import (
    EXPECTED_TENANT_SHARED_TABLES,
    TenantSharedBase,
)
from mail_organizer_v1.storage.vault_models import (
    EXPECTED_USER_VAULT_TABLES,
    RAM_FTS5_DDL,
    RAM_FTS5_TABLE_NAME,
    UserVaultBase,
)

CURRENT_VAULT_SCHEMA_VERSION: Final[int] = 1

VAULT_PRAGMA_STATEMENTS: Final[tuple[str, ...]] = (
    "PRAGMA journal_mode = WAL;",
    "PRAGMA synchronous = NORMAL;",
    "PRAGMA foreign_keys = ON;",
    "PRAGMA busy_timeout = 5000;",
    "PRAGMA temp_store = MEMORY;",
)


def apply_vault_pragmas(conn: sqlite3.Connection | Connection) -> dict[str, Any]:
    """Execute all mandatory `STEP_01` § 1.2 SQLite PRAGMAs and return active values."""
    if isinstance(conn, sqlite3.Connection):
        for stmt in VAULT_PRAGMA_STATEMENTS:
            conn.execute(stmt)
    else:
        for stmt in VAULT_PRAGMA_STATEMENTS:
            conn.exec_driver_sql(stmt)
    return inspect_sqlite_pragmas(conn)


def inspect_sqlite_pragmas(conn: sqlite3.Connection | Connection) -> dict[str, Any]:
    """Read current SQLite PRAGMA settings from a raw `sqlite3.Connection` or SQLAlchemy `Connection`."""
    pragma_names = ("journal_mode", "synchronous", "foreign_keys", "busy_timeout", "temp_store")
    result: dict[str, Any] = {}
    if isinstance(conn, sqlite3.Connection):
        for name in pragma_names:
            row = conn.execute(f"PRAGMA {name};").fetchone()
            result[name] = row[0] if row is not None else None
    else:
        for name in pragma_names:
            row = conn.exec_driver_sql(f"PRAGMA {name};").fetchone()
            result[name] = row[0] if row is not None else None
    return result


def create_vault_sqlite_engine(vault_path: Path | str) -> Engine:
    """Create a per-user SQLite SQLAlchemy `Engine` that enforces `STEP_01` PRAGMAs on every connect."""
    resolved_str = str(vault_path)
    if resolved_str != ":memory:":
        path_obj = Path(resolved_str)
        path_obj.parent.mkdir(parents=True, exist_ok=True)
        url = f"sqlite:///{path_obj.as_posix()}"
    else:
        url = "sqlite:///:memory:"

    engine = create_engine(url, future=True)

    @event.listens_for(engine, "connect")
    def _on_connect(dbapi_connection: Any, _connection_record: Any) -> None:
        cursor = dbapi_connection.cursor()
        try:
            for stmt in VAULT_PRAGMA_STATEMENTS:
                cursor.execute(stmt)
        finally:
            cursor.close()

    return engine


# ============================================================================
# Shared Plane B1 Schema Provisioning & Inspection
# ============================================================================


def ensure_tenant_shared_schema(bind: Engine | Connection) -> set[str]:
    """Idempotently provision all 6 shared Plane B1 tables (`TenantSharedBase`)."""
    TenantSharedBase.metadata.create_all(bind=bind, checkfirst=True)
    return inspect_tenant_shared_tables(bind)


def inspect_tenant_shared_tables(bind: Engine | Connection) -> set[str]:
    """Return the set of `mo2_tenant_*` tables present on `bind`."""
    all_tables = set(inspect(bind).get_table_names())
    return {t for t in all_tables if t.startswith("mo2_tenant_")}


# ============================================================================
# Per-User Plane B2 Vault Schema Provisioning & Versioning
# ============================================================================


def _create_vault_tables_on_sqlite_conn(raw_conn: sqlite3.Connection) -> None:
    """Compile and execute idempotent `UserVaultBase` DDL onto a raw `sqlite3.Connection`."""
    mem_engine = create_engine("sqlite:///:memory:", future=True)
    try:
        UserVaultBase.metadata.create_all(bind=mem_engine)
        with mem_engine.connect() as sa_conn:
            ddl_rows = sa_conn.exec_driver_sql(
                "SELECT type, sql FROM sqlite_master "
                "WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' "
                "ORDER BY CASE type WHEN 'table' THEN 0 ELSE 1 END"
            ).fetchall()
        for obj_type, ddl_sql in ddl_rows:
            sql_text = str(ddl_sql)
            if obj_type == "table" and sql_text.upper().startswith("CREATE TABLE "):
                sql_text = "CREATE TABLE IF NOT EXISTS " + sql_text[len("CREATE TABLE ") :]
            elif obj_type == "index" and sql_text.upper().startswith("CREATE UNIQUE INDEX "):
                sql_text = (
                    "CREATE UNIQUE INDEX IF NOT EXISTS "
                    + sql_text[len("CREATE UNIQUE INDEX ") :]
                )
            elif obj_type == "index" and sql_text.upper().startswith("CREATE INDEX "):
                sql_text = "CREATE INDEX IF NOT EXISTS " + sql_text[len("CREATE INDEX ") :]
            raw_conn.execute(sql_text)
        raw_conn.commit()
    finally:
        mem_engine.dispose()


def get_vault_schema_version(conn: sqlite3.Connection | Engine | Connection) -> int:
    """Return current `PRAGMA user_version` (or `mo2_vault_header.schema_version` if higher)."""
    if isinstance(conn, Engine):
        with conn.connect() as sa_conn:
            return get_vault_schema_version(sa_conn)
    if isinstance(conn, sqlite3.Connection):
        row = conn.execute("PRAGMA user_version;").fetchone()
        user_ver = int(row[0]) if row is not None else 0
        hdr_exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mo2_vault_header'"
        ).fetchone()
        if hdr_exists is not None:
            hdr_row = conn.execute(
                "SELECT schema_version FROM mo2_vault_header WHERE singleton_id = 1"
            ).fetchone()
            if hdr_row is not None:
                return max(user_ver, int(hdr_row[0]))
        return user_ver

    row = conn.exec_driver_sql("PRAGMA user_version;").fetchone()
    user_ver = int(row[0]) if row is not None else 0
    hdr_exists = conn.exec_driver_sql(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mo2_vault_header'"
    ).fetchone()
    if hdr_exists is not None:
        hdr_row = conn.exec_driver_sql(
            "SELECT schema_version FROM mo2_vault_header WHERE singleton_id = 1"
        ).fetchone()
        if hdr_row is not None:
            return max(user_ver, int(hdr_row[0]))
    return user_ver


def inspect_vault_tables(conn: sqlite3.Connection | Engine | Connection) -> set[str]:
    """Return all user tables present in `vault.db` (excluding `sqlite_*` internal tables)."""
    if isinstance(conn, Engine):
        with conn.connect() as sa_conn:
            return inspect_vault_tables(sa_conn)
    if isinstance(conn, sqlite3.Connection):
        sqlite_rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()
        return {str(r[0]) for r in sqlite_rows}
    sa_rows = conn.exec_driver_sql(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    ).fetchall()
    return {str(r[0]) for r in sa_rows}


_CACHED_EMPTY_VAULT_DDL_BYTES: bytes | None = None


def get_empty_vault_template_bytes() -> bytes:
    """Return cached 0-row SQLite DDL skeleton containing all 26 `UserVaultBase` tables (`< 1ms` clone)."""
    global _CACHED_EMPTY_VAULT_DDL_BYTES
    if _CACHED_EMPTY_VAULT_DDL_BYTES is not None:
        return _CACHED_EMPTY_VAULT_DDL_BYTES

    raw_mem = sqlite3.connect(":memory:")
    try:
        _create_vault_tables_on_sqlite_conn(raw_mem)
        raw_mem.execute(f"PRAGMA user_version = {CURRENT_VAULT_SCHEMA_VERSION};")
        raw_mem.commit()
        _CACHED_EMPTY_VAULT_DDL_BYTES = raw_mem.serialize()
        return _CACHED_EMPTY_VAULT_DDL_BYTES
    finally:
        raw_mem.close()


_ADDITIVE_VAULT_COLUMN_MIGRATIONS: Final[tuple[tuple[str, str, str], ...]] = (
    ("mo2_threads", "external_thread_id_enc", "TEXT"),
    ("mo2_threads", "overlay_meta_enc", "TEXT"),
    ("mo2_staged_drafts", "ai_baseline_body_enc", "TEXT"),
)


def _apply_additive_vault_columns(conn: sqlite3.Connection | Connection) -> None:
    """Idempotently backfill additive nullable encrypted columns onto existing `vault.db` files."""
    existing_tables = inspect_vault_tables(conn)
    for table_name, col_name, col_ddl in _ADDITIVE_VAULT_COLUMN_MIGRATIONS:
        if table_name not in existing_tables:
            continue
        if isinstance(conn, sqlite3.Connection):
            sqlite_cols = conn.execute(f"PRAGMA table_info({table_name});").fetchall()
            present = {str(r[1]) for r in sqlite_cols}
            if col_name not in present:
                conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_ddl};")
        else:
            sa_cols = conn.exec_driver_sql(f"PRAGMA table_info({table_name});").fetchall()
            present = {str(r[1]) for r in sa_cols}
            if col_name not in present:
                conn.exec_driver_sql(
                    f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_ddl};"
                )


def ensure_vault_schema(
    conn: sqlite3.Connection | Engine | Connection | Path | str,
    target_version: int = CURRENT_VAULT_SCHEMA_VERSION,
) -> int:
    """Idempotently provision all 26 per-user vault tables + PRAGMAs (`STEP_01` § 5.2).

    Strictly guarantees `ram_fts_index` is NEVER created on disk `vault.db`.
    """
    if target_version < 1 or target_version > CURRENT_VAULT_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported target_version={target_version}; max supported is {CURRENT_VAULT_SCHEMA_VERSION}."
        )

    if isinstance(conn, (Path, str)):
        engine = create_vault_sqlite_engine(conn)
        try:
            return ensure_vault_schema(engine, target_version=target_version)
        finally:
            engine.dispose()

    if isinstance(conn, Engine):
        with conn.connect() as probe_conn:
            existing_tables = inspect_vault_tables(probe_conn)
        if not (EXPECTED_USER_VAULT_TABLES <= existing_tables):
            UserVaultBase.metadata.create_all(bind=conn, checkfirst=True)
        with conn.begin() as sa_conn:
            apply_vault_pragmas(sa_conn)
            _apply_additive_vault_columns(sa_conn)
            sa_conn.exec_driver_sql(f"PRAGMA user_version = {target_version};")
            sa_conn.execute(
                text(
                    "UPDATE mo2_vault_header SET schema_version = :ver "
                    "WHERE singleton_id = 1 AND schema_version < :ver"
                ),
                {"ver": target_version},
            )
            created = inspect_vault_tables(sa_conn)
            if RAM_FTS5_TABLE_NAME in created:
                raise RuntimeError("Security violation: ram_fts_index must never exist in vault.db.")
        return target_version

    if isinstance(conn, sqlite3.Connection):
        apply_vault_pragmas(conn)
        _create_vault_tables_on_sqlite_conn(conn)
        _apply_additive_vault_columns(conn)
        conn.execute(f"PRAGMA user_version = {target_version};")
        conn.execute(
            "UPDATE mo2_vault_header SET schema_version = ? "
            "WHERE singleton_id = 1 AND schema_version < ?",
            (target_version, target_version),
        )
        conn.commit()
        created = inspect_vault_tables(conn)
        if RAM_FTS5_TABLE_NAME in created:
            raise RuntimeError("Security violation: ram_fts_index must never exist in vault.db.")
        return target_version

    apply_vault_pragmas(conn)
    UserVaultBase.metadata.create_all(bind=conn, checkfirst=True)
    _apply_additive_vault_columns(conn)
    conn.exec_driver_sql(f"PRAGMA user_version = {target_version};")
    conn.execute(
        text(
            "UPDATE mo2_vault_header SET schema_version = :ver "
            "WHERE singleton_id = 1 AND schema_version < :ver"
        ),
        {"ver": target_version},
    )
    created = inspect_vault_tables(conn)
    if RAM_FTS5_TABLE_NAME in created:
        raise RuntimeError("Security violation: ram_fts_index must never exist in vault.db.")
    return target_version


class VaultMigrationRunner:
    """Object-oriented runner managing per-user `vault.db` DDL, PRAGMAs & RAM FTS5 bootstrap."""

    def __init__(self, target_version: int = CURRENT_VAULT_SCHEMA_VERSION) -> None:
        self.target_version: int = target_version

    def ensure_schema(
        self,
        conn: sqlite3.Connection | Engine | Connection | Path | str,
    ) -> int:
        return ensure_vault_schema(conn, target_version=self.target_version)

    def create_ram_fts(self) -> sqlite3.Connection:
        return create_ram_fts_connection()

    def verify_vault_tables(
        self,
        conn: sqlite3.Connection | Engine | Connection,
    ) -> bool:
        tables = inspect_vault_tables(conn)
        return EXPECTED_USER_VAULT_TABLES.issubset(tables) and RAM_FTS5_TABLE_NAME not in tables


# ============================================================================
# Volatile `:memory:` FTS5 Bootstrap (`STEP_01` § 5.1)
# ============================================================================


def bootstrap_ram_fts_index(ram_conn: sqlite3.Connection) -> None:
    """Provision the volatile `ram_fts_index` FTS5 virtual table on an in-memory SQLite connection."""
    db_list = ram_conn.execute("PRAGMA database_list;").fetchall()
    for _seq, name, file_path in db_list:
        if name == "main" and file_path:
            raise ValueError(
                "ram_fts_index MUST ONLY be created on a ':memory:' SQLite connection, never on disk."
            )
    ram_conn.execute("PRAGMA temp_store = MEMORY;")
    ram_conn.execute(RAM_FTS5_DDL)
    ram_conn.commit()


def create_ram_fts_connection() -> sqlite3.Connection:
    """Open a fresh `:memory:` SQLite connection with `ram_fts_index` FTS5 initialized."""
    ram_conn = sqlite3.connect(":memory:")
    bootstrap_ram_fts_index(ram_conn)
    return ram_conn


def close_and_wipe_ram_fts(ram_conn: sqlite3.Connection) -> None:
    """Delete all rows from `ram_fts_index`, vacuum RAM pages, and close the connection."""
    try:
        exists = ram_conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (RAM_FTS5_TABLE_NAME,),
        ).fetchone()
        if exists is not None:
            ram_conn.execute(f"DELETE FROM {RAM_FTS5_TABLE_NAME};")
            ram_conn.commit()
            ram_conn.execute("VACUUM;")
    finally:
        ram_conn.close()


# ============================================================================
# Crypto-Shredding & Vault File Destruction (`STEP_01` § 5.2)
# ============================================================================


def _overwrite_and_fsync_file(target: Path) -> None:
    """Overwrite every byte of `target` with CSPRNG bytes and flush via `os.fsync`."""
    if not target.exists() or not target.is_file():
        return
    size = target.stat().st_size
    overwrite_len = max(size, 4096)
    with target.open("r+b") as handle:
        handle.seek(0)
        remaining = overwrite_len
        chunk_size = 65_536
        while remaining > 0:
            step = min(remaining, chunk_size)
            handle.write(os.urandom(step))
            remaining -= step
        handle.flush()
        os.fsync(handle.fileno())


def crypto_shred_and_delete_vault(vault_path: Path | str) -> bool:
    """Crypto-shred `mo2_vault_header` + fsync random overwrite and unlink `vault.db`/`-wal`/`-shm`."""
    main_path = Path(vault_path)
    wal_path = Path(f"{main_path}-wal")
    shm_path = Path(f"{main_path}-shm")

    any_existed = main_path.exists() or wal_path.exists() or shm_path.exists()
    if not any_existed:
        return False

    if main_path.exists() and main_path.is_file():
        try:
            conn = sqlite3.connect(str(main_path))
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
            # Proceed directly to raw byte-level CSPRNG fsync overwrite even if DB is corrupted
            pass

    for candidate in (wal_path, shm_path, main_path):
        if candidate.exists():
            _overwrite_and_fsync_file(candidate)
            candidate.unlink(missing_ok=True)

    return True


__all__ = [
    "CURRENT_VAULT_SCHEMA_VERSION",
    "VAULT_PRAGMA_STATEMENTS",
    "EXPECTED_TENANT_SHARED_TABLES",
    "EXPECTED_USER_VAULT_TABLES",
    "RAM_FTS5_TABLE_NAME",
    "RAM_FTS5_DDL",
    "apply_vault_pragmas",
    "inspect_sqlite_pragmas",
    "create_vault_sqlite_engine",
    "ensure_tenant_shared_schema",
    "inspect_tenant_shared_tables",
    "get_vault_schema_version",
    "inspect_vault_tables",
    "ensure_vault_schema",
    "VaultMigrationRunner",
    "bootstrap_ram_fts_index",
    "create_ram_fts_connection",
    "close_and_wipe_ram_fts",
    "crypto_shred_and_delete_vault",
]
