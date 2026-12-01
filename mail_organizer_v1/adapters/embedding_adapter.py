# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Gateway & Local Feature-Hash `256d` Embedding Adapter (`STEP_03A` § 6 — Implements `EmbeddingPort`).

Wraps `platform_ext.media_and_embedding_bridge.MediaAndEmbeddingBridge`:
- Configurable batching (`batch_size=32`).
- Strict `256d` `np.float32` L2 unit vector output (`||v||_2 == 1.0`).
- Clock-driven circuit breaker (`0` `datetime.now()` calls) with non-blocking degraded fallback
  to deterministic `256d` token + 5-gram feature-hashed unit vectors (`0` vendor SDK imports).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Final

import numpy as np
from numpy.typing import NDArray

from mail_organizer_v1.contracts.clock import ClockPort, SystemUtcClock
from mail_organizer_v1.contracts.enums import SovereigntyMode
from mail_organizer_v1.contracts.errors import ConnectorCircuitOpenError
from mail_organizer_v1.contracts.ports import EmbeddingPort
from mail_organizer_v1.platform_ext.media_and_embedding_bridge import (
    EMBEDDING_DIM_256,
    MediaAndEmbeddingBridge,
    deterministic_feature_hash_256d,
)

DEFAULT_EMBEDDING_BATCH_SIZE: Final[int] = 32
DEFAULT_CB_FAILURE_THRESHOLD: Final[int] = 3
DEFAULT_CB_RECOVERY_SECONDS: Final[float] = 60.0


class GatewayEmbeddingAdapter:
    """`256d` L2-normalized embedding adapter with batching, circuit breaker & `0`-SDK fallback."""

    def __init__(
        self,
        bridge: MediaAndEmbeddingBridge | None = None,
        *,
        tenant_id: str = "default_tenant",
        sovereignty_mode: SovereigntyMode = SovereigntyMode.PLATFORM_MANAGED,
        batch_size: int = DEFAULT_EMBEDDING_BATCH_SIZE,
        failure_threshold: int = DEFAULT_CB_FAILURE_THRESHOLD,
        recovery_timeout_seconds: float = DEFAULT_CB_RECOVERY_SECONDS,
        clock: ClockPort | None = None,
    ) -> None:
        self._bridge = (
            bridge
            if bridge is not None
            else MediaAndEmbeddingBridge(sovereignty_mode=sovereignty_mode)
        )
        self._tenant_id = tenant_id
        self._sovereignty_mode = sovereignty_mode
        self._batch_size = max(1, batch_size)
        self._failure_threshold = max(1, failure_threshold)
        self._recovery_timeout = timedelta(seconds=max(1.0, recovery_timeout_seconds))
        self._clock: ClockPort = clock if clock is not None else SystemUtcClock()

        self._consecutive_failures: int = 0
        self._circuit_open_until_utc: datetime | None = None

    @property
    def is_circuit_open(self) -> bool:
        if self._circuit_open_until_utc is None:
            return False
        if self._clock.now_utc() >= self._circuit_open_until_utc:
            return False
        return True

    def check_circuit_open(self) -> bool:
        """Evaluate live circuit-breaker state against `ClockPort.now_utc()`."""
        return self.is_circuit_open

    def embed_single_local_fallback(self, text: str) -> list[float]:
        """Compute deterministic `256d` L2-normalized feature-hash vector locally (`0` I/O)."""
        arr = deterministic_feature_hash_256d(text, dim=EMBEDDING_DIM_256)
        return [float(x) for x in arr.tolist()]

    async def _embed_arrays(
        self,
        texts: Sequence[str],
        *,
        tenant_id: str | None = None,
        sovereignty_mode: SovereigntyMode | None = None,
    ) -> list[NDArray[np.float32]]:
        if not texts:
            return []

        eff_tid = tenant_id if tenant_id is not None else self._tenant_id
        eff_mode = sovereignty_mode if sovereignty_mode is not None else self._sovereignty_mode

        if eff_mode == SovereigntyMode.LOCAL_AIRGAPPED:
            return [deterministic_feature_hash_256d(t, dim=EMBEDDING_DIM_256) for t in texts]

        collected: list[NDArray[np.float32]] = []
        for offset in range(0, len(texts), self._batch_size):
            batch = texts[offset : offset + self._batch_size]
            if self.is_circuit_open:
                collected.extend(
                    deterministic_feature_hash_256d(t, dim=EMBEDDING_DIM_256) for t in batch
                )
                continue

            try:
                batch_vecs = await self._bridge.embed_texts(
                    batch,
                    tenant_id=eff_tid,
                    sovereignty_mode=eff_mode,
                    raise_on_http_error=True,
                )
                self._consecutive_failures = 0
                self._circuit_open_until_utc = None
                collected.extend(batch_vecs)
            except PermissionError:
                # Fail-closed on CUSTOMER_BYOK missing-key security violation
                raise
            except (ConnectorCircuitOpenError, Exception):
                self._consecutive_failures += 1
                if self._consecutive_failures >= self._failure_threshold:
                    self._circuit_open_until_utc = (
                        self._clock.now_utc() + self._recovery_timeout
                    )
                collected.extend(
                    deterministic_feature_hash_256d(t, dim=EMBEDDING_DIM_256) for t in batch
                )

        return collected

    async def embed_texts(
        self,
        texts: list[str],
        *,
        tenant_id: str | None = None,
        sovereignty_mode: SovereigntyMode | None = None,
    ) -> list[list[float]]:
        """`EmbeddingPort` implementation returning `256d` L2-normalized float lists."""
        arrays = await self._embed_arrays(
            texts,
            tenant_id=tenant_id,
            sovereignty_mode=sovereignty_mode,
        )
        return [[float(x) for x in arr.tolist()] for arr in arrays]

    async def embed_texts_as_bytes(
        self,
        texts: Sequence[str],
        *,
        tenant_id: str | None = None,
        sovereignty_mode: SovereigntyMode | None = None,
    ) -> list[bytes]:
        """Return `256d` L2-normalized `np.float32` raw byte buffers (`1,024` bytes each)."""
        arrays = await self._embed_arrays(
            texts,
            tenant_id=tenant_id,
            sovereignty_mode=sovereignty_mode,
        )
        return [arr.astype(np.float32).tobytes() for arr in arrays]


EmbeddingAdapter = GatewayEmbeddingAdapter

__all__ = [
    "DEFAULT_EMBEDDING_BATCH_SIZE",
    "EMBEDDING_DIM_256",
    "EmbeddingPort",
    "GatewayEmbeddingAdapter",
    "EmbeddingAdapter",
]
