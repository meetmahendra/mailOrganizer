# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Option-B Ephemeral RAM Audio Transcription & Text-Embedding REST Bridge (`STEP_03A` §§ 4 & 6).

Why isolated in `platform_ext/` (`SHARED_03` § 1):
- `release100-core v3.0.32` `LLMGateway.generate_multimodal` accepts `image_bytes` only
  (`image/jpeg`/`image/png`) and exposes no `embed_texts` endpoint.
- This module performs volatile in-RAM `audio/*` multimodal REST transcription and `256d`
  L2-normalized text embeddings over `httpx.AsyncClient` with `0` vendor SDK imports,
  guaranteed `memoryview` zero-wiping in `finally:`, `SovereigntyMode` (`CUSTOMER_BYOK` /
  `LOCAL_AIRGAPPED`) enforcement, and telemetry attribution via `get_llm_cost_tracker()`.
"""

from __future__ import annotations

import base64
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
import hashlib
import json
import logging
import re
import time
from typing import Any, Final, cast
import uuid

import httpx
import numpy as np
from numpy.typing import NDArray
from pydantic import BaseModel, ConfigDict

from core_platform.app.config import settings
from core_platform.app.llm.cost_tracker import LLMCostTracker, get_llm_cost_tracker
from core_platform.app.llm.gateway import LLMGateway
from core_platform.app.llm.gemini_provider import GeminiProvider

from mail_organizer_v1.contracts.enums import SovereigntyMode
from mail_organizer_v1.platform_ext.vault_pool import zero_bytearray

logger = logging.getLogger("mail_organizer_v1.platform_ext.gemini3_bridge")

EMBEDDING_DIM_256: Final[int] = 256
_WORD_RE: Final[re.Pattern[str]] = re.compile(r"[a-z0-9_₹$€£]+")


class AudioTranscriptionBridgeResult(BaseModel):
    """Volatile RAM audio transcription result with structured highlights & topic minutes."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    transcript_text: str
    language_code: str = "en"
    duration_seconds: float = 0.0
    confidence: float = 1.0
    speaker_segments: tuple[dict[str, str], ...] = ()
    recap_highlights: tuple[str, ...] = ()
    recap_topic_minutes: tuple[dict[str, str], ...] = ()
    ram_buffer_zeroed: bool = True


def zero_ram_audio_buffer(audio_buffer: bytearray) -> bool:
    """Zero-fill `audio_buffer` in place via `memoryview` (`0` disk bytes)."""
    zero_bytearray(audio_buffer)
    return len(audio_buffer) == 0 or all(b == 0 for b in audio_buffer)


def _extract_feature_tokens_and_5grams(text: str) -> list[tuple[str, float]]:
    """Extract lowercased word unigrams, word bigrams, and character 5-grams (`STEP_03A` § 6)."""
    cleaned = " ".join(text.strip().lower().split())
    if not cleaned:
        return [("__empty_sentinel__", 1.0)]

    features: list[tuple[str, float]] = []
    words = _WORD_RE.findall(cleaned)
    for w in words:
        features.append((f"w:{w}", 1.5))
    for idx in range(len(words) - 1):
        features.append((f"bg:{words[idx]}_{words[idx + 1]}", 1.15))

    padded = f"<{cleaned}>"
    if len(padded) < 5:
        features.append((f"c5:{padded}", 1.0))
    else:
        for i in range(len(padded) - 4):
            features.append((f"c5:{padded[i : i + 5]}", 0.75))

    return features or [("__empty_sentinel__", 1.0)]


def deterministic_feature_hash_256d(
    text: str,
    dim: int = EMBEDDING_DIM_256,
) -> NDArray[np.float32]:
    """Compute deterministic L2-normalized `256`-dim float32 feature-hashed vector (`0` SDKs)."""
    if dim <= 0:
        raise ValueError("Embedding dimension must be positive.")

    vec = np.zeros(dim, dtype=np.float32)
    for feat, weight in _extract_feature_tokens_and_5grams(text):
        digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
        h_val = int.from_bytes(digest, byteorder="little", signed=False)
        bucket = h_val % dim
        sign = 1.0 if ((h_val >> 32) & 1) == 0 else -1.0
        vec[bucket] += np.float32(sign * weight)

    norm = float(np.linalg.norm(vec))
    if norm <= 1e-12:
        # Hash collision cancellation fallback: set deterministic basis unit coordinate
        fallback_idx = (
            int.from_bytes(
                hashlib.blake2b(text.encode("utf-8"), digest_size=4).digest(),
                byteorder="little",
            )
            % dim
        )
        vec[fallback_idx] = np.float32(1.0)
        return vec

    normalized: NDArray[np.float32] = (vec / np.float32(norm)).astype(np.float32)
    return normalized


def normalize_to_256d_unit_float32(
    raw_values: Sequence[float],
    fallback_text: str = "",
) -> NDArray[np.float32]:
    """Project/pad/truncate provider vector to exact `256d` `np.float32` L2 unit norm."""
    arr = np.asarray(raw_values, dtype=np.float32).reshape(-1)
    if arr.size == 0 or not bool(np.all(np.isfinite(arr))):
        return deterministic_feature_hash_256d(fallback_text, dim=EMBEDDING_DIM_256)

    if arr.size == EMBEDDING_DIM_256:
        projected = arr.copy()
    elif arr.size > EMBEDDING_DIM_256:
        # Fold higher dimensions deterministically rather than discarding tail semantics
        projected = np.zeros(EMBEDDING_DIM_256, dtype=np.float32)
        for idx, val in enumerate(arr):
            projected[idx % EMBEDDING_DIM_256] += val
    else:
        projected = np.zeros(EMBEDDING_DIM_256, dtype=np.float32)
        projected[: arr.size] = arr

    norm = float(np.linalg.norm(projected))
    if norm <= 1e-12:
        return deterministic_feature_hash_256d(fallback_text, dim=EMBEDDING_DIM_256)

    unit_vec: NDArray[np.float32] = (projected / np.float32(norm)).astype(np.float32)
    return unit_vec


def _resolve_tenant_credentials(
    tenant_id: str,
    sovereignty_mode: SovereigntyMode,
    preferred_provider: str,
    explicit_api_key: str | None,
) -> tuple[str, str | None, str]:
    """Resolve `(provider_name, api_key, credential_mode)` honoring fail-closed BYOK & Airgap."""
    clean_tid = tenant_id.strip() or "default_tenant"
    provider = preferred_provider.strip().lower() or "gemini"

    if sovereignty_mode == SovereigntyMode.LOCAL_AIRGAPPED:
        return "ollama", None, "LOCAL_AIRGAPPED"

    resolved_key = explicit_api_key.strip() if explicit_api_key and explicit_api_key.strip() else None
    vault_mode: str | None = None

    if resolved_key is None and clean_tid not in {"system", "default", "default_tenant", "platform"}:
        try:
            from ops_control_plane.devops_vault import get_devops_key_vault

            creds = get_devops_key_vault().get_tenant_runtime_credentials(clean_tid)
            if creds is not None:
                vault_mode = str(getattr(creds, "credential_mode", "") or "")
                if provider == "gemini" and getattr(creds, "gemini_api_key", None):
                    resolved_key = str(creds.gemini_api_key).strip()
                elif provider == "openai" and getattr(creds, "openai_api_key", None):
                    resolved_key = str(creds.openai_api_key).strip()
        except Exception:
            vault_mode = None

    effective_byok = (
        sovereignty_mode == SovereigntyMode.CUSTOMER_BYOK or vault_mode == "CUSTOMER_BYOK"
    )
    if effective_byok:
        if not resolved_key:
            raise PermissionError(
                f"Security violation: Tenant '{clean_tid}' is in CUSTOMER_BYOK mode "
                f"but has no {provider} API key configured. Zero platform fallback permitted."
            )
        return provider, resolved_key, "CUSTOMER_BYOK"

    if resolved_key is None:
        if provider == "gemini":
            cfg_key = (settings.GEMINI_API_KEY or "").strip()
            resolved_key = cfg_key or None
        elif provider == "openai":
            cfg_oa = str(getattr(settings, "OPENAI_API_KEY", "") or "").strip()
            resolved_key = cfg_oa or None

    return provider, resolved_key, "PLATFORM_MANAGED"


def _strip_json_fences(raw_text: str) -> str:
    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        lines = cleaned.splitlines()
        if lines:
            lines = lines[1:]
        if lines and lines[-1].strip().startswith("```"):
            lines = lines[:-1]
        cleaned = "\n".join(lines).strip()
    return cleaned


_VALID_THINKING_LEVELS: Final[frozenset[str]] = frozenset(
    {"MINIMAL", "LOW", "MEDIUM", "HIGH"}
)
_THINKING_LEVEL_OVERRIDE_VAR: ContextVar[str | None] = ContextVar(
    "mo2_gemini_thinking_level_override",
    default=None,
)


def normalize_gemini_thinking_level(
    level: str | None,
    *,
    default_level: str = "MEDIUM",
) -> str:
    """Return canonical uppercase Gemini 3.x `thinkingLevel` (`MEDIUM` default)."""
    fallback = (
        default_level.strip().upper()
        if default_level and default_level.strip().upper() in _VALID_THINKING_LEVELS
        else "MEDIUM"
    )
    cleaned = (level or fallback).strip().upper()
    return cleaned if cleaned in _VALID_THINKING_LEVELS else fallback


def resolve_model_safe_thinking_level(
    model_id: str | None,
    level: str | None,
    *,
    default_level: str = "MEDIUM",
) -> str:
    """Resolve `thinkingLevel` and auto-promote `MINIMAL` -> `LOW` on Gemini 3.8+ / 4.x models."""
    norm = normalize_gemini_thinking_level(level, default_level=default_level)
    low_model = (model_id or "").strip().lower()
    if low_model.startswith("models/"):
        low_model = low_model[len("models/") :]
    if norm == "MINIMAL" and (
        low_model.startswith("gemini-3.8")
        or low_model.startswith("gemini-3.9")
        or low_model.startswith("gemini-4")
    ):
        return "LOW"
    return norm


@contextmanager
def override_gemini_thinking_level(level: str | None) -> Iterator[None]:
    """Temporarily override `Gemini3FastRestProvider` thinking depth for the active async context (e.g. `LOW` on live voice turns)."""
    if level is None or not level.strip():
        yield
        return
    token = _THINKING_LEVEL_OVERRIDE_VAR.set(
        normalize_gemini_thinking_level(level, default_level="LOW")
    )
    try:
        yield
    finally:
        _THINKING_LEVEL_OVERRIDE_VAR.reset(token)


def is_gemini_3_family_model(model_id: str | None) -> bool:
    """Return True when `model_id` targets a Gemini 3.x / Omni generative model supporting `thinkingConfig`."""
    low = (model_id or "").strip().lower()
    if low.startswith("models/"):
        low = low[len("models/") :]
    if not low.startswith(("gemini-3", "gemini-omni", "gemini-4")):
        return False
    return not any(
        non_thinking_tag in low
        for non_thinking_tag in ("-image", "-tts", "embedding", "-transcribe")
    )


def strip_audio_mime_parameters(mime_type: str) -> str:
    """Normalize parameterized browser MIME strings (e.g. `audio/webm;codecs=opus` -> `audio/webm`)."""
    base = (mime_type or "").split(";", 1)[0].strip().lower()
    if base in {"audio/mp4", "audio/x-m4a", "audio/m4a"}:
        return "audio/mp4"
    return base or "audio/webm"


def _extract_non_thought_text_from_gemini_response(raw_resp: Any) -> str:
    """Extract the primary non-thought text part from a Gemini `generateContent` JSON response."""
    if not isinstance(raw_resp, dict):
        return ""
    candidates = raw_resp.get("candidates")
    if not isinstance(candidates, list) or not candidates:
        return ""
    first_cand = candidates[0]
    if not isinstance(first_cand, dict):
        return ""
    content = first_cand.get("content")
    if not isinstance(content, dict):
        return ""
    parts = content.get("parts")
    if not isinstance(parts, list):
        return ""
    fallback_text = ""
    for part in parts:
        if not isinstance(part, dict):
            continue
        txt = part.get("text")
        if not isinstance(txt, str) or not txt.strip():
            continue
        if part.get("thought") is True:
            if not fallback_text:
                fallback_text = txt.strip()
            continue
        return txt.strip()
    return fallback_text


class Gemini3FastRestProvider(GeminiProvider):  # type: ignore[misc]
    """Option-B Gemini 3.6+ `BaseLLMProvider` enforcing `thinkingConfig` & async `httpx` timeouts (`0` SDKs)."""

    def __init__(
        self,
        api_key: str = "",
        default_model: str = "gemini-3.6-flash",
        timeout_seconds: float = 35.0,
        *,
        thinking_level: str = "MEDIUM",
        gemini_base_url: str = "https://generativelanguage.googleapis.com/v1beta",
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(
            api_key=api_key,
            default_model=default_model,
            timeout_seconds=max(1.0, float(timeout_seconds)),
        )
        self._thinking_level = normalize_gemini_thinking_level(
            thinking_level, default_level="MEDIUM"
        )
        self._gemini_base_url = gemini_base_url.rstrip("/")
        self._external_client = http_client

    @property
    def thinking_level(self) -> str:
        return self._thinking_level

    def set_thinking_level(self, thinking_level: str) -> None:
        self._thinking_level = normalize_gemini_thinking_level(
            thinking_level, default_level="MEDIUM"
        )

    def _build_generation_config(
        self,
        *,
        model_id: str,
        temperature: float,
        response_mime_type: str,
        include_thinking_config: bool = True,
    ) -> dict[str, Any]:
        gen_cfg: dict[str, Any] = {
            "temperature": max(0.0, min(0.2, float(temperature))),
            "responseMimeType": response_mime_type,
        }
        if include_thinking_config and is_gemini_3_family_model(model_id):
            ctx_override = _THINKING_LEVEL_OVERRIDE_VAR.get()
            effective_level = resolve_model_safe_thinking_level(
                model_id,
                ctx_override if ctx_override is not None else self._thinking_level,
                default_level=self._thinking_level,
            )
            gen_cfg["thinkingConfig"] = {"thinkingLevel": effective_level}
        return gen_cfg

    async def _post_gemini_async(
        self,
        *,
        model_id: str,
        contents: list[dict[str, Any]],
        temperature: float,
        response_mime_type: str,
        system_instruction: str | None = None,
    ) -> dict[str, Any] | None:
        if not self.is_available():
            return None
        self._last_error = None
        clean_model = (
            model_id[len("models/") :]
            if model_id.startswith("models/")
            else model_id
        )
        url = f"{self._gemini_base_url}/models/{clean_model}:generateContent"
        own_client = self._external_client is None
        client = (
            self._external_client
            if self._external_client is not None
            else httpx.AsyncClient(timeout=self._timeout)
        )
        try:
            for attempt_idx, use_thinking_cfg in enumerate((True, False)):
                payload: dict[str, Any] = {
                    "contents": contents,
                    "generationConfig": self._build_generation_config(
                        model_id=clean_model,
                        temperature=temperature,
                        response_mime_type=response_mime_type,
                        include_thinking_config=use_thinking_cfg,
                    ),
                }
                if system_instruction:
                    payload["system_instruction"] = {
                        "parts": [{"text": system_instruction}]
                    }
                resp = await client.post(
                    url,
                    headers={
                        "x-goog-api-key": self._api_key,
                        "Content-Type": "application/json",
                    },
                    json=payload,
                )
                if (
                    resp.status_code == 400
                    and attempt_idx == 0
                    and is_gemini_3_family_model(clean_model)
                    and "thinking" in resp.text.lower()
                ):
                    continue
                if resp.status_code != 200:
                    err_msg = resp.text[:300]
                    try:
                        err_body = resp.json()
                        if isinstance(err_body, dict) and isinstance(
                            err_body.get("error"), dict
                        ):
                            err_msg = str(
                                err_body["error"].get("message") or err_msg
                            )
                    except Exception:
                        pass
                    self._last_error = f"HTTP {resp.status_code}: {err_msg}"
                    logger.warning(
                        "[Gemini3FastRestProvider] HTTP %s on %s: %s",
                        resp.status_code,
                        clean_model,
                        err_msg,
                    )
                    return None

                raw_data = resp.json()
                text_part = _extract_non_thought_text_from_gemini_response(raw_data)
                if not text_part:
                    cands = (
                        raw_data.get("candidates", [{}])
                        if isinstance(raw_data, dict)
                        else [{}]
                    )
                    first_c = cands[0] if cands and isinstance(cands[0], dict) else {}
                    reason = first_c.get("finishReason", "EMPTY_CONTENT")
                    self._last_error = (
                        f"Gemini returned empty candidate (finishReason: {reason})"
                    )
                    logger.warning("[Gemini3FastRestProvider] %s", self._last_error)
                    return None
                cleaned_text = _strip_json_fences(text_part)
                try:
                    parsed = json.loads(cleaned_text)
                    return (
                        cast(dict[str, Any], parsed)
                        if isinstance(parsed, dict)
                        else {"raw_text": text_part}
                    )
                except json.JSONDecodeError:
                    return {"raw_text": text_part}
            return None
        except Exception as exc:
            self._last_error = str(exc)
            logger.warning("[Gemini3FastRestProvider] Request failed: %s", exc)
            return None
        finally:
            if own_client:
                await client.aclose()

    async def generate(
        self,
        prompt: str,
        *,
        temperature: float = 0.0,
        response_mime_type: str = "application/json",
        model: str | None = None,
        system_instruction: str | None = None,
    ) -> dict[str, Any] | None:
        eff_model = model or self._default_model
        return await self._post_gemini_async(
            model_id=eff_model,
            contents=[{"parts": [{"text": prompt}]}],
            temperature=temperature,
            response_mime_type=response_mime_type,
            system_instruction=system_instruction,
        )

    async def generate_multimodal(
        self,
        prompt: str,
        image_bytes: bytes,
        *,
        temperature: float = 0.0,
        mime_type: str = "image/jpeg",
        model: str | None = None,
    ) -> dict[str, Any] | None:
        eff_model = model or self._default_model
        b64_img = base64.b64encode(image_bytes).decode("ascii")
        return await self._post_gemini_async(
            model_id=eff_model,
            contents=[
                {
                    "parts": [
                        {"text": prompt},
                        {"inline_data": {"mime_type": mime_type, "data": b64_img}},
                    ]
                }
            ],
            temperature=temperature,
            response_mime_type="application/json",
        )


def upgrade_gateway_with_gemini3_provider(
    gateway: LLMGateway,
    *,
    timeout_seconds: float = 35.0,
    thinking_level: str = "MEDIUM",
    http_client: httpx.AsyncClient | None = None,
) -> LLMGateway:
    """Idempotently upgrade a `core_platform` `LLMGateway`'s default `GeminiProvider` to `Gemini3FastRestProvider`."""
    providers_map = getattr(gateway, "_providers", None)
    if isinstance(providers_map, dict):
        curr_gem = providers_map.get("gemini")
        if curr_gem is not None and type(curr_gem) is GeminiProvider:
            api_key = str(getattr(curr_gem, "_api_key", "") or settings.GEMINI_API_KEY or "")
            def_model = str(
                getattr(curr_gem, "_default_model", "") or settings.GEMINI_MODEL or "gemini-3.6-flash"
            )
            providers_map["gemini"] = Gemini3FastRestProvider(
                api_key=api_key,
                default_model=def_model,
                timeout_seconds=timeout_seconds,
                thinking_level=thinking_level,
                http_client=http_client,
            )
        elif isinstance(curr_gem, Gemini3FastRestProvider):
            curr_gem.set_thinking_level(thinking_level)

    tenant_cache = getattr(gateway, "_tenant_provider_cache", None)
    if isinstance(tenant_cache, dict):
        for t_map in tenant_cache.values():
            if isinstance(t_map, dict):
                t_gem = t_map.get("gemini")
                if t_gem is not None and type(t_gem) is GeminiProvider:
                    t_map["gemini"] = Gemini3FastRestProvider(
                        api_key=str(getattr(t_gem, "_api_key", "") or ""),
                        default_model=str(getattr(t_gem, "_default_model", "") or "gemini-3.6-flash"),
                        timeout_seconds=timeout_seconds,
                        thinking_level=thinking_level,
                        http_client=http_client,
                    )
                elif isinstance(t_gem, Gemini3FastRestProvider):
                    t_gem.set_thinking_level(thinking_level)
    return gateway


class MediaAndEmbeddingBridge:
    """Level-1 Option-B REST bridge for ephemeral RAM audio transcription & `256d` embeddings."""

    def __init__(
        self,
        *,
        http_client: httpx.AsyncClient | None = None,
        cost_tracker: LLMCostTracker | None = None,
        provider: str | None = None,
        api_key: str | None = None,
        gemini_base_url: str = "https://generativelanguage.googleapis.com/v1beta",
        openai_base_url: str = "https://api.openai.com/v1",
        ollama_base_url: str | None = None,
        audio_model: str | None = None,
        embedding_model: str = "gemini-embedding-001",
        thinking_level: str = "LOW",
        sovereignty_mode: SovereigntyMode = SovereigntyMode.PLATFORM_MANAGED,
        enable_local_ollama_http: bool = False,
    ) -> None:
        self._external_client = http_client
        self._cost_tracker = cost_tracker
        self._provider = (
            provider.strip().lower()
            if provider and provider.strip()
            else (settings.DEFAULT_LLM_PROVIDER or "gemini").strip().lower()
        )
        self._api_key = api_key
        self._gemini_base_url = gemini_base_url.rstrip("/")
        self._openai_base_url = openai_base_url.rstrip("/")
        self._ollama_base_url = (
            ollama_base_url.rstrip("/")
            if ollama_base_url
            else str(getattr(settings, "OLLAMA_BASE_URL", "http://localhost:11434")).rstrip("/")
        )
        self._audio_model = (
            audio_model.strip()
            if audio_model and audio_model.strip()
            else (settings.GEMINI_MODEL or "gemini-3.6-flash")
        )
        self._embedding_model = embedding_model
        self._thinking_level = normalize_gemini_thinking_level(
            thinking_level, default_level="LOW"
        )
        self._sovereignty_mode = sovereignty_mode
        self._enable_local_ollama_http = enable_local_ollama_http

    def _tracker(self) -> LLMCostTracker:
        return self._cost_tracker if self._cost_tracker is not None else get_llm_cost_tracker()

    async def transcribe_audio_ram(
        self,
        audio_buffer: bytearray,
        mime_type: str,
        *,
        tenant_id: str = "default_tenant",
        sovereignty_mode: SovereigntyMode | None = None,
        api_key: str | None = None,
        prompt: str | None = None,
        operation_id: str | None = None,
        wipe_buffer: bool = True,
    ) -> AudioTranscriptionBridgeResult:
        """Transcribe `audio_buffer` strictly in RAM and zero-fill via `memoryview` in `finally:`."""
        if not isinstance(audio_buffer, bytearray):
            raise TypeError("transcribe_audio_ram requires a mutable bytearray for zero-wiping.")

        start_perf = time.perf_counter()
        eff_mode = sovereignty_mode if sovereignty_mode is not None else self._sovereignty_mode
        op_id = operation_id or f"audio_{uuid.uuid4().hex[:10]}"
        ix_id = f"ix_{uuid.uuid4().hex[:10]}"
        byte_len = len(audio_buffer)
        approx_prompt_tokens = max(1, byte_len // 512)
        b64_audio: str | None = None

        try:
            clean_mime = strip_audio_mime_parameters(mime_type)
            if not clean_mime.startswith("audio/"):
                raise ValueError(f"Unsupported non-audio MIME type '{mime_type}'.")
            if byte_len == 0:
                raise ValueError("Audio RAM buffer must not be empty.")

            provider, resolved_key, cred_mode = _resolve_tenant_credentials(
                tenant_id,
                eff_mode,
                self._provider,
                api_key if api_key is not None else self._api_key,
            )

            if eff_mode == SovereigntyMode.LOCAL_AIRGAPPED and not self._enable_local_ollama_http:
                latency_ms = (time.perf_counter() - start_perf) * 1000.0
                self._tracker().record_interaction(
                    interaction_id=ix_id,
                    operation_id=op_id,
                    task="ephemeral_audio_transcription",
                    provider="local_airgapped",
                    model="offline-airgap-ram",
                    prompt_tokens=approx_prompt_tokens,
                    completion_tokens=0,
                    latency_ms=latency_ms,
                    success=True,
                    tenant_id=tenant_id,
                    cartridge_id="mail_organizer",
                    credential_mode="LOCAL_AIRGAPPED",
                )
                return AudioTranscriptionBridgeResult(
                    transcript_text="",
                    language_code="en",
                    duration_seconds=round(byte_len / 16000.0, 2),
                    confidence=0.0,
                    speaker_segments=(),
                    recap_highlights=(),
                    recap_topic_minutes=(),
                    ram_buffer_zeroed=True,
                )

            if not resolved_key and provider in {"gemini", "openai"}:
                latency_ms = (time.perf_counter() - start_perf) * 1000.0
                self._tracker().record_interaction(
                    interaction_id=ix_id,
                    operation_id=op_id,
                    task="ephemeral_audio_transcription",
                    provider=provider,
                    model=self._audio_model,
                    prompt_tokens=0,
                    completion_tokens=0,
                    latency_ms=latency_ms,
                    success=False,
                    error_message="Missing provider API key for audio transcription",
                    tenant_id=tenant_id,
                    cartridge_id="mail_organizer",
                    credential_mode=cred_mode,
                )
                return AudioTranscriptionBridgeResult(
                    transcript_text="",
                    language_code="en",
                    duration_seconds=round(byte_len / 16000.0, 2),
                    confidence=0.0,
                    speaker_segments=(),
                    recap_highlights=(),
                    recap_topic_minutes=(),
                    ram_buffer_zeroed=True,
                )

            instruction = prompt or (
                "Transcribe this audio accurately with speaker diarization, concise recap "
                "highlights, and topic-wise minutes. Return strict JSON with keys: "
                "transcript_text (str), language_code (str), duration_seconds (float), "
                "confidence (float 0..1), speaker_segments (list of {speaker, start_sec, text}), "
                "recap_highlights (list of str), recap_topic_minutes (list of {topic, summary})."
            )
            b64_audio = base64.b64encode(bytes(audio_buffer)).decode("ascii")

            parsed_json = await self._dispatch_audio_http(
                provider=provider,
                api_key=resolved_key or "",
                mime_type=clean_mime,
                b64_audio=b64_audio,
                raw_audio_bytes=bytes(audio_buffer) if provider == "openai" else b"",
                instruction=instruction,
            )

            latency_ms = (time.perf_counter() - start_perf) * 1000.0
            resp_serialized = json.dumps(parsed_json)
            comp_tokens = max(1, len(resp_serialized) // 4)
            self._tracker().record_interaction(
                interaction_id=ix_id,
                operation_id=op_id,
                task="ephemeral_audio_transcription",
                provider=provider,
                model=self._audio_model,
                prompt_tokens=approx_prompt_tokens,
                completion_tokens=comp_tokens,
                latency_ms=latency_ms,
                success=True,
                tenant_id=tenant_id,
                cartridge_id="mail_organizer",
                credential_mode=cred_mode,
            )

            raw_segments = parsed_json.get("speaker_segments")
            segments: list[dict[str, str]] = []
            if isinstance(raw_segments, list):
                for seg in raw_segments:
                    if isinstance(seg, dict):
                        segments.append({str(k): str(v) for k, v in seg.items()})

            raw_highlights = parsed_json.get("recap_highlights")
            highlights: tuple[str, ...] = (
                tuple(str(h).strip() for h in raw_highlights if str(h).strip())
                if isinstance(raw_highlights, list)
                else ()
            )

            raw_topics = parsed_json.get("recap_topic_minutes")
            topics: list[dict[str, str]] = []
            if isinstance(raw_topics, list):
                for top in raw_topics:
                    if isinstance(top, dict):
                        topics.append({str(k): str(v) for k, v in top.items()})

            return AudioTranscriptionBridgeResult(
                transcript_text=str(parsed_json.get("transcript_text") or parsed_json.get("text") or "").strip(),
                language_code=str(parsed_json.get("language_code") or parsed_json.get("language") or "en").strip(),
                duration_seconds=max(0.0, float(parsed_json.get("duration_seconds") or parsed_json.get("duration") or 0.0)),
                confidence=max(0.0, min(1.0, float(parsed_json.get("confidence", 0.95)))),
                speaker_segments=tuple(segments),
                recap_highlights=highlights,
                recap_topic_minutes=tuple(topics),
                ram_buffer_zeroed=wipe_buffer,
            )
        except Exception as exc:
            latency_ms = (time.perf_counter() - start_perf) * 1000.0
            if not isinstance(exc, (PermissionError, ValueError, TypeError)):
                self._tracker().record_interaction(
                    interaction_id=ix_id,
                    operation_id=op_id,
                    task="ephemeral_audio_transcription",
                    provider=self._provider,
                    model=self._audio_model,
                    prompt_tokens=0,
                    completion_tokens=0,
                    latency_ms=latency_ms,
                    success=False,
                    error_message=str(exc),
                    tenant_id=tenant_id,
                    cartridge_id="mail_organizer",
                )
            raise
        finally:
            b64_audio = None
            if wipe_buffer:
                zero_ram_audio_buffer(audio_buffer)

    async def _dispatch_audio_http(
        self,
        *,
        provider: str,
        api_key: str,
        mime_type: str,
        b64_audio: str,
        raw_audio_bytes: bytes,
        instruction: str,
    ) -> dict[str, Any]:
        own_client = self._external_client is None
        client = (
            self._external_client
            if self._external_client is not None
            else httpx.AsyncClient(timeout=20.0)
        )
        try:
            if provider == "openai":
                url = f"{self._openai_base_url}/audio/transcriptions"
                ext = mime_type.split("/", 1)[-1].split(";")[0].strip() or "ogg"
                resp = await client.post(
                    url,
                    headers={"Authorization": f"Bearer {api_key}"},
                    data={"model": "whisper-1", "response_format": "verbose_json"},
                    files={"file": (f"ephemeral.{ext}", raw_audio_bytes, mime_type)},
                )
                resp.raise_for_status()
                data = resp.json()
                return data if isinstance(data, dict) else {"transcript_text": str(data)}

            # Default Gemini v1beta generateContent REST payload (0 google-genai SDK import)
            clean_audio_model = (
                self._audio_model[len("models/") :]
                if self._audio_model.startswith("models/")
                else self._audio_model
            )
            url = f"{self._gemini_base_url}/models/{clean_audio_model}:generateContent"
            for attempt_idx, use_thinking_cfg in enumerate((True, False)):
                gen_cfg: dict[str, Any] = {
                    "temperature": 0.0,
                    "responseMimeType": "application/json",
                }
                if use_thinking_cfg and is_gemini_3_family_model(clean_audio_model):
                    eff_audio_level = resolve_model_safe_thinking_level(
                        clean_audio_model,
                        self._thinking_level,
                        default_level="LOW",
                    )
                    gen_cfg["thinkingConfig"] = {"thinkingLevel": eff_audio_level}

                payload: dict[str, Any] = {
                    "contents": [
                        {
                            "role": "user",
                            "parts": [
                                {"text": instruction},
                                {
                                    "inline_data": {
                                        "mime_type": mime_type,
                                        "data": b64_audio,
                                    }
                                },
                            ],
                        }
                    ],
                    "generationConfig": gen_cfg,
                }
                resp = await client.post(
                    url,
                    headers={
                        "x-goog-api-key": api_key,
                        "Content-Type": "application/json",
                    },
                    json=payload,
                )
                if (
                    resp.status_code == 400
                    and attempt_idx == 0
                    and is_gemini_3_family_model(clean_audio_model)
                    and "thinking" in resp.text.lower()
                ):
                    continue
                resp.raise_for_status()
                raw_resp = resp.json()
                text_out = _extract_non_thought_text_from_gemini_response(raw_resp)
                if text_out:
                    parsed = json.loads(_strip_json_fences(text_out))
                    if isinstance(parsed, dict):
                        return parsed
                if isinstance(raw_resp, dict) and "transcript_text" in raw_resp:
                    return raw_resp
                return {"transcript_text": ""}
            return {"transcript_text": ""}
        finally:
            if own_client:
                await client.aclose()

    async def embed_texts(
        self,
        texts: Sequence[str],
        *,
        tenant_id: str = "default_tenant",
        sovereignty_mode: SovereigntyMode | None = None,
        api_key: str | None = None,
        operation_id: str | None = None,
        raise_on_http_error: bool = False,
    ) -> list[NDArray[np.float32]]:
        """Compute L2-normalized `256d` `np.float32` vectors via REST or deterministic fallback."""
        if not texts:
            return []

        eff_mode = sovereignty_mode if sovereignty_mode is not None else self._sovereignty_mode
        provider, resolved_key, cred_mode = _resolve_tenant_credentials(
            tenant_id,
            eff_mode,
            self._provider,
            api_key if api_key is not None else self._api_key,
        )

        # Offline / Airgapped deterministic 256d feature-hash path
        if eff_mode == SovereigntyMode.LOCAL_AIRGAPPED and not self._enable_local_ollama_http:
            return [deterministic_feature_hash_256d(t, dim=EMBEDDING_DIM_256) for t in texts]

        if provider in {"gemini", "openai"} and not resolved_key:
            return [deterministic_feature_hash_256d(t, dim=EMBEDDING_DIM_256) for t in texts]

        start_perf = time.perf_counter()
        op_id = operation_id or f"emb_{uuid.uuid4().hex[:10]}"
        ix_id = f"ix_{uuid.uuid4().hex[:10]}"
        prompt_tokens = max(1, sum(len(t) for t in texts) // 4)

        try:
            raw_vectors = await self._dispatch_embeddings_http(
                provider=provider,
                api_key=resolved_key or "",
                texts=texts,
            )
            if len(raw_vectors) != len(texts):
                raise ValueError(
                    f"Provider returned {len(raw_vectors)} embeddings for {len(texts)} inputs."
                )

            latency_ms = (time.perf_counter() - start_perf) * 1000.0
            self._tracker().record_interaction(
                interaction_id=ix_id,
                operation_id=op_id,
                task="text_embeddings",
                provider=provider,
                model=self._embedding_model,
                prompt_tokens=prompt_tokens,
                completion_tokens=0,
                latency_ms=latency_ms,
                success=True,
                tenant_id=tenant_id,
                cartridge_id="mail_organizer",
                credential_mode=cred_mode,
            )
            return [
                normalize_to_256d_unit_float32(vec_vals, fallback_text=src_txt)
                for vec_vals, src_txt in zip(raw_vectors, texts, strict=True)
            ]
        except Exception as exc:
            latency_ms = (time.perf_counter() - start_perf) * 1000.0
            self._tracker().record_interaction(
                interaction_id=ix_id,
                operation_id=op_id,
                task="text_embeddings",
                provider=provider,
                model=self._embedding_model,
                prompt_tokens=0,
                completion_tokens=0,
                latency_ms=latency_ms,
                success=False,
                error_message=str(exc),
                tenant_id=tenant_id,
                cartridge_id="mail_organizer",
                credential_mode=cred_mode,
            )
            if raise_on_http_error:
                raise
            return [deterministic_feature_hash_256d(t, dim=EMBEDDING_DIM_256) for t in texts]

    async def _dispatch_embeddings_http(
        self,
        *,
        provider: str,
        api_key: str,
        texts: Sequence[str],
    ) -> list[list[float]]:
        own_client = self._external_client is None
        client = (
            self._external_client
            if self._external_client is not None
            else httpx.AsyncClient(timeout=10.0)
        )
        try:
            if provider == "openai":
                url = f"{self._openai_base_url}/embeddings"
                resp = await client.post(
                    url,
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "model": self._embedding_model,
                        "input": list(texts),
                        "dimensions": EMBEDDING_DIM_256,
                    },
                )
                resp.raise_for_status()
                body = resp.json()
                items = body.get("data", []) if isinstance(body, dict) else []
                return [
                    [float(x) for x in item.get("embedding", [])]
                    for item in items
                    if isinstance(item, dict)
                ]

            if provider == "ollama":
                url = f"{self._ollama_base_url}/api/embed"
                resp = await client.post(
                    url,
                    json={"model": self._embedding_model, "input": list(texts)},
                )
                resp.raise_for_status()
                body = resp.json()
                embs = body.get("embeddings", []) if isinstance(body, dict) else []
                return [[float(x) for x in row] for row in embs if isinstance(row, list)]

            # Gemini v1beta batchEmbedContents REST endpoint
            model_path = (
                self._embedding_model
                if self._embedding_model.startswith("models/")
                else f"models/{self._embedding_model}"
            )
            url = f"{self._gemini_base_url}/{model_path}:batchEmbedContents"
            requests_payload = [
                {
                    "model": model_path,
                    "content": {"parts": [{"text": txt}]},
                    "outputDimensionality": EMBEDDING_DIM_256,
                }
                for txt in texts
            ]
            resp = await client.post(
                url,
                headers={
                    "x-goog-api-key": api_key,
                    "Content-Type": "application/json",
                },
                json={"requests": requests_payload},
            )
            resp.raise_for_status()
            body = resp.json()
            emb_list = body.get("embeddings", []) if isinstance(body, dict) else []
            return [
                [float(x) for x in entry.get("values", [])]
                for entry in emb_list
                if isinstance(entry, dict)
            ]
        finally:
            if own_client:
                await client.aclose()


__all__ = [
    "EMBEDDING_DIM_256",
    "AudioTranscriptionBridgeResult",
    "Gemini3FastRestProvider",
    "MediaAndEmbeddingBridge",
    "is_gemini_3_family_model",
    "normalize_gemini_thinking_level",
    "strip_audio_mime_parameters",
    "upgrade_gateway_with_gemini3_provider",
    "zero_ram_audio_buffer",
    "deterministic_feature_hash_256d",
    "normalize_to_256d_unit_float32",
]
