# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Cohort-Isolated Bayesian Recipient-Tier Style Profiler (`STEP_04C` § 5.1 `PROC-C06`).

Implements:
1. Hierarchical shrinkage `theta*(c, ch) = (n / (n + 5)) * theta_hat(c, ch) + (5 / (n + 5)) * mu(tier(c), ch)`
   with `BayesianPriorStrengthK = 5.0`.
2. Dirichlet-Multinomial greeting & sign-off posteriors and Beta-Binomial directness & bullet posteriors.
3. `1:1` reply target word-count band `0.70 * L_r <= words(body) <= 1.30 * L_r` (`StyleLengthMinRatio`, `StyleLengthMaxRatio`).
4. Multi-recipient Highest-Formality Dominance (`argmax FormalityRank`: `OFFICIAL=5 > VIP=4 > CLIENT=3 > VENDOR=2 > STAFF=1`).
5. **Strict Cohort Partitioning Law**: `SENT` updates for a contact of tier `tau_a` mutate ONLY `(contact_id, ch)`
   and cohort `(tau_a, ch)` — `0` cross-cohort contamination onto any `tau_b != tau_a`!
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import math
import re
from typing import Any, Final

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.contracts.enums import (
    BayesianPriorStrengthK,
    ChannelKind,
    RelationshipTier,
    StyleLengthMaxRatio,
    StyleLengthMinRatio,
)
from mail_organizer_v1.storage.repositories import canonicalize_handle


def domain_of(handle: str) -> str:
    """Extract normalized lowercase domain from an email handle (or empty string)."""
    canon = canonicalize_handle(handle)
    return canon.rsplit("@", 1)[1] if "@" in canon else ""

SLANG_OR_CASUAL_MARKERS: Final[frozenset[str]] = frozenset(
    {
        "hey",
        "hiya",
        "yo",
        "thx",
        "ty",
        "tysm",
        "np",
        "pls",
        "plz",
        "lgtm",
        "gonna",
        "wanna",
        "cheers",
        "sup",
        "bro",
        "mate",
    }
)

_WORD_RE: Final[re.Pattern[str]] = re.compile(r"[A-Za-z0-9'’-]+")
_SENTENCE_SPLIT_RE: Final[re.Pattern[str]] = re.compile(r"[.!?]+(?:\s+|$)")
_BULLET_LINE_RE: Final[re.Pattern[str]] = re.compile(r"^\s*(?:[-*•]|\d+[.)])\s+", re.MULTILINE)

_GREETING_PATTERNS: Final[tuple[tuple[str, re.Pattern[str]], ...]] = (
    ("Dear {Name},", re.compile(r"^\s*dear\b", re.IGNORECASE)),
    ("Hello {First},", re.compile(r"^\s*hello\b", re.IGNORECASE)),
    ("Good morning {First},", re.compile(r"^\s*good\s+(?:morning|afternoon|evening)\b", re.IGNORECASE)),
    ("Hi {First},", re.compile(r"^\s*hi\b", re.IGNORECASE)),
    ("Hey {First},", re.compile(r"^\s*(?:hey|hiya|yo)\b", re.IGNORECASE)),
)

_SIGNOFF_PATTERNS: Final[tuple[tuple[str, re.Pattern[str]], ...]] = (
    ("Yours sincerely,", re.compile(r"\byours\s+(?:sincerely|faithfully)\b", re.IGNORECASE)),
    ("Sincerely,", re.compile(r"\bsincerely\s*,?", re.IGNORECASE)),
    ("Warm regards,", re.compile(r"\bwarm\s+regards\s*,?", re.IGNORECASE)),
    ("Best regards,", re.compile(r"\b(?:best|kind)\s+regards\s*,?", re.IGNORECASE)),
    ("Regards,", re.compile(r"(?<!best\s)(?<!kind\s)(?<!warm\s)\bregards\s*,?", re.IGNORECASE)),
    ("Thank you,", re.compile(r"\bthank\s+you\s*,?", re.IGNORECASE)),
    ("Thanks,", re.compile(r"\b(?:thanks|many\s+thanks|thx|ty)\s*,?", re.IGNORECASE)),
    ("Best,", re.compile(r"\bbest\s*,", re.IGNORECASE)),
    ("Cheers,", re.compile(r"\bcheers\s*,?", re.IGNORECASE)),
)

_CUSHION_OPENING_RE: Final[re.Pattern[str]] = re.compile(
    r"\b(?:hope\s+you\s+are|hope\s+this\s+finds|trust\s+you\s+are|just\s+wanted\s+to|touching\s+base)\b",
    re.IGNORECASE,
)

# Cohort prior defaults: (default_greeting, default_signoff, prior_words, prior_sent_len, directness_mu, bullet_mu)
_COHORT_BASELINE_PRIORS: Final[
    dict[tuple[RelationshipTier, ChannelKind], tuple[str, str, float, float, float, float]]
] = {
    (RelationshipTier.OFFICIAL, ChannelKind.EMAIL): ("Dear {Name},", "Yours sincerely,", 110.0, 20.0, 0.70, 0.45),
    (RelationshipTier.VIP, ChannelKind.EMAIL): ("Dear {Name},", "Best regards,", 85.0, 17.0, 0.80, 0.55),
    (RelationshipTier.CLIENT, ChannelKind.EMAIL): ("Hello {First},", "Best regards,", 75.0, 16.0, 0.75, 0.45),
    (RelationshipTier.VENDOR, ChannelKind.EMAIL): ("Hi {First},", "Regards,", 55.0, 14.0, 0.85, 0.50),
    (RelationshipTier.STAFF, ChannelKind.EMAIL): ("Hi {First},", "Thanks,", 42.0, 12.0, 0.90, 0.60),
    (RelationshipTier.UNSCREENED, ChannelKind.EMAIL): ("Hello {First},", "Regards,", 60.0, 15.0, 0.75, 0.35),
    (RelationshipTier.BULK_SWEEP, ChannelKind.EMAIL): ("Hello,", "Regards,", 40.0, 14.0, 0.85, 0.25),
    # WhatsApp defaults (shorter, punchier, still cohort-separated)
    (RelationshipTier.OFFICIAL, ChannelKind.WHATSAPP): ("Hello {Name},", "Regards,", 32.0, 12.0, 0.80, 0.30),
    (RelationshipTier.VIP, ChannelKind.WHATSAPP): ("Hello {First},", "Best regards,", 28.0, 11.0, 0.85, 0.35),
    (RelationshipTier.CLIENT, ChannelKind.WHATSAPP): ("Hello {First},", "Thanks,", 26.0, 11.0, 0.85, 0.30),
    (RelationshipTier.VENDOR, ChannelKind.WHATSAPP): ("Hi {First},", "Thanks,", 20.0, 10.0, 0.90, 0.30),
    (RelationshipTier.STAFF, ChannelKind.WHATSAPP): ("Hi {First},", "NONE", 16.0, 9.0, 0.95, 0.35),
    (RelationshipTier.UNSCREENED, ChannelKind.WHATSAPP): ("Hello,", "Regards,", 22.0, 10.0, 0.85, 0.20),
    (RelationshipTier.BULK_SWEEP, ChannelKind.WHATSAPP): ("Hello,", "NONE", 15.0, 9.0, 0.90, 0.15),
}

_HIGH_FORMALITY_CASUAL_GREETINGS: Final[frozenset[str]] = frozenset({"Hey {First},", "NONE"})
_HIGH_FORMALITY_CASUAL_SIGNOFFS: Final[frozenset[str]] = frozenset({"Cheers,", "Thanks,", "NONE"})


def _normalize_channel_bucket(channel: ChannelKind) -> ChannelKind:
    if channel in {ChannelKind.WHATSAPP, ChannelKind.WHATSAPP_ZIP}:
        return ChannelKind.WHATSAPP
    return ChannelKind.EMAIL


def count_prose_words(text: str) -> int:
    """Count lexical words in `text`."""
    return len(_WORD_RE.findall(text or ""))


def contains_casual_or_slang_markers(text: str) -> tuple[str, ...]:
    """Return any casual/slang lexical markers found in `text`."""
    tokens = [t.lower() for t in _WORD_RE.findall(text or "")]
    found = [tok for tok in tokens if tok in SLANG_OR_CASUAL_MARKERS]
    return tuple(dict.fromkeys(found))


def compute_word_length_band(
    reference_word_count: float,
    *,
    min_ratio: float = StyleLengthMinRatio,
    max_ratio: float = StyleLengthMaxRatio,
) -> tuple[int, int]:
    """Compute `(min_words, max_words)` matching `0.70 * L_r <= words <= 1.30 * L_r` (`PROC-C06`)."""
    l_ref = max(1.0, float(reference_word_count))
    low = max(1, math.floor(min_ratio * l_ref))
    high = max(low, math.ceil(max_ratio * l_ref))
    return low, high


def is_within_word_length_band(
    body_text: str,
    reference_word_count: float,
    *,
    min_ratio: float = StyleLengthMinRatio,
    max_ratio: float = StyleLengthMaxRatio,
) -> bool:
    """Verify `0.70 * L_r <= words(body_text) <= 1.30 * L_r` (`PROC-C06`)."""
    wc = count_prose_words(body_text)
    low, high = compute_word_length_band(
        reference_word_count, min_ratio=min_ratio, max_ratio=max_ratio
    )
    return low <= wc <= high


def select_dominant_recipient_tier(
    recipient_tiers: Sequence[RelationshipTier],
) -> RelationshipTier:
    """Multi-recipient Highest-Formality Dominance (`argmax FormalityRank`, `STEP_04C` § 5.1)."""
    if not recipient_tiers:
        return RelationshipTier.CLIENT
    return max(recipient_tiers, key=lambda t: t.formality_rank)


class StyleSufficientStats(BaseModel):
    """Dirichlet / Beta-Binomial sufficient statistics for a single contact or single cohort."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    sample_count: int = 0
    greeting_counts: dict[str, int] = {}
    signoff_counts: dict[str, int] = {}
    direct_open_successes: int = 0
    bullet_reply_successes: int = 0
    total_words: int = 0
    total_sentence_words: float = 0.0

    def mean_words(self, fallback: float) -> float:
        return (self.total_words / self.sample_count) if self.sample_count > 0 else fallback

    def mean_sentence_length(self, fallback: float) -> float:
        return (self.total_sentence_words / self.sample_count) if self.sample_count > 0 else fallback

    def direct_rate(self, fallback: float) -> float:
        return (self.direct_open_successes / self.sample_count) if self.sample_count > 0 else fallback

    def bullet_rate(self, fallback: float) -> float:
        return (self.bullet_reply_successes / self.sample_count) if self.sample_count > 0 else fallback


class ResolvedStyleProfile(BaseModel):
    """Shrunk Bayesian posterior style profile for drafting (`PROC-C06`)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    target_cohort: RelationshipTier
    channel: ChannelKind
    formality_rank: int
    contact_sample_count: int
    cohort_sample_count: int
    shrinkage_weight_contact: float
    greeting_template: str
    signoff_template: str
    greeting_posterior: dict[str, float]
    signoff_posterior: dict[str, float]
    directness_posterior_mean: float
    bullet_preference_posterior_mean: float
    prefer_bullets: bool
    target_word_count: float
    min_word_band: int
    max_word_band: int
    target_sentence_words: float
    forbid_casual_slang: bool


def extract_message_style_features(body_text: str) -> tuple[str, str, int, float, bool, bool]:
    """Deterministically extract `(greeting, signoff, word_count, avg_sent_len, is_direct, has_bullets)`."""
    cleaned = (body_text or "").strip()
    lines = [ln.strip() for ln in cleaned.splitlines() if ln.strip()]
    first_line = lines[0] if lines else ""
    tail_text = "\n".join(lines[-3:]) if lines else ""

    greeting = "NONE"
    for label, pat in _GREETING_PATTERNS:
        if pat.search(first_line) is not None:
            greeting = label
            break

    signoff = "NONE"
    for label, pat in _SIGNOFF_PATTERNS:
        if pat.search(tail_text) is not None:
            signoff = label
            break

    word_count = max(1, count_prose_words(cleaned))
    sentences = [s.strip() for s in _SENTENCE_SPLIT_RE.split(cleaned) if count_prose_words(s) > 0]
    avg_sent = float(word_count) / max(1, len(sentences))
    is_direct = _CUSHION_OPENING_RE.search(" ".join(lines[:2])) is None
    has_bullets = _BULLET_LINE_RE.search(cleaned) is not None
    return greeting, signoff, word_count, avg_sent, is_direct, has_bullets


def _update_stats_with_message(stats: StyleSufficientStats, body_text: str) -> StyleSufficientStats:
    greeting, signoff, wc, avg_sent, is_direct, has_bullets = extract_message_style_features(body_text)
    g_counts = dict(stats.greeting_counts)
    g_counts[greeting] = g_counts.get(greeting, 0) + 1
    s_counts = dict(stats.signoff_counts)
    s_counts[signoff] = s_counts.get(signoff, 0) + 1
    return StyleSufficientStats(
        sample_count=stats.sample_count + 1,
        greeting_counts=g_counts,
        signoff_counts=s_counts,
        direct_open_successes=stats.direct_open_successes + (1 if is_direct else 0),
        bullet_reply_successes=stats.bullet_reply_successes + (1 if has_bullets else 0),
        total_words=stats.total_words + wc,
        total_sentence_words=round(stats.total_sentence_words + avg_sent, 4),
    )


def _dirichlet_posterior(
    contact_counts: Mapping[str, int],
    n_contact: int,
    cohort_counts: Mapping[str, int],
    n_cohort: int,
    baseline_choice: str,
    all_choices: Sequence[str],
    prior_k: float,
    *,
    forbidden_choices: frozenset[str] = frozenset(),
) -> dict[str, float]:
    """Compute hierarchical Dirichlet-Multinomial posterior `theta*(c, ch)`."""
    permitted = [c for c in all_choices if c not in forbidden_choices]
    if not permitted:
        permitted = [baseline_choice]
    uniform_eps = 0.05

    # Cohort posterior mu_{tier, ch} shrunk gently toward tier baseline
    cohort_alpha_total = prior_k + n_cohort + uniform_eps * len(permitted)
    cohort_mu: dict[str, float] = {}
    for ch in permitted:
        base_mass = prior_k if ch == baseline_choice else 0.0
        obs_c = cohort_counts.get(ch, 0)
        cohort_mu[ch] = (base_mass + obs_c + uniform_eps) / cohort_alpha_total

    # Contact posterior shrunk toward cohort_mu with exact strength K = 5.0:
    # theta* = (n / (n + K)) * p_hat_contact + (K / (n + K)) * cohort_mu
    w_contact = n_contact / (n_contact + prior_k) if (n_contact + prior_k) > 0 else 0.0
    w_prior = 1.0 - w_contact

    valid_contact_total = sum(v for k, v in contact_counts.items() if k in permitted)
    posterior: dict[str, float] = {}
    for ch in permitted:
        p_hat = (
            (contact_counts.get(ch, 0) / valid_contact_total)
            if valid_contact_total > 0
            else cohort_mu[ch]
        )
        posterior[ch] = round(w_contact * p_hat + w_prior * cohort_mu[ch], 6)

    total_p = sum(posterior.values())
    if total_p > 0:
        posterior = {k: round(v / total_p, 6) for k, v in posterior.items()}
    return posterior


class BayesianCohortStyleProfiler:
    """Cohort-partitioned hierarchical Bayesian style profiler (`PROC-C06`).

    Hard Invariant: Updating contact `c` in cohort `tau_a` NEVER reads or mutates
    any cohort `tau_b != tau_a` or any contact `c' != c`.
    """

    def __init__(
        self,
        *,
        prior_strength_k: float = BayesianPriorStrengthK,
        cohort_stats: Mapping[tuple[RelationshipTier, ChannelKind], StyleSufficientStats] | None = None,
        contact_stats: Mapping[tuple[str, ChannelKind], StyleSufficientStats] | None = None,
    ) -> None:
        self._k: float = float(prior_strength_k)
        self._cohort_stats: dict[tuple[RelationshipTier, ChannelKind], StyleSufficientStats] = (
            {k: v.model_copy(deep=True) for k, v in cohort_stats.items()}
            if cohort_stats is not None
            else {}
        )
        self._contact_stats: dict[tuple[str, ChannelKind], StyleSufficientStats] = (
            {k: v.model_copy(deep=True) for k, v in contact_stats.items()}
            if contact_stats is not None
            else {}
        )

    def get_cohort_stats(
        self,
        tier: RelationshipTier,
        channel: ChannelKind = ChannelKind.EMAIL,
    ) -> StyleSufficientStats:
        ch = _normalize_channel_bucket(channel)
        return self._cohort_stats.get((tier, ch), StyleSufficientStats())

    def get_contact_stats(
        self,
        contact_id: str,
        channel: ChannelKind = ChannelKind.EMAIL,
    ) -> StyleSufficientStats:
        ch = _normalize_channel_bucket(channel)
        return self._contact_stats.get((contact_id, ch), StyleSufficientStats())

    def observe_sent_message(
        self,
        *,
        contact_id: str,
        tier: RelationshipTier,
        body_text: str,
        channel: ChannelKind = ChannelKind.EMAIL,
    ) -> tuple[StyleSufficientStats, StyleSufficientStats]:
        """Update `(contact_id, channel)` and `(tier, channel)` ONLY (`0` cross-cohort bleed)."""
        if not (body_text or "").strip():
            return self.get_contact_stats(contact_id, channel), self.get_cohort_stats(tier, channel)

        ch = _normalize_channel_bucket(channel)
        c_key = (contact_id, ch)
        t_key = (tier, ch)

        updated_contact = _update_stats_with_message(
            self._contact_stats.get(c_key, StyleSufficientStats()), body_text
        )
        updated_cohort = _update_stats_with_message(
            self._cohort_stats.get(t_key, StyleSufficientStats()), body_text
        )
        self._contact_stats[c_key] = updated_contact
        self._cohort_stats[t_key] = updated_cohort
        return updated_contact, updated_cohort

    def resolve_style(
        self,
        *,
        contact_id: str | None = None,
        recipient_tiers: Sequence[RelationshipTier],
        channel: ChannelKind = ChannelKind.EMAIL,
        inbound_reference_words: int | None = None,
    ) -> ResolvedStyleProfile:
        """Compute `theta*(c, ch)` with Highest-Formality Dominance on multi-recipient threads."""
        ch = _normalize_channel_bucket(channel)
        dominant_tier = select_dominant_recipient_tier(recipient_tiers)
        is_multi_recipient = len(recipient_tiers) > 1
        rank = dominant_tier.formality_rank
        forbid_casual = rank >= RelationshipTier.CLIENT.formality_rank

        base_greet, base_signoff, base_words, base_sent, base_direct, base_bullet = (
            _COHORT_BASELINE_PRIORS.get(
                (dominant_tier, ch),
                ("Hello {First},", "Best regards,", 70.0, 15.0, 0.75, 0.45),
            )
        )

        cohort_st = self._cohort_stats.get((dominant_tier, ch), StyleSufficientStats())
        # On multi-recipient threads where dominant_tier overrode a lower-tier contact, never pull casual contact stats
        contact_st = (
            self._contact_stats.get((contact_id, ch), StyleSufficientStats())
            if (contact_id is not None and not is_multi_recipient)
            else StyleSufficientStats()
        )

        n_c = contact_st.sample_count
        n_t = cohort_st.sample_count
        k = self._k
        w_contact = n_c / (n_c + k)
        w_prior = k / (n_c + k)

        # Cohort empirical means shrunk toward tier baseline
        w_cohort = n_t / (n_t + k)
        mu_words = w_cohort * cohort_st.mean_words(base_words) + (1.0 - w_cohort) * base_words
        mu_sent = w_cohort * cohort_st.mean_sentence_length(base_sent) + (1.0 - w_cohort) * base_sent
        mu_direct = w_cohort * cohort_st.direct_rate(base_direct) + (1.0 - w_cohort) * base_direct
        mu_bullet = w_cohort * cohort_st.bullet_rate(base_bullet) + (1.0 - w_cohort) * base_bullet

        # Exact STEP_04C § 5.1 shrinkage: theta*(c, ch) = (n/(n+5))*theta_hat + (5/(n+5))*mu_{tier,ch}
        shrunk_words = w_contact * contact_st.mean_words(mu_words) + w_prior * mu_words
        shrunk_sent = w_contact * contact_st.mean_sentence_length(mu_sent) + w_prior * mu_sent
        shrunk_direct = w_contact * contact_st.direct_rate(mu_direct) + w_prior * mu_direct
        shrunk_bullet = w_contact * contact_st.bullet_rate(mu_bullet) + w_prior * mu_bullet

        all_greetings = [g for g, _ in _GREETING_PATTERNS] + ["NONE"]
        all_signoffs = [s for s, _ in _SIGNOFF_PATTERNS] + ["NONE"]

        forbidden_g = _HIGH_FORMALITY_CASUAL_GREETINGS if (forbid_casual and ch == ChannelKind.EMAIL) else frozenset()
        forbidden_s = _HIGH_FORMALITY_CASUAL_SIGNOFFS if (forbid_casual and ch == ChannelKind.EMAIL) else frozenset()

        greet_post = _dirichlet_posterior(
            contact_counts=contact_st.greeting_counts,
            n_contact=n_c,
            cohort_counts=cohort_st.greeting_counts,
            n_cohort=n_t,
            baseline_choice=base_greet,
            all_choices=all_greetings,
            prior_k=k,
            forbidden_choices=forbidden_g,
        )
        sign_post = _dirichlet_posterior(
            contact_counts=contact_st.signoff_counts,
            n_contact=n_c,
            cohort_counts=cohort_st.signoff_counts,
            n_cohort=n_t,
            baseline_choice=base_signoff,
            all_choices=all_signoffs,
            prior_k=k,
            forbidden_choices=forbidden_s,
        )

        best_greeting = max(greet_post.items(), key=lambda kv: kv[1])[0]
        best_signoff = max(sign_post.items(), key=lambda kv: kv[1])[0]

        ref_length = (
            float(inbound_reference_words)
            if (inbound_reference_words is not None and inbound_reference_words > 0 and not is_multi_recipient)
            else shrunk_words
        )
        min_band, max_band = compute_word_length_band(ref_length)

        return ResolvedStyleProfile(
            target_cohort=dominant_tier,
            channel=ch,
            formality_rank=rank,
            contact_sample_count=n_c,
            cohort_sample_count=n_t,
            shrinkage_weight_contact=round(w_contact, 6),
            greeting_template=best_greeting,
            signoff_template=best_signoff,
            greeting_posterior=greet_post,
            signoff_posterior=sign_post,
            directness_posterior_mean=round(shrunk_direct, 6),
            bullet_preference_posterior_mean=round(shrunk_bullet, 6),
            prefer_bullets=shrunk_bullet >= 0.50,
            target_word_count=round(ref_length, 2),
            min_word_band=min_band,
            max_word_band=max_band,
            target_sentence_words=round(shrunk_sent, 2),
            forbid_casual_slang=forbid_casual,
        )

    def export_cohort_priors_dict(self) -> dict[str, Any]:
        """Serialize cohort statistics for `mo2_user_profiles.cohort_style_priors_enc`."""
        out: dict[str, Any] = {}
        for (tier, ch), st in self._cohort_stats.items():
            out[f"{tier.value}:{ch.value}"] = st.model_dump(mode="json")
        return out

    @classmethod
    def from_cohort_priors_dict(
        cls,
        raw: Mapping[str, Any],
        *,
        prior_strength_k: float = BayesianPriorStrengthK,
    ) -> BayesianCohortStyleProfiler:
        """Restore `BayesianCohortStyleProfiler` from decrypted `cohort_style_priors`."""
        restored: dict[tuple[RelationshipTier, ChannelKind], StyleSufficientStats] = {}
        for key, payload in raw.items():
            if ":" not in key or not isinstance(payload, Mapping):
                continue
            t_raw, ch_raw = key.split(":", 1)
            try:
                tier = RelationshipTier(t_raw)
                ch = ChannelKind(ch_raw)
                restored[(tier, ch)] = StyleSufficientStats.model_validate(dict(payload))
            except Exception:
                continue
        return cls(prior_strength_k=prior_strength_k, cohort_stats=restored)


def format_greeting_line(greeting_template: str, recipient_display_name: str) -> str:
    """Render `{Name}` / `{First}` placeholders in `greeting_template`."""
    if greeting_template == "NONE" or not greeting_template.strip():
        return ""
    clean_name = " ".join((recipient_display_name or "").strip().split())
    if not clean_name:
        return greeting_template.replace("{Name}", "there").replace("{First}", "there")
    if "@" in clean_name:
        local = clean_name.split("@", 1)[0].strip()
        humanized = " ".join(
            tok.capitalize() for tok in re.split(r"[._\-+]+", local) if tok and not tok.isdigit()
        )
        full_name = humanized or "there"
        first_name = humanized.split()[0] if humanized.split() else "there"
    else:
        full_name = clean_name
        first_name = clean_name.split()[0]
    return greeting_template.replace("{Name}", full_name).replace("{First}", first_name)


def resolve_owner_display_name(
    *,
    explicit_full_name: str = "",
    self_aliases: Sequence[str] = (),
    current_title: str = "",
) -> str:
    """Resolve owner's human display name (+ optional real title) for email sign-offs."""
    clean_explicit = " ".join((explicit_full_name or "").strip().split())
    human_name = ""
    if clean_explicit and clean_explicit.lower() not in {
        "account owner",
        "system administrator",
        "devops",
    }:
        human_name = clean_explicit
    else:
        for raw_alias in self_aliases:
            alias = raw_alias.strip()
            if "@" in alias and not alias.startswith("+"):
                local = alias.split("@", 1)[0].strip()
                parts = [
                    tok.capitalize()
                    for tok in re.split(r"[._\-+]+", local)
                    if tok and not tok.isdigit()
                ]
                if parts:
                    human_name = " ".join(parts)
                    break

    clean_title = " ".join((current_title or "").strip().split())
    has_real_title = bool(
        clean_title
        and clean_title.lower() not in {"account owner", "owner", "user"}
    )
    if human_name and has_real_title and clean_title.lower() not in human_name.lower():
        return f"{human_name}\n{clean_title}"
    return human_name


proc_c06_style_profiler = BayesianCohortStyleProfiler

__all__ = [
    "SLANG_OR_CASUAL_MARKERS",
    "StyleSufficientStats",
    "ResolvedStyleProfile",
    "BayesianCohortStyleProfiler",
    "domain_of",
    "count_prose_words",
    "contains_casual_or_slang_markers",
    "compute_word_length_band",
    "is_within_word_length_band",
    "select_dominant_recipient_tier",
    "extract_message_style_features",
    "format_greeting_line",
    "resolve_owner_display_name",
    "proc_c06_style_profiler",
]
