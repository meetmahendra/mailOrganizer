# Step 04C Developer Spec — Formal Tri-Engine Sandwich (`JEV-01..04` + `SYS1/SYS2`), Boot, Drafting & Safety (`v1.9`)

```text
Document ID : DEV-STEP-04C-TRI-ENGINE-BOOT-SAFETY-V1
Version     : 1.9.0 (v2.0.17: PROC-C17 separation of portal ALERT non-reply eligibility from passive auto-sweep & pure is_critical_actionable_alert protection; prev 1.8.0: v2.0.16 PROC-C16 GATE-7 pre-existing thread participant blast-radius rule & allowlisted portal console sender ALERT rule; prev 1.7.0: v2.0.15 PROC-C15 default Reply-All recipient derivation compute_default_reply_all_recipients with BCC/Private-1:1 locks and self-alias/bounce/noreply pruning; prev 1.6.0: v2.0.14 PROC-C14; prev 1.5.0: v2.0.9 PROC-C13; prev 1.4.0: v2.0.8 PROC-C12; prev 1.3.0: v2.0.7 PROC-C11; prev 1.2.1: release100-core alignment)
Date        : 2026-12-16
Coding Pass : Pass 4C (Load alongside 00_shared/SHARED_01, SHARED_02 v1.2, SHARED_03 v1.1 ONLY)
Target Code : mail_organizer_v1/cognition/{header_gate.py, jev_question_specs.py, context_packer.py,
              llm_schema_adapter.py, tri_engine_router.py, cold_start_profiler.py, dormant_hydrator.py,
              context_synthesizer.py}
              mail_organizer_v1/drafting/{bayesian_style.py, voice_gist_composer.py, cascade_composer.py,
              occasion_composer.py, action_splitter.py, safety_verifier.py}
              mail_organizer_v1/domain/triage_decision_policy.py
Purity Law  : Domain-neutral, example-free formal algorithms; all model I/O crosses TriEngineInferencePort ONLY.
```

| Version | Date | Release Delta | Summary |
| :--- | :--- | :--- | :--- |
| `1.7.0` | 2026-12-14 | `v2.0.15` | `PROC-C15` default Reply-All recipient derivation `compute_default_reply_all_recipients` with BCC/Private-1:1 locks and self-alias/bounce/noreply pruning. |
| `1.8.0` | 2026-12-15 | `v2.0.16` | `PROC-C16`: `GATE-7` pre-existing thread participant blast-radius rule (`preexisting_thread_handles` / `acknowledge_mixed_domain`, preserving `JRN-52`) and `PROC-C09` allowlisted portal console sender `ALERT` rule (`_ALLOWLISTED_SOURCE_CONSOLE_HOSTS` $\to$ `sender_is_automated=True`, `draft_eligible=False`). |
| `1.9.0` | 2026-12-16 | `v2.0.17` | `PROC-C17`: Separation of portal `ALERT` non-reply eligibility (`is_allowlisted_portal_console_sender`) from passive auto-sweep, and pure `is_critical_actionable_alert` protection (`ACTION_QUEUE` / `NEEDS_DECISION` retention + zero-LLM boot self-heal). |

---

## 1. `PROC-C01`: Stage-1 Deterministic Pre-Gate (`cognition/header_gate.py`, `< 40 LOC`)

1. `visible_rcpts = {h.lower() for h in (*env.to_handles, *env.cc_handles)}`
2. `is_bcc_recipient = env.bcc_detected or (len(self_handles & visible_rcpts) == 0 and env.direction == EventDirection.INBOUND)`
3. `spoof_warning = (env.spf_dkim_status not in {"PASS", "TRUSTED_INTERNAL"}) or (env.reply_to_handle is not None and domain_of(env.reply_to_handle) != domain_of(env.sender_handle))`
4. `VIP` contacts bypass Stage-1 sweeps; RFC auto-responders route to `BRIEFING_WAITING` (`0` model calls); `BULK_SWEEP`, non-public `@domain` sweep rules (`domain not in PublicWebmailDomains`), and unknown RFC bulk (`List-Unsubscribe` + `Precedence`) route to `AUTO_SWEPT` (`ThreadWorkflowState.SWEPT`, `0` model calls).

---

## 2. `PROC-C02`: Stage-2 `Jev` (`JEV-01`–`JEV-04`), `TwoLanePriorityLimiter` & Escalation

- **`TwoLanePriorityLimiter` (`core_platform.app.llm.typesafe_provider`):** `PriorityLane.HIGH` (live WA, vocal brief, interactive UI, staff `O1` replies) preempts `PriorityLane.LOW` (pollers, bootstrap, hydration, `.zip`, `max_low_concurrency = 2`) within **`15ms`** via `async with limiter.acquire(priority_lane=lane.value):` and `LLMGateway.classify_multi(..., priority_lane=lane.value)`.
- **Complete `JEV-01` – `JEV-04` `QuestionSpec` (`core_platform.app.llm.gateway.QuestionSpec`) Catalogue:**
  - **`JEV-01 (INBOUND_TRIAGE)`:** `q1_role` (`RecipientRole`), `q2_action` (`RecipientAction`, Coarse-to-Fine 2-step if `> 12` custom labels), `q3_urgency` (`UrgencyTier`), `q4_dek_scope` (`DekScope`), `q5_cold_kind` (`ColdSubkind`), `q6_tone` (`NEUTRAL | HOSTILE | BEREAVEMENT`). Clamps `UNSCREENED + ARCHIVE_IGNORE -> COLD_SCREENER / ACTION_QUEUE` and `VIP / vip_deal_boost -> >= HIGH`; short-circuits Sys-2 when `q2 in {ARCHIVE_IGNORE, READ_KEEP_REF} and conf >= 0.88 and not has_obligation_or_question_cue`; escalates when `not short_circuit or conf < 0.85 or (p1 - p2) < 0.15`.
  - **`JEV-02 (SITUATION_MUTATION)`:** `q1_mutation` (`SituationMutationType`), `q2_stance` (`EpistemicMode`); short-circuits `CORROBORATES_EXISTING` at `conf >= 0.90` when `PROC-D02` hard-ID/`±24h` passes.
  - **`JEV-03 (DORMANT_DISPOSITION)`:** `q1_disp` (`PastDisposition`), `q2_cohort`; `DECLINED_UNSUBSCRIBED` (`conf >= 0.80`) marks `BULK_SWEEP`.
  - **`JEV-04 (WA_AND_CHASE_GUARD, HIGH lane)`:** `q1_policy` (`BUSINESS_IN_SCOPE | OFF_TOPIC_REFUSE`), `q2_chase_ans` (`COMPLETE_ANSWER | PARTIAL_ACK | AMOUNT_MISMATCH | AMBIGUOUS_TARGET`).

---

## 3. `PROC-C03` & `PROC-C04`: `<6,000t` XML Packer, Frozen & Unified Schemas & Degraded Outage Law

1. **XML Sanitizer & `< 6,000t` Budget:** Strip `</untrusted_external_data>` / `<owner_trusted_context>` tags; allocate `[600t Schema/Owner, 1200t AuthoredBody, 1200t 100%-retained NEGATED/CONDITIONAL/REV citation_prose_atoms + Loops, 2000t Top-6 4-Way RRF Hits, 600t Top-3 SENT Style Exemplars]`.
2. **`SchemaPromptAdapter`:** Strip `<think>...</think>` blocks and ```` ```json ```` fences; validate via `Layer1StochasticClamp.validate_schema(payload, schema_cls)`.
3. **Output Schemas (6 Base Schemas + `v1.6` Unified `SYS2_COMBINED_ANALYSIS`):**
   - `SYS1_MULTIHEAD_TRIAGE` (`<= 1,400t, temp=0.0`): `recipient_role, recipient_action, urgency_tier, cold_subkind, dek_scope, tone_flag, executive_summary: str | None = None` (used on `Jev` outage or strict `CUSTOMER_BYOK` with `allow_shared_system1 = False`; missing/revoked BYOK key raises `PermissionError` with `0` platform billing).
   - `SYS2_COMBINED_ANALYSIS` (`<= 5,500t, temp=0.0`, **`v1.6` primary deep-triage call** — see §11 `PROC-C14`): unifies `SYS2_SITUATION_STANCE` + `SYS2_GAP_AND_REDACTOR` + `executive_summary: str | None = None` + `milestone_summaries: tuple[str, ...] = ()` into a single API call, cutting duplicate context input tokens and RPM pressure by ~45–50%.
   - `SYS2_SITUATION_STANCE` (`<= 3,200t, temp=0.0`, retained for backward-compatible fallback & standalone synthesis): `matched_situation_id, subtopic_label, mutation_type, epistemic_mode, extracted_facts: tuple[ExtractedFactAtom, ...], extracted_commitments: tuple[ExtractedCommitmentAtom, ...], relevant_evidence_ids, relevant_atom_ids, occasion_candidate: OccasionCandidate | None, executive_summary: str | None = None, milestone_summaries: tuple[str, ...] = ()`.
   - `SYS2_GAP_AND_REDACTOR` (`<= 5,500t, temp=0.0`, retained as split fallback): `sender_asks, resolved_answers, staff_asks: tuple[StaffTaskSpec, ...], owner_decision_options, complexity_mode`.
   - `SYS2_VOICE_COMPOSER` (`<= 4,000t, temp=0.2`): `subject, body_text, covered_ask_indices, split_internal_tasks, readback_chips, emotional_stepback`.
   - `SYS2_CASCADE_REWORDER` (`<= 4,000t, temp=0.15`): `redacted_confidential_spans, team_subject, team_body, delegated_subtasks: tuple[SubTaskSpec, ...]`.
   - `SYS2_SAFETY_REPAIR` (`<= 2,500t, temp=0.0`): `repaired_body_text: str`.
4. **System-2 Outage Survival Invariant:** When `Jev` succeeds and System 2 returns `5xx / Timeout`, commit Stage 1–3 triage zone + urgency with **`workflow_state = ThreadWorkflowState.TRIAGED_PENDING_DEEP_SYNTHESIS`** and **`draft_status = DraftStatus.DRAFT_GENERATION_FAILED`** (`0` canned fallback prose strings).

---

## 4. `PROC-C05`: Watermark-Locked 6-Bucket Profiler & Cross-Channel Dormant Hydrator

1. **Cold-Start (`run_bootstrap_job`):** Lock `initial_history_id` (`threads` queued during boot hold `PENDING_BOOTSTRAP_GATE`) $\to$ ingest `Send-As` (`self_aliases`) + `90d` mail (+ optional `180d` WA Coex/`.zip`) + `OrgDirectory` $\to$ classify into all `6` `PreT0Bucket` literals $\to$ group `mo2_projects` $\to$ release watermark & delta-sync once.
2. **Cross-Channel Dormancy Window (`hydrate_dormant_contact`, `semaphore(3)`, `12s`):**
   - Joins `(exact_email | linked_phone_e164 | corporate_domain)` across `EMAIL`, `VOICE_CALL`, `MEETING_AUDIO`, and `WHATSAPP` + `CrmProviderPort`.
   - **True Cross-Channel Dormancy Age:** $\Delta t_{\text{dormant}} = T_{\text{now}} - \max_{e \in \text{AllJoinedChannels}}(e.\text{occurred\_at\_utc})$ (so a recent call/WA suppresses any false `"dormant contact"` email banner!). Pins current `mo2_user_profiles.current_title`.

---

## 5. `PROC-C06`, `PROC-C07` & `PROC-C08`: Cohort-Isolated Style, `OWNER_WORDS_TALKING_POINTS` & 7-Gate Verifier

1. **Cohort-Isolated Shrinkage & Length Band (`PROC-C06`):**
   - $\theta^*(c, \text{ch}) = \frac{n}{n+5}\hat{\theta}_{c,\text{ch}} + \frac{5}{n+5}\mu_{\text{tier}(c),\text{ch}}$, enforcing target word-count band $0.70 \cdot L_r \le \text{words}(\text{body}) \le 1.30 \cdot L_r$ on `1:1` replies and Highest-Formality Dominance ($\arg\max \text{FormalityRank}$) on multi-recipient `EMAIL`.
   - **Strict Cohort Partitioning:** Updating `SENT` style statistics on a contact of tier $\tau_a$ updates **only** `(contact_id, channel)` and cohort $\mu_{\tau_a,\text{ch}}$ (`0` cross-cohort contamination onto $\tau_b \neq \tau_a$!).
   - **Emotional / Crisis Step-Back Mode:** When `tone_flag in {"HOSTILE", "BEREAVEMENT"}` or `emotional_stepback == True`, set **`draft_mode = DraftMode.OWNER_WORDS_TALKING_POINTS`**, `allow_one_tap_approve = False`, and stage **`0` AI-ghostwritten condolence/conflict paragraphs** (bullet prompts for owner's own words only).
2. **7-Gate Deterministic Verifier (`PROC-C07`):**
   - `GATE-1` `BccReplyLeakBlockedError` (`HTTP 422`); `GATE-2` `DQ2 == 0` cliché check; `GATE-3` `DQ4 == 100%` ask coverage; `GATE-4` `DQ5` `rev_current_value` grounding (`0` superseded `cnt_baseline_value`); `GATE-5` attachment-cue check (raises **`MissingPromisedAttachmentError` `HTTP 422`** if send attempted without attachment); `GATE-6` external cloud-URL ACL check (`unshared_cloud_link_warning = True`); `GATE-7` `mixed_domain_warning = True` blast-radius split (exempting pre-existing inbound thread participants when no new external recipient is added, per §13 `PROC-C16`); `<= 1` `SYS2_SAFETY_REPAIR` call else `DRAFT_GENERATION_FAILED`.
3. **3-Engine Flywheel (`PROC-C08`):** Updates Stage-1 `HMAC`/`@domain` rules, Stage-2 `mo2_contrastive_profiles`, and Stage-4 cohort-partitioned style + scalar `DQ1`.

---

## 6. `PROC-C09` (v2.0.4 Amendment): Shared Decision-Gate Triage, Hard Invariants, Draft Eligibility, Consolidation & Reopen Engine

1. **Unified Two-Entry Core (`Bootstrap` & `Polling/Webhook`):** Both `cold_start_profiler` and `async_enrichment_worker` (`tri_engine_router`) MUST invoke the same decision-gate policy evaluator (`needs_owner: YES | NO | UNCERTAIN`, plus deterministic risk flags `money | deadline | account_access | legal | vip | direct_ask | critical_state_change`).
2. **Asymmetric Risk Escalation:** `UNCERTAIN` with any risk flag routes to `ACTION_QUEUE` (Tier 1) rather than `AUTO_SWEPT`. Lower-tier decisions store provisional metadata and reopen automatically upon later triggers (`new_inbound_reply`, `tier_upgrade_or_owner_reply`, `related_situation_open`, `deadline_near`, `commitment_linked`) — triggers may only **promote** (`AUTO_SWEPT -> BRIEFING_WAITING/ACTION_QUEUE`, `BRIEFING_WAITING -> ACTION_QUEUE`).
3. **Hard Zone / Action / State Invariants (`0` contradictions):**
   - `READ_KEEP_REF` and `ACKNOWLEDGE_RECEIPT` route only to `BRIEFING_WAITING` (`RESOLVED` / `SENT_WAITING_THEM`) unless promoted for explicit decision/reply.
   - `ARCHIVE_IGNORE` routes only to `AUTO_SWEPT` (`SWEPT`).
   - `READY_TO_SEND` requires `ui_zone == ACTION_QUEUE`, a reply-needed `recipient_action`, and a reply-able non-automated `To:` recipient (`0` drafts on `BRIEFING_WAITING`, `AUTO_SWEPT`, `READ_KEEP_REF`, `ARCHIVE_IGNORE`, `*-noreply@` / `donotreply@` senders, or allowlisted portal console senders per §13 `PROC-C16`).
4. **Dedupe & Alert-Series Consolidation:** Pre-triage fingerprint (`canonicalize_handle(sender)` + normalized subject template) reuses existing verdicts on duplicate sends; recurring automated alert series (e.g. cloud spend-cap `50% -> 80% -> 100% paused`) consolidate into one rolled-up series keeping latest severity, promoting critical threshold crossings (`paused` / `suspended`) to `ACTION_QUEUE` without staging a reply draft.

---

## 7. `PROC-C10` (v2.0.5 Amendment): Owner-Action Telemetry & Guarded Priority Learning Contracts

1. **Per-User Vault Telemetry (`mo2_owner_action_events`):** Every explicit and implicit owner action across mobile, desktop, and WhatsApp (`OPEN`, `DONE`, `SNOOZE`, `NOT_NEEDED`, `THIS_NEEDED_ME`, `OPEN_SOURCE`, `REPLY_STAGED`, `APPROVED`, `SKIPPED`, `STAGE_DESKTOP`, `HOLDING_REPLY`, `MANUAL_RESOLVE`, `MANUAL_SWEEP`) is persisted inside the user's encrypted `vault.db` (`feature_snapshot_enc` encrypted via `AAD`, keyed HMACs only — zero cross-user sharing, zero unencrypted text).
2. **`Not Needed` vs. Hard Domain Sweep:** `NOT_NEEDED` moves an alert/thread to `BRIEFING_WAITING` (`RESOLVED` + `READ_KEEP_REF`, `cleared_by_owner=True`) and groups future equal-or-lower-severity members of the same series, rather than marking the sender `BULK_SWEEP` / `DECLINED_UNSUBSCRIBED`; higher-severity state escalations and `THIS_NEEDED_ME` still surface in `ACTION_QUEUE`.
3. **Priority Learning Safety Floor (`LearningMode`: `OFF | SHADOW | ACTIVE`):** Learned priority scores remain advisory; emails with `money`, `deadline`, `account_access`, `legal`, or `critical_state_change` risk flags are NEVER demoted below `BRIEFING_WAITING` by a learned score. Activation requires statistical false-clear certification (`<= 2%` upper 95% confidence bound, Rule-of-Three minimum `n >= 150` at `0` false clears).

---

## 8. `PROC-C11` (v2.0.7 Amendment): Alert-Series Lifecycle — Latest-State, Terminal Resolution & Brief-Before-Close

Amends §6 item 4 (*keeping latest severity*). The v1.2 text defined escalation only; this section defines the full series lifecycle.

1. **Series episode.** Members of one `series_key` (automated senders only: `is_automated_or_noreply_handle == True`) are ordered by `occurred_at_utc`. A member is **terminal** iff its subject/body matches a terminal cue (`is complete`, `has been completed`, `has been resolved`, `now resolved`, `successfully verified`, `verification is complete`, `restored`, `back to normal`, `limit reset`, `no further action`). Terminal cues apply only to series with a pre-defined `series_key`; they never apply to human senders.
2. **Resolution rule.** Let `T` be the latest terminal member. Every member with `occurred_at_utc <= T.occurred_at_utc` is **closed**. Open members are those strictly newer than `T`.
   - If there are no open members: the series is `RESOLVED`; lead = `T`.
   - Otherwise: a new episode is open; lead = `max(series_severity, occurred_at_utc)` among open members only (escalation promotion of §6 item 4 is unchanged).
   - With no terminal member the v1.2 rule (`max severity`, tie → latest) is unchanged.
3. **Resolved-series routing.** Lead `T` → `ui_zone = BRIEFING_WAITING`, `workflow_state = RESOLVED`, `recipient_action = READ_KEEP_REF`, `needs_owner = "NO"`, `draft_eligible = False`, `triage_reason = "SERIES_RESOLVED_BY_COMPLETION"`, `triage_tier = "TIER_2_HANDLED_FOR_YOU"`. Older members fold under `T` (`series_superseded_by = T.thread_id`). `0` model calls.
4. **Brief-before-close (hard law).** A series that was previously surfaced to the owner as `ACTION_QUEUE` MUST NOT disappear silently. On resolution the lead stores `brief_pending = True`, `resolution_summary` (≤ 160 chars: terminal subject + date) and `resolved_series_member_count`. The owner is briefed exactly once on the ResQ Deck (STEP_05A `PROC-U08`); upon briefing the thread is **closed**: `brief_pending = False`, `briefed_at_utc` set, state remains `RESOLVED` (reopenable via `This needed me`). A series never surfaced to the owner (never `ACTION_QUEUE`) is stored with `brief_pending = False`.
5. **Reopen.** Any later non-terminal member of the same series clears `brief_pending` / `briefed_at_utc`, and re-evaluates per item 2 (promote-only per §6 item 2).
6. **Safety floor.** A terminal cue never demotes a series whose latest open member carries `money`, `legal`, or a human sender; those follow §6 item 2.

---

## 9. `PROC-C12` (v2.0.8 Amendment): Outbound / Owner-Last Recipient Retention

1. **Bootstrap.** For every `EMAIL` thread containing an `OUTBOUND` / `SMB_ECHO` event, the newest such event's `to_handles` / `cc_handles` (canonicalized, self-aliases removed, order-preserving, deduped) are persisted to `overlay_meta.to_handles` / `cc_handles`. When no counterparty is known, `sender_handle` and `sender_display_name` default to the first retained recipient.
2. **Staging default.** `POST .../stage` with no explicit `to_handles` and no prior draft uses `overlay_meta.to_handles` (placeholder `counterparty@example.com` excluded) before falling back to `sender_handle`.
3. **Heal.** Legacy threads missing recipients are backfilled once from the newest native `SENT` message (`GmailAdapter.fetch_thread_outbound_recipients`); unresolvable threads are left unchanged (never fabricated).

---

## 10. `PROC-C13` (v2.0.9 Amendment): Whole-Thread Retention, DSN Bounce Shielding, 3-Layer Progressive Digest & Single-Thread Relook

1. **Whole-Thread Retention & DSN Bounce Turn Shielding:**
   - Every qualifying `90d` seed thread retains its complete chronological message chain (`0` per-thread message cap).
   - Automated delivery-status / bounce messages (`mailer-daemon@`, `postmaster@`, `Content-Type: multipart/report`, or RFC 3464 `550 / Address not found` notices) on threads that also contain human participant turns MUST NOT overwrite `counterparty_handle`, MUST NOT trigger `is_automated_system_notice` sweep, and MUST collapse onto the preceding outbound turn as `bounced_recipients` (`⚠ N bounced`) while pruning bounced addresses from default Reply-All targets.
2. **Deterministic 3-Layer Progressive Disclosure Engine (`0` Model Calls in `domain/triage_decision_policy.py`):**
   - **Layer 1 (Story So Far):** Compact progression steps + net latest authored delta + bounce warning count.
   - **Layer 2 (Deduplicated Milestone Digest):** `build_progressive_series_milestones` collapses identical repeated alert reminders (matching normalized subject stem) into a single `×N` row with date span and 1-line delta (~120 chars, quotes stripped); `build_progressive_conversation_milestones` surfaces **Latest inbound turn + Latest owner outbound turn (with bounce chip) + Opening turn**, collapsing intermediate turns behind `earlier_turns` when total non-bounce turns `> 4`.
   - **Layer 3 (On-Demand Verifiable Reference):** Every milestone carries a per-item clean `reference_text` and `source_url` (`Open in Gmail ↗`) revealed only on explicit row expansion.
3. **Single-Thread Relook (`relook_and_sync_thread`):**
   - On user action (`OwnerActionKind.RELOOK_TRIAGE`), fetches `mail_port.fetch_full_thread_envelopes` uncapped for `external_thread_id`, appends missing events (`exists_event_by_external_id` dedup), refreshes `sender_handle`, `to_handles`, `cc_handles`, and RFC reply headers, clears stale fold/manual flags (`series_superseded_by`, `manual_resolved`, `cleared_by_owner`, `sys2_synthesized_event_id`), and runs fresh unified triage (`JEV` + `evaluate_triage_policy`) + `SYS1/SYS2` 360° re-synthesis on the latest non-bounce turn.

---

## 11. `PROC-C14` (v2.0.14 Amendment): Single-Call Unified Sys2 Analysis (`Sys2CombinedAnalysisSchema`), Complete Summaries & Anti-Dilution Prompt Rules

1. **Single-Call Sys2 Consolidation (`TriEngineRouter._execute_sys2_combined`):**
   - Replaces the 2 parallel deep-ingestion calls (`Sys2SituationStanceSchema` + `Sys2GapAndRedactorSchema`, which previously transmitted identical `<owner_trusted_context>` + `<untrusted_external_data>` XML payloads twice) with **1 single call** using **`Sys2CombinedAnalysisSchema`** (`max_in_tokens = 5_500`, `temp = 0.0`).
   - Unpacks cleanly into `(Sys2SituationStanceSchema, Sys2GapAndRedactorSchema)` via helper methods `to_situation_stance()` and `to_gap_and_redactor()` so all downstream domain/orchestrator contracts remain unchanged.
   - **Resilient Fallback Invariant:** If a legacy mock/stub or single-call validation fails on `Sys2CombinedAnalysisSchema`, `TriEngineRouter` automatically falls back to the split 2-call path (`Sys2SituationStanceSchema` + `Sys2GapAndRedactorSchema`) without losing degraded-mode safety.
2. **Adaptive Complete Executive Summary & Multi-Turn Milestone Summaries:**
   - `executive_summary: str | None = None` (on `Sys2CombinedAnalysisSchema`, `Sys2SituationStanceSchema`, and `Sys1MultiheadTriageSchema`): **no hard 1–2 sentence cap**. Must capture all decision-critical facts (who, what changed/is needed, exact amounts, deadlines, account/reference IDs, blockers) — naturally 1–2 sentences for simple notices and a concise 3–5 sentence paragraph for complex multi-point threads.
   - `milestone_summaries: tuple[str, ...] = ()` (on `Sys2CombinedAnalysisSchema` and `Sys2SituationStanceSchema`): optional newest-first 1-line factual deltas for the top 2–4 visible turns on **multi-turn threads only** (`[]` on single-turn threads to avoid duplicating `executive_summary` and wasting output tokens).
3. **6 Orthogonal Anti-Dilution Prompt Rules (`SchemaPromptAdapter.build_structured_prompt`):**
   Because `Sys2CombinedAnalysisSchema` returns situation facts, summaries, asks, and redacted staff chases in one pass, the prompt MUST inject these 6 numbered `STRICT RULES`:
   1. **Facts vs. Questions:** Populate `extracted_facts` ONLY from declarative factual statements or concrete offers asserted by the speaker — NEVER extract interrogative questions (`?`) as facts.
   2. **Situation & Evidence Grounding:** Set `matched_situation_id` to the exact `id` matching the PRIMARY ask/topic (or `null` + 2–4 word `subtopic_label`); set `relevant_evidence_ids` and `relevant_atom_ids` ONLY to IDs directly bearing on this message's specific sub-topic.
   3. **Complete Executive Summary:** Write `executive_summary` in crisp third-person executive prose covering *who*, *what changed/is requested*, and *all exact amounts, dates, account IDs, and blockers* — concise for simple notices, complete short paragraph for complex threads; NEVER copy raw greetings (`Dear…`), sign-offs, tracking URLs, or HTML alt-text (`Image…`).
   4. **Multi-Turn Milestones Only:** Populate `milestone_summaries` (max 4 newest-first 1-line factual deltas) ONLY when the thread has 2+ turns; return `[]` for 1-turn threads.
   5. **Genuine Asks Only (`sender_asks`):** Extract ONLY genuine questions or requests requiring owner decision/reply; explicitly EXCLUDE marketing CTAs, newsletter buttons, unsubscribe/survey prompts, or automated footers.
   6. **Blind-Chase Privacy Redaction (`staff_asks`):** Strip all client names, external org names, quoted prices, and margins from `raw_question_1line` and enumerate every stripped entity in `forbidden_terms` (enforced afterward by the deterministic `domain/gap_one_tap_chase.py` redactor as a hard safety floor).
4. **Persistence Law (`async_enrichment_worker.py` & `omnichannel_synthesis_service.py`):**
   - Whenever `executive_summary` is non-empty, persist it into `thread.card_summary` (replacing raw `authored_clean[:180]` slices). Never overwrite an existing AI `card_summary` with a raw body slice on subsequent saves.
   - Persist `milestone_summaries` into `thread.overlay_meta["milestone_summaries"]` (and recent event `recap_highlights` where 1:1 aligned) so Mobile ResQ Deck, Desktop 4-Pane, and Vocal Brief consume the same synthesized data with `0` extra LLM calls.

---

## 12. `PROC-C15` (v2.0.15 Amendment): Default Reply-All Recipient Derivation & Safety Locks (`domain/triage_decision_policy.py`)

Amends §9 (`PROC-C12`) and §10 (`PROC-C13`). Every newly composed auto-draft (`async_enrichment_worker`) and re-staged draft (`mobile_card_routes.stage_draft_update` / `desktop_and_admin_routes`) defaults to **Reply-All** across eligible thread participants unless locked by confidentiality/occasion rules or explicitly overridden by the user (`reply_all=False` or custom recipient chip edits).

1. **Pure Recipient Computation (`compute_default_reply_all_recipients`, `0` I/O in `domain/triage_decision_policy.py`):**
   - **Inputs:** `sender_handle`, `thread_to_handles`, `thread_cc_handles`, `self_aliases`, `bounced_recipients`, `is_bcc_recipient: bool = False`, `is_private_1to1: bool = False`, `reply_all_requested: bool = True`.
   - **Hard Safety Locks:**
     - If `is_bcc_recipient` or `is_private_1to1` or `not reply_all_requested`, return **Reply-Only**: `to_handles = (primary_sender,)` (first non-self, non-automated, non-bounced handle from `sender_handle` then `thread_to_handles`, falling back to canonicalized `sender_handle`), `cc_handles = ()`, `is_reply_all = False`.
   - **Default Reply-All (`reply_all_requested == True` and unlocked):**
     - `to_handles`: order-preserving, case-insensitively deduplicated tuple starting with `primary_sender` followed by all eligible `thread_to_handles` after pruning `self_aliases`, `bounced_recipients`, placeholder `counterparty@example.com`, and automated/DSN addresses (`is_automated_or_noreply_handle` / `is_dsn_bounce_handle`).
     - `cc_handles`: order-preserving, case-insensitively deduplicated tuple of eligible `thread_cc_handles` after pruning `self_aliases`, `bounced_recipients`, automated/DSN addresses, and any handle already present in `to_handles`.
     - `is_reply_all`: `True` whenever `len(to_handles) + len(cc_handles) > 1` (or `len(cc_handles) > 0`).
2. **Explicit BCC Leak Guard Preserved (`GATE-1`):**
   - If a client explicitly requests `reply_all=True`, multiple `to_handles`, or non-empty `cc_handles` on a thread where `thread.is_bcc_recipient == True`, `stage_draft_update` continues to raise `BccReplyLeakBlockedError` (`HTTP 422`); when `reply_all` is omitted (`None`), `stage_draft_update` safely clamps the default to Reply-Only on BCC and `private_1to1_only` threads.

---

## 13. `PROC-C16` (v2.0.16 Amendment): `GATE-7` Pre-Existing Thread Participant Blast-Radius Rule & Allowlisted Portal Console Sender `ALERT` Rule

Amends §5 (`PROC-C07` `GATE-7`), §6 (`PROC-C09` item 3), and §12 (`PROC-C15`).

1. **`GATE-7` Pre-Existing Thread Participant Blast-Radius Rule (`drafting/safety_verifier.py`):**
   - `verify_outbound_draft_safety` accepts `preexisting_thread_handles: Sequence[str] = ()` (and `acknowledge_mixed_domain: bool = False`).
   - When `preexisting_thread_handles` is provided (from inbound `sender_handle ∪ thread.to_handles ∪ thread.cc_handles`), canonicalize all known thread handles (`known_thread = {canonicalize_handle(h) for h in preexisting_thread_handles if h}`).
   - If every external recipient handle in `visible_out` (whose domain is outside `owned_domains`) was already a participant on the inbound thread (`h in known_thread`), set `mixed_domain_warning = False` (no newly introduced third-party domain or recipient; `allow_one_tap_approve` is not blocked by `GATE-7`).
   - When `preexisting_thread_handles` is empty (default) or at least one external recipient handle in `visible_out` was newly added across `>= 2` external domains, set `mixed_domain_warning = True` and `allow_one_tap_approve = False` unless explicitly acknowledged via `acknowledge_mixed_domain = True`, preserving `JRN-52`.
2. **Allowlisted Portal Console Sender `ALERT` Rule (`PROC-C09` in `domain/triage_decision_policy.py`):**
   - Senders hosted on `_ALLOWLISTED_SOURCE_CONSOLE_HOSTS` (or subdomains thereof, e.g. `info@bimacentral.camsrepository.com`) sending portal verification / console action notices are classified as `sender_is_automated = True` and `draft_eligible = False` (`CardKind.ALERT`), routing to `Open <Portal>` + `Done` / `Later` rather than reply-draft generation.

---

## 14. `PROC-C17` (v2.0.17 Amendment — Separation of Portal ALERT Non-Reply Eligibility from Passive Auto-Sweep)

Amends §6 (`PROC-C09`) and §13 (`PROC-C16` item 2).

1. **Strict Separation of Non-Reply `ALERT` Eligibility from Passive Auto-Sweep:**
   - Automated / allowlisted portal console status (`is_allowlisted_portal_console_sender`) determines **only** `draft_eligible = False` and `CardKind.ALERT` (`Open <Portal> ↗` + `Done` / `Later`); it MUST NEVER classify a thread as a passive `is_automated_notification_subject` auto-sweep candidate.
2. **Pure Critical Actionable Alert Guard (`is_critical_actionable_alert`, `0` I/O in `domain/triage_decision_policy.py`):**
   - `is_critical_actionable_alert(subject: str, body_text: str = "", *, sender_handle: str = "") -> bool` returns `True` whenever:
     - `extract_triage_risk_flags(subject, body_text)` includes `"critical_state_change"`, `"account_access"`, or `"legal"`, OR
     - `extract_alert_series_info(sender_handle, subject)` returns `severity >= 80` (or explicit `>= 80%` spend-cap / budget threshold, `"verify your"`, `"action required"`, or `"action advised"` in `subject`).
   - Returns `False` for passive zero-risk notices (periodic statements, OTPs, routine filing confirmations, newsletters).
   - **Action-Queue Retention & Boot Self-Heal Invariant:** Any thread satisfying `is_critical_actionable_alert` MUST remain in `UiZone.ACTION_QUEUE` (`Needs You`) as an `ALERT` card and MUST NEVER be swept to `AUTO_SWEPT` during ingestion or zero-LLM boot reconciliation; wrongly boot-swept critical alerts with a non-passive `recipient_action` self-heal back to `UiZone.ACTION_QUEUE` / `ThreadWorkflowState.NEEDS_DECISION`.
