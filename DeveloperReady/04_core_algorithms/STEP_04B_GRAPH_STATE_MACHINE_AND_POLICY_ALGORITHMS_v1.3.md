# Step 04B Developer Spec — Formal Graph, State-Machine, Oversight, Volatility & Thread Workflow Algorithms (`v1.3`)

```text
Document ID : DEV-STEP-04B-GRAPH-FSM-POLICY-ALGOS-V1
Version     : 1.3.0 (Pins INTERNAL_EMAIL O1 subject reference-ID preservation & canonical FSM enums)
Coding Pass : Pass 4B (Load alongside active 00_shared/SHARED_01 and SHARED_02 per Manifest)
Target Code : mail_organizer_v1/domain/{semantic_atom_graph.py, situation_lineage.py, multi_actor_stance.py,
              managerial_oversight.py, occasion_engine.py, bitemporal_facts.py, commitment_machine.py,
              gap_one_tap_chase.py, decay_condenser.py, thread_state_machine.py}
Purity Law  : 100% deterministic pure domain state machines & equations (ZERO I/O, ZERO domain examples).
```

---

## 1. `PROC-D01`: Typed `SemanticAtom` Graph Mutator & Citation-Prose Serializer

1. Let $A_{\text{active}} = \{a \in \text{existing\_slot\_atoms} \mid a.\text{valid\_until\_utc} \text{ is None}\}$.
2. **Bi-Temporal `CNT` vs. `REV` & `believed_by` Rules:**
   - $A_{\text{active}} = \emptyset$: `cnt_baseline_value = new_atom.value`, `rev_current_value = new_atom.value`, `believed_by_contact_ids = (speaker_id,)`.
   - $\exists a_{\text{curr}} \in A_{\text{active}}$ and `new_atom.epistemic_status == AUTHORITATIVE`:
     - If `new_atom.valid_from_utc >= a_curr.valid_from_utc`: preserve `cnt_baseline_value = a_curr.cnt_baseline_value or a_curr.rev_current_value`, set `rev_current_value = new_atom.value`, close `a_curr.valid_until_utc = new_atom.valid_from_utc`, and emit `(new_atom.id, a_curr.id, SUPERSEDES)`.
     - If `new_atom.valid_from_utc < a_curr.valid_from_utc` *(late out-of-order upload)*: insert `new_atom` with `valid_until_utc = a_curr.valid_from_utc` and emit `(a_curr.id, new_atom.id, SUPERSEDES)` — **never** overwrite `a_curr.rev_current_value`.
   - `new_atom.epistemic_status in {PROPOSED, DISPUTED, UNAUTHORIZED_PENDING_RATIFICATION}` and `new_atom.value != a_curr.rev_current_value`: keep `a_curr` active, record `believed_by_contact_ids = (speaker_id,)` on `new_atom`, and emit `(new_atom.id, a_curr.id, CONFLICTS_WITH)`.
3. **1-Sentence Citation-Prose Serializer:**
   `f"[ATOM {atom_id} | {polarity.value} | {channel.value} {valid_from_iso_date} | {speaker_label}]: {slot_key} = {rev_current_value}" + (f" (supersedes baseline {cnt_baseline_value})" if cnt_baseline_value and cnt_baseline_value != rev_current_value else "")`

---

## 2. `PROC-D02`: Corroboration, `AMBIGUOUS_DUPLICATE_OR_NEW` & `UNVERIFIED_THIRD_PARTY_REVOCATION` FSM

1. `root_claim_hash in seen_root_hashes` $\to$ `FORWARDED_COPY` (`indep_corroboration_count += 0`).
2. `(shared_hard_identifiers != empty)` **or** `(same_deliverable_slot and numeric_qty_equal and abs(T_event - last_activity_utc) <= 24h)` $\to$ `CORROBORATES_EXISTING` (`indep_corroboration_count += 1`).
3. Same counterparty + same deliverable **without** hard ID and `abs(T_event - last_activity_utc) > 24h` $\to$ set `SituationStatus.AMBIGUOUS_DUPLICATE_OR_NEW`.
4. **Revocation Authority Gate (`REVOKES_TERMINATES` | `REVOKES_AND_SPAWNS_SUCCESSOR`):**
   - `authorized = (actor_id == initiator_id) or (actor_org_rank >= initiator_rank) or (actor_id == sponsor_id)`.
   - Unauthorized $\to$ set `SituationStatus.UNVERIFIED_THIRD_PARTY_REVOCATION` (`W3_AUTHORITY_BREACH`).
   - Authorized $\to$ set `S_p.status = PENDING_REVOCATION_CONFIRM` and open child commitments to `PENDING_REVOCATION_CONFIRM` (pausing nag timers pending `RevocationChecklistItem[]` selection); link successor `S_child` via `REVOKES_AND_SUCCEEDS`.
5. `entity_jaccard < 0.15` and distinct `RecipientAction` on one thread $\to$ spawn `SPLIT_FROM` sibling situation.

---

## 3. `PROC-D03`: Multi-Actor Stances, `UNAUTHORIZED_PENDING_RATIFICATION` & `W1–W5` Engine

1. `MERE_INFORMATION` or `QUOTED_UNVERIFIED` $\to$ `0` fact/commitment mutation.
2. Attempted `BINDING_DECISION` failing internal cap (`exposure > authority_cap`) or external commercial scope (`is_commercial_term and external_role == "TECHNICAL_ONLY"`): store candidate atom with **`EpistemicStatus.UNAUTHORIZED_PENDING_RATIFICATION`** and fire `W3_AUTHORITY_BREACH`.
3. `OBSERVER_CC`: direct `@owner_alias` / `learned_nickname` tasking overrides `RecipientRole -> PRIMARY`; otherwise promote to `ACTION_QUEUE` iff `W1–W5` holds.
4. `reverify_on_open`: checks for any newer `AUTHORITATIVE` `SemanticAtom` (`valid_from_utc > event.occurred_at_utc`) resolving contested slots.

---

## 4. `PROC-D04`: Managerial Oversight (`M1–M7`), `CONFIRMED_OFF_THREAD` & Crisis Suppression

- Priority order: `M6` (`0h` VIP+Hostile / skip-level hold) > `M3` (`0h` OOO/leave intercept) > `M4` (`0h` cap breach) > `M5` (`0h` fact contradiction rescue) > `M7` (`>= 2` subordinates in `To:` owner-assign) > `M2` (`escalation_sla_hours` elapsed with neutral `"No CC'd reply observed"` check; off-thread confirmation marks commitment `FULFILLED` with `resolved_by_channel = "CONFIRMED_OFF_THREAD"`) > `M1` (`BRIEFING_WAITING` quiet watch).
- `CASCADE_TO_TEAM`: strips `redacted_confidential_spans` (`0` overlap) and sets `due_sub = max(T_now + 2h, T_parent_due - 24h)`.
- `HEALTH_FAMILY | CRITICAL_HEALTH | BEREAVEMENT`: requires `consent_confirmed == True` (`0` rows persisted if declined), forces `DEK_personal` + `private_1to1_only = True`, and suppresses celebratory prompts for `30` days (`CrisisSuppressionDays = 30`) or when `last_wished_year == T_now.year`.

---

## 5. `PROC-D05` & `PROC-D06`: Volatility/`K1` Precedence & 13-State Commitment Automaton (`<= 9w` Cap)

- **`PROC-D05`:** `VOLATILE_LIVE_STATE` expires after `freshness_ttl_hours` (`default 8h`); precedence $\{G_1..G_3\} > K_1 > \text{QUOTED\_UNVERIFIED}$; stale/archived `K1` (`> 365d`) sets `allow_one_tap_approve = False`.
- **`PROC-D06`:** Enforces `len(title_short.split()) <= 9`; pauses overdue timers while `status in {TRIGGER_CONDITION_PENDING, BLOCKED_BY_ME, BLOCKED_BY_THEM, PENDING_REVOCATION_CONFIRM}` or `polarity == NEGATED`; returns `BLOCKED_* -> COMMITTED` when blocker clears; transitions `FULFILLED / PARTIAL_OPEN -> DEFECT_REJECTED_REOPENED` on defect rejection; stages `OWED_TO_ME` chasers only at `>= 17:00` counterparty local time on working days (unless `CRITICAL_CUTOFF`).

---

## 6. `PROC-D07` & `PROC-D08`: Gap Router (`INTERNAL_EMAIL` Ref-ID Correlation) & `02:00` Decay

- **`PROC-D07`:**
  - Classifies `SENDER_AMBIGUITY` (`SenderAmbiguityReason`: `MISSING_PROMISED_ATTACHMENT | CLOUD_LINK_NO_ACCESS | ATTACHMENT_REVISION_MISMATCH | UNDERSPECIFIED_ASK`).
  - Asserts `0` overlap between `forbidden_terms_stripped` and `redacted_question_1line`.
  - **Outbound `INTERNAL_EMAIL` `O1` Subject & Reference Correlation Rule:** When `delivery_channel == StaffChaseChannel.INTERNAL_EMAIL`, format outbound subject as `f"Re: [Internal Check] {sanitized_parent_subject_preserving_ref_ids}"` (retaining non-confidential alphanumeric reference/arc identifiers from parent `subject` while stripping `forbidden_terms_stripped`), guaranteeing deterministic reply & evaluator correlation.
  - Sets `sla_cutoff_utc = min(T_now + 4h, thread.sla_due_utc - 60m)` (`StaffChaseCutoffBufferMinutes = 60`); sets `AMOUNT_MISMATCH_HOLD` on numeric mismatch.
- **`PROC-D08`:** Nightly `02:00` decay $A_{t+1} = \min(1.0, A_t e^{-0.05 \Delta t} + 0.25 \mathbb{I}(\text{ref}))$ (`HOT_ACTIVE -> WARM_RECENT -> CONDENSED_ARCHIVE` + `:memory:` eviction).

---

## 7. `PROC-D09`: `ThreadWorkflowState` Automaton (`domain/thread_state_machine.py`)

- Transitions deterministically across `PENDING_BOOTSTRAP_GATE`, `TRIAGED_PENDING_DEEP_SYNTHESIS`, `SWEPT`, `PENDING_CONTACT_DISAMBIGUATION`, `AWAITING_INTERNAL_INPUT`, `NEEDS_DECISION`, `READY_TO_SEND`, `SENT_WAITING_THEM`, and `RESOLVED`; enforces **Ack-Storm Non-Reentry** (`ACKNOWLEDGE_RECEIPT` with `0` new asks/atoms/objections never re-promotes `SENT_WAITING_THEM / RESOLVED` to `ACTION_QUEUE`).
