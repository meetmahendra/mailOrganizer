# Step 04A Developer Spec — Formal Normalization, Disentanglement & Identity Continuity Algorithms (`v1.1`)

```text
Document ID : DEV-STEP-04A-NORMALIZER-IDENTITY-ALGOS-V1
Version     : 1.1.0 (Includes spoken self-correction retraction,
              self_aliases counterparty exclusion, & PENDING_CONTACT_DISAMBIGUATION status)
Coding Pass : Pass 4A (Load alongside 00_shared/SHARED_01 and SHARED_02 v1.2 ONLY)
Target Code : mail_organizer_v1/normalizers/{quote_stripper.py, quote_chain_segmenter.py,
              spoken_normalizer.py, chat_bundler.py, claim_fingerprint.py, contact_continuity.py}
Purity Law  : 100% deterministic pure functions (ZERO SQL, ZERO HTTP, ZERO LLM calls, ZERO domain examples).
```

---

## 1. `PROC-N01`: Dual-Path Quote/Boilerplate Stripper & Unverified Quote-Chain Segmenter

- **Inputs:** `raw_body: str`, `subject: str`, `is_first_seen_thread: bool`, `shingle_corpus_freq: Mapping[str, int]`, `total_docs_n: int`.
- **Outputs:** `QuoteStripResult(authored_body_clean, boilerplate_weight, recovered_prior_segments, root_claim_hash, is_pure_forward)`.
- **Procedure:**
  1. Partition `raw_body` at the earliest quote-header boundary (`^On .+ wrote:$`, `^From:...\nSent:...`, `^-{3,}\s*Forwarded message`, or `>= 2` contiguous `^>+` lines).
  2. **Path A:** Strip trailing signatures/disclaimers; weight paragraphs via 5-word shingle frequency $b_i = \min(1.0, \text{freq}(h(P_i))/\max(N,10))$, retaining $b_i < 0.80$ as `authored_body_clean`.
  3. **Pure-Forward Flag:** `is_pure_forward = True` iff forward prefix/divider matches **and** `token_count(authored_body_clean) <= 12` **and** zero `?` or directive verbs appear in `authored_body_clean`.
  4. **Path B (Late Loop-In Quote Recovery):** Iff `is_first_seen_thread == True` and trailing quote block non-empty, recursively segment nested blocks chronologically (`turn_index = 1..K`) with `provenance = StanceProvenance.QUOTED_UNVERIFIED`.
  5. Compute `root_claim_hash = PROC_N04(deepest_nonempty_segment if is_pure_forward else authored_body_clean)`.

---

## 2. `PROC-N02`: Spoken Self-Correction Retractor, Number/Date Canonicalizer & `±3`-Turn Binder

- **Inputs:** `utterances: Sequence[UtteranceTurn]`, `anchor_utc: datetime`, `actor_tz: str`.
- **Outputs:** `(retracted_clean_utterances: list[str], canonical_quantities: list[CanonicalQuantitySpan], canonical_dates: list[CanonicalDateSpan], bound_pronoun_links: dict[int, str])`.
- **Deterministic Procedure:**
  1. **Spoken Self-Correction / Repair Retractor (`strip_self_corrections` — Runs FIRST):**
     - Scan each utterance for intra-sentence speech-repair markers $M_{\text{repair}} = \{\text{"actually"}, \text{"sorry"}, \text{"no wait"}, \text{"make that"}, \text{"correction"}, \text{"rather"}, \text{"i mean"}\}$.
     - Whenever pattern $\langle \text{Span}_1 \rangle \; [\text{punctuation/dash}] \; m \in M_{\text{repair}} \; \langle \text{Span}_2 \rangle$ occurs where $\text{Span}_1$ and $\text{Span}_2$ belong to the same semantic type (both numeric/quantity spans **or** both date/time spans), **delete retracted $\text{Span}_1$** prior to extraction so `0` occurrences of $\text{Span}_1$ enter `canonical_quantities`, `canonical_dates`, or `VoiceGistPill`s.
  2. **Finite-State Numeric Transducer:** Convert cardinal words, decimal `point`, digit runs (`double/triple`), and scale multipliers ($10^2, 10^3, 10^5, 10^6, 10^7, 10^9$) into `CanonicalQuantitySpan`s.
  3. **Anchor-Relative Temporal Resolver:** Resolve relative day/weekday offsets in `actor_tz`; when time-of-day is omitted, default local time to **`17:00:00`** (`is_time_defaulted_17h = True`) and convert to `resolved_utc`.
  4. **`±3`-Turn Coreference Window Binder:** Bind pronominal commitment verbs in $u_t$ (`it, that, this, same`) to nearest turn $u_j \in \{u_{t-3}\dots u_{t+1}\}$ carrying an explicit `entity_slot_key` or `CanonicalQuantitySpan`.

---

## 3. `PROC-N03`: Chat-Burst Graph Disentangler, Issue-Resolution Linker & Multi-Query Guard

1. **Affinity Bundling:** Connect $(m_i, m_j)$ when $W(i, j) \ge 0.42$ using $W = 1.0$ on explicit `reply_to_id` else $0.55 e^{-\Delta t/45} + 0.45 \text{Jaccard}(E_i, E_j)$ (plus single-speaker `<= 45s` burst link when hard IDs do not conflict), assigning connected components to `subthread_bundle_id`.
2. **Issue-Resolution Pair Linker:** Link problem bundle $B_a$ and subsequent closure bundle $B_b$ ($t_b - t_a \le 72\text{h}$, $I_a \cap I_b \neq \emptyset$) under shared `issue_resolution_pair_id`.
3. **Concurrent Staff-Query Disambiguator:** If sender has `>= 2` open `mo2_staff_chases` and top match score $S(c^*) < 0.90$ or margin $S(c^*) - S(c^{(2)}) < 0.25$, set `StaffChaseStatus.AMBIGUOUS_DISAMBIG` and halt fact binding until button reply arrives.

---

## 4. `PROC-N04`: Structural Root-Claim Fingerprint (`claim_fingerprint.py`)

- Lowercases root clean text, extracts sorted alphanumeric identifier codes + sorted character 5-grams, and returns `sha256` hex (`invariant` to `Fwd:/Re:` wrappers).

---

## 5. `PROC-N05`: `self_aliases` Exclusion & Three-Signal `(Name, Handle, Domain)` Quarantine

- **Step 0 (`self_aliases` Counterparty Exclusion):** If `inbound_handle.lower() in owner_self_aliases`: return `IdentityResolutionDecision(VERIFIED_EXACT, matched_contact_id="SELF_OWNER_SKIP", isolate_prior_org_ledger=False)` (**never** creates or updates a counterparty contact for the user's own primary/Send-As addresses).
- **Step 1:** Exclude pairs present in `excluded_pair_hmacs`.
- **Step 2:** Evaluate `(eq_handle, eq_domain, sim_name = jaro_winkler)`:
  - `eq_handle and (inbound_name == "" or sim_name >= 0.65)` $\to$ `VERIFIED_EXACT`.
  - `eq_handle and inbound_name != "" and sim_name < 0.65` $\to$ `HANDLE_COLLISION` (`isolate_prior_org_ledger = True`, `0` cross-contact leakage).
  - `not eq_handle and sim_name >= 0.92 and c.org_domain is not None and inbound_domain != c.org_domain` $\to$ `QUARANTINED_JOB_MOVE` (`isolate_prior_org_ledger = True`, keeps prior org commitments attached to prior org while preserving personal rapport priors).
  - Otherwise $\to$ new `UNSCREENED` contact.

---

## 6. `PROC-N06`: Entity & Recipient Homonym Ambiguity Gate (`PENDING_CONTACT_DISAMBIGUATION`)

- Computes candidate softmax posterior $P(c_i) \propto \exp(2.5 \mathbb{I}(c_i \in \text{participants}) + 1.5 \text{exact\_name}(c_i) + 0.4 \ln(1 + \text{count}_{30d}(c_i)))$.
- When `len(candidates) >= 2` and $\max_i P(c_i) < 0.95$: blocks automatic contact binding/autofill, sets thread/commitment status to **`PENDING_CONTACT_DISAMBIGUATION`**, and returns candidate IDs for explicit user selection.
