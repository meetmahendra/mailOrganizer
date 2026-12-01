# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Pass 4A comprehensive unit & AST purity tests (`STEP_04A` v1.1, `SHARED_01` v1.3, `SHARED_02` v1.2).

Covers:
1. `quote_stripper` (`PROC-N01`): Path A HTML DOM (preserving inline interleaved replies inside
   `<blockquote>` & `gmail_quote`, stripping trailing `gmail_quote`, `divRplyFwdMsg`, and HTML
   signatures) + Path B plain-text (`>` quotes, `On ... wrote:`, `-----Original Message-----`,
   `-- ` / `Sent from my iPhone` signatures, 5-word shingle corpus frequency filter, `is_pure_forward`).
2. `quote_chain_segmenter`: Nested/stacked forward & reply chronological turn reconstruction
   (`turn_index = 1..K`), speaker attribution, and `StanceProvenance.QUOTED_UNVERIFIED`.
3. `spoken_normalizer` (`PROC-N02`): Intra-sentence spoken self-correction clause retraction
   (`"send $5,000 on Monday—wait no, sorry, $7,500 on Wednesday"`), filler removal, finite-state
   cardinal/Indian/digit-run numeric transducer, anchor-relative timezone date resolver (`17:00`
   default), and `±3`-turn pronominal commitment binder.
4. `chat_bundler` (`PROC-N03`): WhatsApp/Slack burst bundling, `reply_to` anchoring, media/voice
   attachment, interleaved multi-topic disentanglement, `<= 72h` issue-resolution pairing, and
   concurrent staff-chase `AMBIGUOUS_DISAMBIG` guard.
5. `claim_fingerprint` (`PROC-N04`): `Fwd:/Re:` structural hash invariance, cross-channel
   WhatsApp + Email deduplication, and strict numeric/date/ID/polarity mutation rejection.
6. `contact_continuity` (`PROC-N05` & `PROC-N06`): `self_aliases` owner exclusion, `PublicWebmailDomains`
   guard, 3-signal handle-collision/shared-inbox quarantine (`HANDLE_COLLISION_CONFLICT`), textual
   continuity job-move detection (`TEXTUAL_CONTINUITY_CANDIDATE`), and softmax homonym gate
   (`PENDING_CONTACT_DISAMBIGUATION`).
7. AST purity & 6-level import DAG verification (`0` I/O imports, `0` `.now()`/`.utcnow()`).
"""

from __future__ import annotations

import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from mail_organizer_v1.contracts import (
    AliasKind,
    AliasLinkStatus,
    AttachmentMetaDto,
    AttachmentSourceKind,
    ChannelKind,
    CommitmentStatus,
    EventDirection,
    ExclusionReason,
    ManualSteppingClock,
    RawIngressEnvelope,
    RelationshipTier,
    StaffChaseStatus,
    StanceProvenance,
    ThreadWorkflowState,
)
from mail_organizer_v1.normalizers import (
    SELF_OWNER_SKIP_CONTACT_ID,
    ChatTurnInput,
    ContactCandidateProfile,
    HomonymCandidateInput,
    OpenStaffChaseCandidate,
    UtteranceTurn,
    are_claims_cross_channel_duplicates,
    build_claim_fingerprint,
    bundle_and_disentangle_chat,
    compute_contact_pair_hmac,
    compute_paragraph_primary_shingle,
    compute_paragraph_shingle_hashes,
    compute_root_claim_hash,
    disambiguate_concurrent_staff_chases,
    evaluate_homonym_ambiguity_gate,
    find_matching_homonym_candidates,
    jaro_winkler_similarity,
    normalize_contact_handle,
    normalize_spoken_transcript,
    normalize_spoken_utterances,
    resolve_contact_identity,
    segment_quote_chain,
    strip_quotes_and_boilerplate,
    strip_self_corrections,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGE_ROOT = REPO_ROOT / "mail_organizer_v1"
NORMALIZERS_ROOT = PACKAGE_ROOT / "normalizers"


# ============================================================================
# 1. PROC-N01: Dual-Path HTML DOM & Plain-Text Quote/Signature Stripper
# ============================================================================


class TestQuoteStripperAndSegmenter:
    def test_html_dom_strips_gmail_quote_and_signature_preserving_interleaved_inline_replies(
        self,
    ) -> None:
        raw_html = """
        <html>
          <body>
            <div>Hi Rahul, answered inline below:</div>
            <div class="gmail_quote">
              <div class="gmail_attr">On Mon, Mar 2, 2026 at 10:15 AM Rahul &lt;rahul@acme.com&gt; wrote:</div>
              <blockquote>
                <p>1. Can we ship milestone M2 by Friday?</p>
                <div class="inline-reply">Yes, QA approved M2 so Friday shipment is confirmed.</div>
                <p>2. Does the $18,000 budget cap still hold?</p>
              </blockquote>
              <div>Confirmed, $18,000 cap holds with zero overage.</div>
              <blockquote>
                <p>Let me know today.</p>
              </blockquote>
            </div>
            <div class="gmail_signature">-- <br/>Meera Shah | VP Engineering<br/>Sent from my iPhone</div>
          </body>
        </html>
        """
        res = strip_quotes_and_boilerplate(
            raw_html,
            subject="Re: Milestone M2",
            is_first_seen_thread=True,
        )
        assert "Hi Rahul, answered inline below:" in res.authored_body_clean
        assert "Yes, QA approved M2 so Friday shipment is confirmed." in res.authored_body_clean
        assert "Confirmed, $18,000 cap holds with zero overage." in res.authored_body_clean
        assert "Can we ship milestone M2" not in res.authored_body_clean
        assert "Meera Shah" not in res.authored_body_clean
        assert "Sent from my iPhone" not in res.authored_body_clean
        assert res.is_pure_forward is False
        assert res.boilerplate_weight > 0.0
        assert len(res.recovered_prior_segments) >= 1
        assert all(
            seg.provenance == StanceProvenance.QUOTED_UNVERIFIED
            for seg in res.recovered_prior_segments
        )

    def test_html_outlook_div_rply_fwd_msg_and_corporate_disclaimer_stripped(self) -> None:
        raw_html = """
        <div>
          <p>We approve PO-7721 for $42,000.</p>
          <p>CONFIDENTIALITY NOTICE: This email and any attachments are confidential and intended solely for the addressee.</p>
          <div id="divRplyFwdMsg">
            <p><b>From:</b> Vendor Ops &lt;ops@vendor.io&gt;<br/>
            <b>Sent:</b> Tuesday, March 3, 2026 9:00 AM<br/>
            <b>To:</b> Owner &lt;owner@acme.com&gt;<br/>
            <b>Subject:</b> PO-7721</p>
          </div>
          <div>
            <p>Please approve PO-7721 for $42,000 before noon.</p>
          </div>
        </div>
        """
        res = strip_quotes_and_boilerplate(
            raw_html,
            subject="Re: PO-7721",
            is_first_seen_thread=False,
        )
        assert res.authored_body_clean == "We approve PO-7721 for $42,000."
        assert res.recovered_prior_segments == ()
        assert res.boilerplate_weight > 0.30

    def test_plain_text_quotes_inline_answers_and_signatures(self) -> None:
        raw_plain = (
            "See inline responses:\n\n"
            "> Can you confirm the delivery window?\n"
            "Delivery window is confirmed for Thursday afternoon.\n\n"
            "-- \n"
            "Arjun Mehta\n"
            "Sent from my iPhone\n\n"
            "On Tue, Mar 3, 2026 at 4:20 PM Priya Nair <priya@client.org> wrote:\n"
            "> Hi Arjun,\n"
            "> Can you confirm the delivery window?\n"
        )
        res = strip_quotes_and_boilerplate(
            raw_plain,
            subject="Re: Delivery Window",
            is_first_seen_thread=True,
        )
        assert "See inline responses:" in res.authored_body_clean
        assert "Delivery window is confirmed for Thursday afternoon." in res.authored_body_clean
        assert "Can you confirm the delivery window?" not in res.authored_body_clean
        assert "Sent from my iPhone" not in res.authored_body_clean
        assert len(res.recovered_prior_segments) == 1
        seg = res.recovered_prior_segments[0]
        assert seg.turn_index == 1
        assert seg.speaker_handle == "priya@client.org"
        assert seg.speaker_name == "Priya Nair"
        assert seg.provenance == StanceProvenance.QUOTED_UNVERIFIED

    def test_five_word_shingle_frequency_drops_high_frequency_boilerplate(self) -> None:
        boilerplate_para = (
            "Registered in Delaware under corporate charter nine nine four zero two "
            "with all statutory rights reserved globally."
        )
        shingle_hashes = compute_paragraph_shingle_hashes(boilerplate_para)
        primary = compute_paragraph_primary_shingle(boilerplate_para)
        assert primary in shingle_hashes
        freq_map = {h: 18 for h in shingle_hashes}

        body = f"Please release tranche two for INV-908.\n\n{boilerplate_para}"
        res = strip_quotes_and_boilerplate(
            body,
            subject="INV-908",
            is_first_seen_thread=False,
            shingle_corpus_freq=freq_map,
            total_docs_n=20,
        )
        assert res.authored_body_clean == "Please release tranche two for INV-908."
        assert "Delaware" not in res.authored_body_clean
        assert res.boilerplate_weight >= 0.45

    def test_pure_forward_detection_and_nested_chronological_chain_segmentation(self) -> None:
        forwarded_email = (
            "FYI\n\n"
            "---------- Forwarded message ---------\n"
            "From: Bob Jones <bob@acme.com>\n"
            "Date: Wed, Mar 4, 2026 at 2:15 PM\n"
            "Subject: Fwd: Q3 Retainer Cap\n"
            "To: Owner <owner@acme.com>\n\n"
            "Looping in leadership for visibility.\n\n"
            "-----Original Message-----\n"
            "From: Alice Smith <alice@client.io>\n"
            "Sent: Wednesday, March 4, 2026 10:30 AM\n"
            "To: Bob Jones <bob@acme.com>\n"
            "Subject: Q3 Retainer Cap\n\n"
            "We commit to the $45,000 retainer cap under MSA-301.\n"
            "-- \n"
            "Alice Smith\n"
        )
        res = strip_quotes_and_boilerplate(
            forwarded_email,
            subject="Fwd: Q3 Retainer Cap",
            is_first_seen_thread=True,
        )
        assert res.authored_body_clean == "FYI"
        assert res.is_pure_forward is True
        assert len(res.recovered_prior_segments) == 2

        # Chronological order: turn 1 = oldest root (Alice), turn 2 = newer forwarder (Bob)
        root_turn, second_turn = res.recovered_prior_segments
        assert root_turn.turn_index == 1
        assert root_turn.speaker_handle == "alice@client.io"
        assert root_turn.speaker_name == "Alice Smith"
        assert root_turn.quoted_timestamp_raw == "Wednesday, March 4, 2026 10:30 AM"
        assert root_turn.body_clean == "We commit to the $45,000 retainer cap under MSA-301."
        assert root_turn.provenance == StanceProvenance.QUOTED_UNVERIFIED

        assert second_turn.turn_index == 2
        assert second_turn.speaker_handle == "bob@acme.com"
        assert second_turn.speaker_name == "Bob Jones"
        assert second_turn.body_clean == "Looping in leadership for visibility."

        # Root claim hash on pure forward must hash Alice's deepest root segment, NOT "FYI"
        expected_root_hash = compute_root_claim_hash(
            "We commit to the $45,000 retainer cap under MSA-301."
        )
        assert res.root_claim_hash == expected_root_hash

        # Directive forward ("Please approve this today") must NOT be flagged as `is_pure_forward`
        directive_fwd = forwarded_email.replace("FYI", "Please approve this today", 1)
        res_dir = strip_quotes_and_boilerplate(
            directive_fwd,
            subject="Fwd: Q3 Retainer Cap",
            is_first_seen_thread=True,
        )
        assert res_dir.is_pure_forward is False

    def test_nested_angle_bracket_quote_chain_chronological_order(self) -> None:
        nested_chain = (
            "On Thu, Mar 5, 2026 at 11:00 AM Vikram <\n"
            "vikram@acme.com> wrote:\n"
            "> Agreed, moving deadline to Friday.\n"
            ">\n"
            "> On Thu, Mar 5, 2026 at 9:15 AM Neha Rao <neha@partner.com> wrote:\n"
            ">> Can we push INV-552 settlement to Friday?\n"
        )
        segments = segment_quote_chain(nested_chain)
        assert len(segments) == 2
        assert segments[0].turn_index == 1
        assert segments[0].speaker_handle == "neha@partner.com"
        assert segments[0].speaker_name == "Neha Rao"
        assert "INV-552" in segments[0].body_clean

        assert segments[1].turn_index == 2
        assert segments[1].speaker_handle == "vikram@acme.com"
        assert "moving deadline to Friday" in segments[1].body_clean


# ============================================================================
# 2. PROC-N02: Spoken Self-Correction Retractor, Numbers, Dates & Pronoun Binder
# ============================================================================


class TestSpokenNormalizer:
    def test_compound_clause_self_correction_retraction_zero_leakage(self) -> None:
        clock = ManualSteppingClock(datetime(2026, 3, 2, 9, 0, 0, tzinfo=timezone.utc))  # Monday
        utterance = "Um, send $5,000 on Monday—wait no, sorry, $7,500 on Wednesday"

        res = normalize_spoken_transcript(
            [UtteranceTurn(turn_index=0, text=utterance)],
            anchor_utc=clock.now_utc(),
            actor_tz="UTC",
        )
        cleaned = res.retracted_clean_utterances[0]
        assert "$5,000" not in cleaned
        assert "5000" not in cleaned
        assert "Monday" not in cleaned
        assert "$7,500" in cleaned
        assert "Wednesday" in cleaned

        assert len(res.canonical_quantities) == 1
        qty = res.canonical_quantities[0]
        assert qty.numeric_value == 7500.0
        assert qty.currency_or_unit == "USD"
        assert cleaned[qty.char_start : qty.char_end] == qty.raw_span

        assert len(res.canonical_dates) == 1
        dt_span = res.canonical_dates[0]
        assert "Wednesday" in dt_span.raw_span
        # Monday 2026-03-02 -> Wednesday 2026-03-04 at 17:00:00 UTC
        assert dt_span.resolved_utc == datetime(2026, 3, 4, 17, 0, 0, tzinfo=timezone.utc)
        assert dt_span.is_time_defaulted_17h is True

    def test_single_span_and_chained_repairs_plus_non_repair_preservation(self) -> None:
        assert strip_self_corrections("Tuesday—sorry, no, make that Thursday") == "Thursday"
        assert (
            strip_self_corrections(
                "transfer fifty thousand rupees, scratch that, seventy five thousand rupees"
            )
            == "transfer seventy five thousand rupees"
        )
        assert (
            strip_self_corrections("Monday—no, Tuesday—sorry, make that Friday")
            == "Friday"
        )
        # Non-repair leading "Sorry" and cross-type "actually" must NOT delete valid spans
        assert (
            strip_self_corrections("Sorry for the delay, please send $5,000 on Monday")
            == "Sorry for the delay, please send $5,000 on Monday"
        )
        assert (
            strip_self_corrections("Send $5,000—actually, let's review on Tuesday")
            == "Send $5,000—actually, let's review on Tuesday"
        )

    def test_finite_state_numeric_transducer_scales_decimals_and_digit_runs(self) -> None:
        anchor = datetime(2026, 3, 2, 10, 0, 0, tzinfo=timezone.utc)
        turns = [
            "Approve two lakh fifty thousand rupees and one point five crore INR",
            "Code extension four double five zero units at twelve point five percent",
        ]
        _, quantities, _, _ = normalize_spoken_utterances(turns, anchor_utc=anchor, actor_tz="Asia/Kolkata")
        values_and_units = [(q.numeric_value, q.currency_or_unit) for q in quantities]
        assert (250_000.0, "INR") in values_and_units
        assert (15_000_000.0, "INR") in values_and_units
        assert (4550.0, "units") in values_and_units
        assert (12.5, "%") in values_and_units

    def test_anchor_relative_dates_next_friday_and_tomorrow_eod_in_asia_kolkata(self) -> None:
        # Anchor: Monday 2026-03-02 06:30 UTC == Monday 2026-03-02 12:00 IST (+05:30)
        anchor = datetime(2026, 3, 2, 6, 30, 0, tzinfo=timezone.utc)
        turns = [
            "Share the draft tomorrow EOD and finalize next Friday at 10:30 am",
        ]
        _, _, dates, _ = normalize_spoken_utterances(
            turns,
            anchor_utc=anchor,
            actor_tz="Asia/Kolkata",
        )
        assert len(dates) == 2

        # 1. "tomorrow EOD" -> Tuesday 2026-03-03 17:00 IST == 2026-03-03 11:30 UTC
        tmrw_span = dates[0]
        assert tmrw_span.is_time_defaulted_17h is True
        assert tmrw_span.local_tz == "Asia/Kolkata"
        assert tmrw_span.resolved_utc == datetime(2026, 3, 3, 11, 30, 0, tzinfo=timezone.utc)

        # 2. "next Friday at 10:30 am" -> Friday 2026-03-06 10:30 IST == 2026-03-06 05:00 UTC
        fri_span = dates[1]
        assert fri_span.is_time_defaulted_17h is False
        assert fri_span.resolved_utc == datetime(2026, 3, 6, 5, 0, 0, tzinfo=timezone.utc)

    def test_plus_minus_three_turn_pronominal_coreference_binder(self) -> None:
        anchor = datetime(2026, 3, 2, 10, 0, 0, tzinfo=timezone.utc)
        turns = [
            UtteranceTurn(
                turn_index=10,
                text="Vendor submitted invoice for $12,000.",
                entity_slot_key="invoice:INV-401",
            ),
            UtteranceTurn(turn_index=11, text="Legal checked the MSA clauses."),
            UtteranceTurn(turn_index=12, text="Everything matches the PO."),
            UtteranceTurn(turn_index=13, text="Okay, I will approve it tomorrow."),  # t - 3 -> binds to turn 10
            UtteranceTurn(turn_index=14, text="Great, thanks."),
            UtteranceTurn(turn_index=15, text="Also I will wire that today."),  # distance -5 from turn 10, +1 has nothing -> unbound
        ]
        _, _, _, links = normalize_spoken_utterances(turns, anchor_utc=anchor, actor_tz="UTC")
        assert links[13] == "invoice:INV-401"
        assert 15 not in links


# ============================================================================
# 3. PROC-N03: Chat Burst Bundler, Disentangler, Issue-Resolution & Staff Guard
# ============================================================================


class TestChatBundlerAndDisentangler:
    def test_burst_bundling_reply_to_anchoring_media_attachment_and_topic_disentanglement(
        self,
    ) -> None:
        t0 = datetime(2026, 3, 2, 10, 0, 0, tzinfo=timezone.utc)
        pdf_att = AttachmentMetaDto(
            vault_file_id="vf_001",
            sha256_hash="a" * 64,
            source_kind=AttachmentSourceKind.MIME,
            filename="INV-101_signed.pdf",
            mime_type="application/pdf",
            byte_size=24_000,
            ocr_confidence=0.98,
            alignment_confidence=0.96,
            arithmetic_verified=True,
            is_password_protected=False,
            is_blocked_extension=False,
            table_row_count=4,
            extracted_summary="Signed invoice INV-101 total $9,000",
        )

        turns = [
            # Topic A burst by Alice (0s, 8s media turn)
            ChatTurnInput(
                msg_id="m1",
                sender_handle="+919811111111",
                body_text="Hey checking on INV-101 wire release",
                occurred_at_utc=t0,
            ),
            ChatTurnInput(
                msg_id="m2",
                sender_handle="+919811111111",
                body_text="",
                occurred_at_utc=t0 + timedelta(seconds=8),
                attachments=(pdf_att,),
                voice_transcript_text="Attached signed INV-101 copy",
            ),
            # Interleaved Topic B by Bob (10s) with conflicting hard ID PROD-9
            ChatTurnInput(
                msg_id="m3",
                sender_handle="+919822222222",
                body_text="Urgent: server PROD-9 throwing 502 errors in Mumbai",
                occurred_at_utc=t0 + timedelta(seconds=10),
            ),
            # Explicit reply_to m1 15 minutes later -> anchors back to Topic A!
            ChatTurnInput(
                msg_id="m4",
                sender_handle="+919833333333",
                body_text="Approved and queued for today",
                occurred_at_utc=t0 + timedelta(minutes=15),
                reply_to_msg_id="m1",
            ),
            # Closure bundle for PROD-9 4 hours later (<= 72h) -> links via issue_resolution_pair_id!
            ChatTurnInput(
                msg_id="m5",
                sender_handle="+919822222222",
                body_text="Server PROD-9 patched and working now, all resolved",
                occurred_at_utc=t0 + timedelta(hours=4),
            ),
        ]

        out = bundle_and_disentangle_chat(turns)
        assert len(out.bundles) == 3

        # Bundle 0: m1 + m2 (burst + media/voice) + m4 (reply_to anchor)
        b_inv = out.bundles[0]
        assert b_inv.message_ids == ("m1", "m2", "m4")
        assert len(b_inv.attachments) == 1
        assert b_inv.attachments[0].vault_file_id == "vf_001"
        assert "Attached signed INV-101 copy" in b_inv.combined_text

        # Bundle 1 (PROD-9 issue) & Bundle 2 (PROD-9 resolution <= 72h)
        b_issue = out.bundles[1]
        b_res = out.bundles[2]
        assert b_issue.message_ids == ("m3",)
        assert b_res.message_ids == ("m5",)
        assert b_issue.issue_resolution_pair_id is not None
        assert b_issue.issue_resolution_pair_id == b_res.issue_resolution_pair_id

    def test_envelope_conversion_and_concurrent_staff_chase_disambiguator(self) -> None:
        t0 = datetime(2026, 3, 2, 10, 0, 0, tzinfo=timezone.utc)
        env = RawIngressEnvelope(
            tenant_id="t_acme",
            user_id=1,
            channel=ChannelKind.WHATSAPP,
            external_msg_id="wamid.100",
            external_thread_id="wa_thread_1",
            direction=EventDirection.INBOUND,
            sender_handle="+919900001111",
            sender_display_name="Rohan",
            to_handles=("+919900009999",),
            cc_handles=(),
            bcc_detected=False,
            headers_map={"context_msg_id": "wamid.ask_1"},
            spf_dkim_status="NA",
            subject="",
            body_text="Yes cleared this morning",
            occurred_at_utc=t0,
        )
        bundled = bundle_and_disentangle_chat([env])
        assert len(bundled.bundles) == 1

        open_chases = [
            OpenStaffChaseCandidate(
                chase_id="chase_1",
                delegate_contact_id="c_rohan",
                question_text="Has INV-204 wire cleared?",
                expected_entities=("inv-204",),
                outbound_msg_id="wamid.ask_1",
            ),
            OpenStaffChaseCandidate(
                chase_id="chase_2",
                delegate_contact_id="c_rohan",
                question_text="Has INV-209 wire cleared?",
                expected_entities=("inv-209",),
                outbound_msg_id="wamid.ask_2",
            ),
        ]

        # 1. Ambiguous bare reply with no reply_to_msg_id and no invoice number -> AMBIGUOUS_DISAMBIG
        ambig = disambiguate_concurrent_staff_chases("Yes, wire cleared!", open_chases)
        assert ambig.status == StaffChaseStatus.AMBIGUOUS_DISAMBIG
        assert ambig.allow_fact_binding is False
        assert ambig.matched_chase_id is None

        # 2. Explicit reply mentioning INV-209 -> ANSWERED
        resolved_text = disambiguate_concurrent_staff_chases(
            "INV-209 wire cleared this morning",
            open_chases,
        )
        assert resolved_text.status == StaffChaseStatus.ANSWERED
        assert resolved_text.matched_chase_id == "chase_2"
        assert resolved_text.allow_fact_binding is True

        # 3. Interactive button selection -> ANSWERED
        resolved_btn = disambiguate_concurrent_staff_chases(
            "Yes, wire cleared!",
            open_chases,
            selected_button_chase_id="chase_1",
        )
        assert resolved_btn.status == StaffChaseStatus.ANSWERED
        assert resolved_btn.matched_chase_id == "chase_1"
        assert resolved_btn.allow_fact_binding is True


# ============================================================================
# 4. PROC-N04: Cross-Channel Claim Fingerprinting & Mutation Detection
# ============================================================================


class TestClaimFingerprint:
    def test_root_claim_hash_invariant_to_fwd_and_re_wrappers(self) -> None:
        h1 = compute_root_claim_hash("Approve PO-9910 for $25,000 by Friday.")
        h2 = compute_root_claim_hash("Re: Fwd: FW: [EXTERNAL] Approve PO-9910 for $25,000 by Friday.")
        assert h1 == h2
        assert len(h1) == 64

    def test_cross_channel_whatsapp_and_email_dedup_vs_numeric_and_date_mutations(self) -> None:
        k_hmac = b"\x42" * 32
        wa_ping = "Hey! Quick ping on WhatsApp — pls wire $5,000 for INV-2049 by Friday!"
        email_followup = (
            "Hi,\nFollowing up on my message, kindly wire USD 5000.00 "
            "for INV-2049 on Friday.\nThanks,"
        )

        fp_wa = build_claim_fingerprint(wa_ping, k_hmac=k_hmac)
        fp_em = build_claim_fingerprint(email_followup, subject="Re: Fwd: INV-2049", k_hmac=k_hmac)
        assert fp_wa.claim_hmac is not None and len(fp_wa.claim_hmac) == 64

        dup_decision = are_claims_cross_channel_duplicates(fp_wa, fp_em)
        assert dup_decision.is_duplicate is True
        assert dup_decision.has_numeric_or_date_mutation is False

        # Numeric mutation ($5,000 -> $7,500) MUST NOT deduplicate
        mutated_amount = "Kindly wire $7,500 for INV-2049 on Friday."
        amt_decision = are_claims_cross_channel_duplicates(fp_wa, mutated_amount)
        assert amt_decision.is_duplicate is False
        assert amt_decision.has_numeric_or_date_mutation is True

        # Date mutation (Friday -> Wednesday) MUST NOT deduplicate
        mutated_date = "Kindly wire $5,000 for INV-2049 on Wednesday."
        date_decision = are_claims_cross_channel_duplicates(fp_wa, mutated_date)
        assert date_decision.is_duplicate is False
        assert date_decision.has_numeric_or_date_mutation is True

        # Identifier conflict (INV-2049 -> INV-3099) MUST NOT deduplicate
        mutated_id = "Kindly wire $5,000 for INV-3099 on Friday."
        id_decision = are_claims_cross_channel_duplicates(fp_wa, mutated_id)
        assert id_decision.is_duplicate is False
        assert id_decision.has_identifier_or_polarity_conflict is True

        # Polarity negation ("do not wire") MUST NOT deduplicate
        negated = "Please do NOT wire $5,000 for INV-2049 on Friday."
        pol_decision = are_claims_cross_channel_duplicates(fp_wa, negated)
        assert pol_decision.is_duplicate is False
        assert pol_decision.has_identifier_or_polarity_conflict is True


# ============================================================================
# 5. PROC-N05 & PROC-N06: Omnichannel Identity Continuity & Homonym Gate
# ============================================================================


class TestContactContinuityAndHomonymGate:
    def _sample_directory(self) -> tuple[ContactCandidateProfile, ...]:
        return (
            ContactCandidateProfile(
                contact_id="c_rahul_acme",
                display_name="Rahul Sharma",
                primary_email="rahul.sharma@acme.com",
                phone_e164="+919876543210",
                org_domain="acme.com",
                org_name="Acme Corp",
                relationship_tier=RelationshipTier.VIP,
                interaction_count_30d=18,
            ),
            ContactCandidateProfile(
                contact_id="c_suresh_ap",
                display_name="Suresh Iyer",
                primary_email="accounts@vendor.io",
                org_domain="vendor.io",
                org_name="Vendor IO",
                relationship_tier=RelationshipTier.VENDOR,
                interaction_count_30d=6,
            ),
            ContactCandidateProfile(
                contact_id="c_priya_1",
                display_name="Priya Nair",
                primary_email="priya.nair@clientA.com",
                org_domain="clienta.com",
                interaction_count_30d=10,
            ),
            ContactCandidateProfile(
                contact_id="c_priya_2",
                display_name="Priya Menon",
                primary_email="priya.menon@clientB.com",
                org_domain="clientb.com",
                interaction_count_30d=9,
            ),
        )

    def test_step0_owner_self_aliases_exclusion(self) -> None:
        directory = self._sample_directory()
        decision = resolve_contact_identity(
            inbound_handle="CEO+SendAs@OwnerOrg.com",
            inbound_display_name="Mahendra Gurav",
            existing_contacts=directory,
            owner_self_aliases=("ceo@ownerorg.com", "ceo+sendas@ownerorg.com", "+91 90000 11111"),
        )
        assert decision.is_self_owner is True
        assert decision.matched_contact_id == SELF_OWNER_SKIP_CONTACT_ID
        assert decision.link_status == AliasLinkStatus.VERIFIED_EXACT
        assert decision.isolate_prior_org_ledger is False
        assert decision.outcome_tag == "SELF_OWNER_SKIP"

    def test_verified_exact_email_and_e164_phone_with_last_first_name_flip(self) -> None:
        directory = self._sample_directory()
        kind, canon_phone, dom = normalize_contact_handle("whatsapp:+91 (98765) 43210")
        assert kind == AliasKind.PHONE_E164
        assert canon_phone == "+919876543210"
        assert dom is None
        assert jaro_winkler_similarity("Sharma, Dr. Rahul", "Rahul Sharma") == 1.0

        dec = resolve_contact_identity(
            inbound_handle="whatsapp:+91 (98765) 43210",
            inbound_display_name="Sharma, Rahul",
            existing_contacts=directory,
        )
        assert dec.link_status == AliasLinkStatus.VERIFIED_EXACT
        assert dec.matched_contact_id == "c_rahul_acme"
        assert dec.isolate_prior_org_ledger is False
        assert dec.outcome_tag == "VERIFIED_EXACT_MATCH"

    def test_three_signal_handle_collision_on_shared_inbox_recycled_sim_and_spf_fail(
        self,
    ) -> None:
        directory = self._sample_directory()

        # 1. Shared inbox `accounts@vendor.io` previously "Suresh Iyer", now "Kavita Deshmukh"
        shared_collision = resolve_contact_identity(
            inbound_handle="accounts@vendor.io",
            inbound_display_name="Kavita Deshmukh",
            existing_contacts=directory,
        )
        assert shared_collision.link_status == AliasLinkStatus.HANDLE_COLLISION
        assert shared_collision.outcome_tag == "HANDLE_COLLISION_CONFLICT"
        assert shared_collision.matched_contact_id is None
        assert shared_collision.conflicting_contact_id == "c_suresh_ap"
        assert shared_collision.isolate_prior_org_ledger is True
        assert shared_collision.suggested_exclusion_reason == ExclusionReason.SHARED_DESK_PHONE

        # 2. Recycled SIM on `+919876543210` with completely different person name
        sim_collision = resolve_contact_identity(
            inbound_handle="+91-98765-43210",
            inbound_display_name="Zoya Khan",
            existing_contacts=directory,
        )
        assert sim_collision.link_status == AliasLinkStatus.HANDLE_COLLISION
        assert sim_collision.outcome_tag == "HANDLE_COLLISION_CONFLICT"
        assert sim_collision.matched_contact_id is None
        assert sim_collision.isolate_prior_org_ledger is True
        assert sim_collision.suggested_exclusion_reason == ExclusionReason.RECYCLED_SIM

        # 3. SPF/DKIM hard-fail spoofing Rahul's email
        spoof_collision = resolve_contact_identity(
            inbound_handle="rahul.sharma@acme.com",
            inbound_display_name="Rahul Sharma",
            existing_contacts=directory,
            spf_dkim_status="FAIL",
        )
        assert spoof_collision.link_status == AliasLinkStatus.HANDLE_COLLISION
        assert spoof_collision.outcome_tag == "HANDLE_COLLISION_CONFLICT"
        assert spoof_collision.matched_contact_id is None
        assert spoof_collision.isolate_prior_org_ledger is True

    def test_public_webmail_guard_blocks_unverified_gmail_merge_vs_textual_continuity(
        self,
    ) -> None:
        directory = self._sample_directory()

        # 1. Unverified @gmail.com with matching name "Rahul Sharma" and NO continuity cue -> BLOCKED
        blocked = resolve_contact_identity(
            inbound_handle="rahul.sharma@gmail.com",
            inbound_display_name="Rahul Sharma",
            existing_contacts=directory,
            inbound_body_text="Hi, please wire the invoice to this new account immediately.",
        )
        assert blocked.public_webmail_blocked is True
        assert blocked.outcome_tag == "PUBLIC_WEBMAIL_GUARD_BLOCKED"
        assert blocked.link_status is None
        assert blocked.matched_contact_id is None
        assert blocked.isolate_prior_org_ledger is True
        assert blocked.suggested_tier == RelationshipTier.UNSCREENED

        # 2. @gmail.com WITH explicit textual continuity referencing Acme Corp -> QUARANTINED_JOB_MOVE candidate
        cand_gmail = resolve_contact_identity(
            inbound_handle="rahul.sharma@gmail.com",
            inbound_display_name="Rahul Sharma",
            existing_contacts=directory,
            inbound_body_text=(
                "Hey! Reaching out from my personal gmail since I moved from Acme Corp last week."
            ),
        )
        assert cand_gmail.link_status == AliasLinkStatus.QUARANTINED_JOB_MOVE
        assert cand_gmail.outcome_tag == "TEXTUAL_CONTINUITY_CANDIDATE"
        assert cand_gmail.is_textual_continuity_candidate is True
        assert cand_gmail.isolate_prior_org_ledger is True
        assert cand_gmail.matched_contact_id == "c_rahul_acme"

        # 3. Corporate-to-corporate domain migration (`rahul.sharma@newventure.io`) -> QUARANTINED_JOB_MOVE
        job_move = resolve_contact_identity(
            inbound_handle="rahul.sharma@newventure.io",
            inbound_display_name="Rahul Sharma",
            existing_contacts=directory,
            inbound_body_text="Joined NewVenture as VP Product—let's stay in touch!",
        )
        assert job_move.link_status == AliasLinkStatus.QUARANTINED_JOB_MOVE
        assert job_move.outcome_tag == "TEXTUAL_CONTINUITY_CANDIDATE"
        assert job_move.is_textual_continuity_candidate is True
        assert job_move.isolate_prior_org_ledger is True
        assert job_move.matched_contact_id == "c_rahul_acme"

    def test_excluded_pair_hmac_prevents_matching_rejected_pair(self) -> None:
        directory = self._sample_directory()
        k_hmac = b"\x99" * 32
        pair_mac = compute_contact_pair_hmac(
            "c_rahul_acme",
            "+91 98765 43210",
            k_hmac=k_hmac,
        )
        dec = resolve_contact_identity(
            inbound_handle="+919876543210",
            inbound_display_name="",
            existing_contacts=directory,
            excluded_pair_hmacs={pair_mac},
            k_hmac=k_hmac,
        )
        assert dec.matched_contact_id is None
        assert dec.outcome_tag == "NEW_UNSCREENED_CONTACT"

    def test_proc_n06_homonym_ambiguity_softmax_gate(self) -> None:
        directory = self._sample_directory()
        priya_cands = find_matching_homonym_candidates("Priya", directory)
        assert len(priya_cands) == 2

        # Neither Priya is on the thread -> posterior ~0.51 vs ~0.49 (< 0.95) -> PENDING_CONTACT_DISAMBIGUATION
        ambig = evaluate_homonym_ambiguity_gate("Priya", priya_cands)
        assert ambig.requires_disambiguation is True
        assert ambig.selected_contact_id is None
        assert ambig.max_posterior < 0.95
        assert ambig.thread_workflow_state == ThreadWorkflowState.PENDING_CONTACT_DISAMBIGUATION
        assert ambig.commitment_status == CommitmentStatus.PENDING_CONTACT_DISAMBIGUATION
        assert set(ambig.candidate_contact_ids) == {"c_priya_1", "c_priya_2"}

        # Full exact name + active thread participant + dormant second candidate -> posterior >= 0.95
        clear_cands = [
            HomonymCandidateInput(
                contact_id="c_priya_1",
                display_name="Priya Nair",
                is_thread_participant=True,
                interaction_count_30d=25,
            ),
            HomonymCandidateInput(
                contact_id="c_priya_2",
                display_name="Priya Menon",
                is_thread_participant=False,
                interaction_count_30d=0,
            ),
        ]
        resolved = evaluate_homonym_ambiguity_gate("Priya Nair", clear_cands)
        assert resolved.requires_disambiguation is False
        assert resolved.selected_contact_id == "c_priya_1"
        assert resolved.max_posterior >= 0.95
        assert resolved.thread_workflow_state is None
        assert resolved.commitment_status is None

    def test_multi_homonym_unknown_handle_disambiguation_and_new_unscreened_fallback(
        self,
    ) -> None:
        homonym_dir = (
            ContactCandidateProfile(
                contact_id="c_amit_orga",
                display_name="Amit Sharma",
                primary_email="amit@orga.com",
                org_domain="orga.com",
                org_name="OrgAlpha",
            ),
            ContactCandidateProfile(
                contact_id="c_amit_orgb",
                display_name="Amit Sharma",
                primary_email="amit@orgb.com",
                org_domain="orgb.com",
                org_name="OrgBeta",
            ),
        )
        # Ambiguous unknown handle with exact name "Amit Sharma" and no prior-org cue
        ambig = resolve_contact_identity(
            inbound_handle="amit.sharma@newco.io",
            inbound_display_name="Amit Sharma",
            existing_contacts=homonym_dir,
            inbound_body_text="Checking in on next week's schedule.",
        )
        assert ambig.outcome_tag == "PENDING_CONTACT_DISAMBIGUATION"
        assert set(ambig.ambiguous_candidate_ids) == {"c_amit_orga", "c_amit_orgb"}
        assert ambig.isolate_prior_org_ledger is True

        # Unique textual continuity cue ("moved from OrgAlpha") resolves candidate to c_amit_orga
        uniquely_linked = resolve_contact_identity(
            inbound_handle="amit.sharma@newco.io",
            inbound_display_name="Amit Sharma",
            existing_contacts=homonym_dir,
            inbound_body_text="Hi! I moved from OrgAlpha to NewCo—this is my new email.",
        )
        assert uniquely_linked.link_status == AliasLinkStatus.QUARANTINED_JOB_MOVE
        assert uniquely_linked.matched_contact_id == "c_amit_orga"
        assert uniquely_linked.outcome_tag == "TEXTUAL_CONTINUITY_CANDIDATE"

        # Brand-new unknown contact -> NEW_UNSCREENED_CONTACT
        brand_new = resolve_contact_identity(
            inbound_handle="elena.vance@unknownstartup.ai",
            inbound_display_name="Elena Vance",
            existing_contacts=homonym_dir,
        )
        assert brand_new.link_status is None
        assert brand_new.matched_contact_id is None
        assert brand_new.suggested_tier == RelationshipTier.UNSCREENED
        assert brand_new.outcome_tag == "NEW_UNSCREENED_CONTACT"


class TestAdditionalEdgeCases:
    def test_contiguous_tail_angle_quotes_and_apple_mail_forward_banner(self) -> None:
        # >= 2 contiguous trailing `^>+` lines without an "On ... wrote:" header
        body_tail_quotes = (
            "Approved, proceed with Option B.\n\n"
            "> Option A costs $30k.\n"
            "> Option B costs $22k.\n"
        )
        res = strip_quotes_and_boilerplate(
            body_tail_quotes,
            subject="Re: Options",
            is_first_seen_thread=True,
        )
        assert res.authored_body_clean == "Approved, proceed with Option B."
        assert len(res.recovered_prior_segments) == 1
        assert "Option B costs $22k." in res.recovered_prior_segments[0].body_clean

        # Apple Mail "Begin forwarded message:"
        apple_fwd = (
            "FYI\n\n"
            "Begin forwarded message:\n\n"
            "From: DevOps <alerts@infra.io>\n"
            "Date: March 5, 2026 at 08:00:00 UTC\n"
            "To: Eng <eng@acme.com>\n"
            "Subject: Cert Renewal\n\n"
            "Renew TLS certificate CERT-404 before Sunday.\n"
        )
        res_apple = strip_quotes_and_boilerplate(
            apple_fwd,
            subject="Fwd: Cert Renewal",
            is_first_seen_thread=True,
        )
        assert res_apple.is_pure_forward is True
        assert len(res_apple.recovered_prior_segments) == 1
        assert res_apple.recovered_prior_segments[0].speaker_handle == "alerts@infra.io"

    def test_dst_timezones_cataphoric_pronoun_binding_and_retracted_value_non_binding(
        self,
    ) -> None:
        # Naive datetime rejected
        with pytest.raises(ValueError, match="timezone-aware"):
            normalize_spoken_utterances(["tomorrow"], anchor_utc=datetime(2026, 3, 2, 10, 0))

        # US/Eastern DST check: 2026-03-10 is after 2nd Sunday of March (EDT = UTC-4)
        anchor_edt = datetime(2026, 3, 10, 14, 0, 0, tzinfo=timezone.utc)
        turns = [
            UtteranceTurn(
                turn_index=0,
                text="Send $5,000—actually wait, make that $9,200 tomorrow",
            ),
            UtteranceTurn(
                turn_index=1,
                text="Confirmed, I will wire that right away.",
            ),
            UtteranceTurn(
                turn_index=2,
                text="Also I will approve this today:",
            ),
            UtteranceTurn(
                turn_index=3,
                text="Purchase order PO-707 for $14,000.",
            ),
        ]
        _, quantities, dates, links = normalize_spoken_utterances(
            turns,
            anchor_utc=anchor_edt,
            actor_tz="America/New_York",
        )
        # Turn 1 binds to turn 0's RETAINED $9,200 (never retracted $5,000)
        assert "9200" in links[1] or "$9,200" in links[1]
        assert "5,000" not in links[1] and "5000" not in links[1]
        # Turn 2 binds cataphorically (+1) to turn 3's PO-707
        assert "PO-707" in links[2]
        assert all(q.numeric_value != 5000.0 for q in quantities)
        # Tomorrow 2026-03-11 17:00 EDT (UTC-4) == 2026-03-11 21:00 UTC
        assert dates[0].resolved_utc == datetime(2026, 3, 11, 21, 0, 0, tzinfo=timezone.utc)

    def test_issue_resolution_over_72h_not_linked_and_currency_conflict_not_deduped(
        self,
    ) -> None:
        t0 = datetime(2026, 3, 1, 8, 0, 0, tzinfo=timezone.utc)
        turns = [
            ChatTurnInput(
                msg_id="i1",
                sender_handle="ops@acme.com",
                body_text="Cluster DB-77 is down with timeout errors",
                occurred_at_utc=t0,
            ),
            ChatTurnInput(
                msg_id="i2",
                sender_handle="ops@acme.com",
                body_text="Cluster DB-77 is fixed and restored now",
                occurred_at_utc=t0 + timedelta(hours=75),  # > 72h limit
            ),
        ]
        res = bundle_and_disentangle_chat(turns)
        assert len(res.bundles) == 2
        assert res.bundles[0].issue_resolution_pair_id is None
        assert res.bundles[1].issue_resolution_pair_id is None

        # Currency conflict ($5,000 vs ₹5,000) must NOT deduplicate
        curr_check = are_claims_cross_channel_duplicates(
            "Please wire $5,000 for INV-88 on Friday",
            "Please wire ₹5,000 for INV-88 on Friday",
        )
        assert curr_check.is_duplicate is False
        assert curr_check.has_numeric_or_date_mutation is True


# ============================================================================
# 6. Mandatory AST Purity, Zero-I/O & 6-Level Import DAG Gate
# ============================================================================


def test_pass4a_normalizers_ast_zero_io_allowed_stdlib_only_and_package_dag() -> None:
    expected_normalizer_files = [
        NORMALIZERS_ROOT / "__init__.py",
        NORMALIZERS_ROOT / "quote_stripper.py",
        NORMALIZERS_ROOT / "quote_chain_segmenter.py",
        NORMALIZERS_ROOT / "spoken_normalizer.py",
        NORMALIZERS_ROOT / "chat_bundler.py",
        NORMALIZERS_ROOT / "claim_fingerprint.py",
        NORMALIZERS_ROOT / "contact_continuity.py",
    ]
    for req_file in expected_normalizer_files:
        assert req_file.is_file(), f"Missing required Pass 4A module: {req_file}"

    allowed_normalizer_stdlib_roots = {
        "__future__",
        "re",
        "html",
        "hashlib",
        "hmac",
        "unicodedata",
        "difflib",
        "datetime",
        "decimal",
        "collections",
        "dataclasses",
        "typing",
        "math",
        "itertools",
        "uuid",
    }
    forbidden_io_or_layer_modules = {
        "sqlite3",
        "sqlalchemy",
        "httpx",
        "asyncio",
        "os",
        "sys",
        "pathlib",
        "io",
        "socket",
        "subprocess",
        "tempfile",
        "shutil",
        "zoneinfo",
        "core_platform",
    }

    # 1. Strict Zero-I/O & Allowed-Imports Law on `mail_organizer_v1/normalizers/*`
    for norm_file in sorted(NORMALIZERS_ROOT.rglob("*.py")):
        tree = ast.parse(norm_file.read_text(encoding="utf-8"), filename=str(norm_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                if isinstance(node.func, ast.Name) and node.func.id in {"open", "eval", "exec"}:
                    raise AssertionError(
                        f"Forbidden builtin call {node.func.id}() in {norm_file}:{node.lineno}"
                    )
                if isinstance(node.func, ast.Attribute) and node.func.attr in {"now", "utcnow"}:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {norm_file}:{node.lineno}"
                    )

            imported: list[str] = []
            if isinstance(node, ast.Import):
                imported.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                imported.append(node.module)

            for mod in imported:
                top = mod.split(".")[0]
                assert top not in forbidden_io_or_layer_modules, (
                    f"Forbidden I/O or host import '{mod}' in {norm_file}"
                )
                if top == "mail_organizer_v1":
                    parts = mod.split(".")
                    assert len(parts) >= 2 and parts[1] in {"contracts", "normalizers"}, (
                        f"normalizers/ may only import mail_organizer_v1.contracts "
                        f"(got '{mod}' in {norm_file})"
                    )
                else:
                    assert top in allowed_normalizer_stdlib_roots, (
                        f"Disallowed non-pure or unlisted import '{mod}' in {norm_file}"
                    )

    # 2. Package-wide 6-level import DAG & ClockPort law across all `mail_organizer_v1/**/*.py`
    layer_levels: dict[str, int] = {
        "contracts": 0,
        "platform_ext": 1,
        "storage": 2,
        "normalizers": 2,
        "domain": 2,
        "cognition": 3,
        "drafting": 3,
        "adapters": 4,
        "orchestrator": 5,
        "surfaces": 5,
    }
    forbidden_vendor_sdks = {
        "google",
        "google.genai",
        "google.generativeai",
        "anthropic",
        "openai",
        "ollama",
    }
    clock_file = (PACKAGE_ROOT / "contracts" / "clock.py").resolve()

    for py_file in sorted(PACKAGE_ROOT.rglob("*.py")):
        resolved = py_file.resolve()
        rel_parts = resolved.relative_to(PACKAGE_ROOT.resolve()).parts
        subpkg = rel_parts[0] if len(rel_parts) > 1 else ""
        src_level = layer_levels.get(subpkg)

        tree = ast.parse(resolved.read_text(encoding="utf-8"), filename=str(resolved))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr in {"now", "utcnow"} and resolved != clock_file:
                    raise AssertionError(
                        f"Forbidden .{node.func.attr}() call in {resolved}:{node.lineno}"
                    )

            mods: list[str] = []
            if isinstance(node, ast.Import):
                mods.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                mods.append(node.module)

            for mod in mods:
                top_mod = mod.split(".")[0]
                assert top_mod not in forbidden_vendor_sdks and mod not in forbidden_vendor_sdks
                if src_level is not None and mod.startswith("mail_organizer_v1."):
                    parts = mod.split(".")
                    if len(parts) >= 2 and parts[1] in layer_levels:
                        target_pkg = parts[1]
                        if target_pkg != subpkg:
                            assert layer_levels[target_pkg] < src_level, (
                                f"DAG violation in {resolved}: {subpkg} -> {target_pkg}"
                            )
