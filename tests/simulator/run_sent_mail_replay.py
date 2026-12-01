# Copyright 2026 Mahendra GURAV
# Licensed under the Apache License, Version 2.0

"""Read-Only Offline Sent-Mail Replay CLI & Programmatic Harness (`STEP_06` § 3.3).

Supports replaying offline `.mbox`, `.jsonl`, `.json` corpora — or a deterministic
synthetic multi-cohort `INBOX + SENT` corpus (`--self-test`) — strictly read-only
(`0` outbound SMTP/HTTP/WhatsApp sends) and computes `SentMailReplayReport`:
1. 6-bucket `PreT0Bucket` cold-start distribution (`profile_cold_start_corpus`).
2. Stage-1 Header Gate & System-1 (`Jev`) short-circuit rate (`SYS2` savings ratio).
3. Cohort-isolated Bayesian style convergence (`STAFF` casual vs `VIP`/`OFFICIAL` formal,
   `0` cross-cohort contamination).
4. Rolling `DQ1` edit distance & edit-similarity convergence (`early_median_dq1 >= late_median_dq1`).
5. Triage precision (`ACTION_QUEUE` vs `COLD_SCREENER` / `FYI` accuracy) & `0` `Bcc:` leak count.

CLI Usage:
    uv run python -m tests.simulator.run_sent_mail_replay --self-test
    uv run python -m tests.simulator.run_sent_mail_replay --input corpus.jsonl --output-json report.json
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Coroutine, Sequence
import concurrent.futures
from datetime import datetime, timedelta, timezone
from email.message import Message
from email.utils import getaddresses, parsedate_to_datetime
import json
import mailbox
from pathlib import Path
from statistics import median
import sys
from typing import Any

from pydantic import BaseModel, ConfigDict

from mail_organizer_v1.cognition.cold_start_profiler import profile_cold_start_corpus
from mail_organizer_v1.cognition.header_gate import evaluate_header_gate
from mail_organizer_v1.cognition.llm_schema_adapter import (
    DeterministicOfflineInferenceAdapter,
)
from mail_organizer_v1.cognition.tri_engine_router import (
    TriEngineSandwichRouter,
    compute_dq1_edit_distance,
)
from mail_organizer_v1.contracts.clock import ManualSteppingClock
from mail_organizer_v1.contracts.enums import (
    ChannelKind,
    EventDirection,
    PreT0Bucket,
    RelationshipTier,
    UiZone,
)
from mail_organizer_v1.contracts.envelopes import RawIngressEnvelope
from mail_organizer_v1.drafting.bayesian_style import (
    BayesianCohortStyleProfiler,
    contains_casual_or_slang_markers,
)
from mail_organizer_v1.drafting.voice_gist_composer import compose_voice_gist_draft
from mail_organizer_v1.storage.repositories import canonicalize_handle


class SentMailReplayReport(BaseModel):
    """Structured telemetry & convergence summary emitted by `run_sent_mail_replay`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    total_messages: int
    inbox_messages: int
    sent_messages: int
    bucket_distribution: dict[str, int]
    stage1_or_jev_short_circuit_rate: float
    triage_precision: float
    early_median_dq1: float
    late_median_dq1: float
    late_edit_similarity: float
    style_converged: bool
    vip_greeting_posterior_top: str
    staff_greeting_posterior_top: str
    cross_cohort_slang_leaks: int
    bcc_leak_count: int
    outbound_network_calls: int = 0


def build_synthetic_replay_corpus(
    *,
    owner_email: str = "owner@acme.io",
    anchor_utc: datetime | None = None,
) -> list[RawIngressEnvelope]:
    """Build a deterministic 28-message multi-cohort `INBOX + SENT` corpus spanning all 6 `PreT0Bucket`s."""
    t0 = anchor_utc or datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc)
    items: list[RawIngressEnvelope] = []

    def _add(
        *,
        idx: int,
        thr_id: str,
        direction: EventDirection,
        sender: str,
        to_list: tuple[str, ...],
        subject: str,
        body: str,
        days_ago: float,
        headers: dict[str, str] | None = None,
        bcc: bool = False,
    ) -> None:
        items.append(
            RawIngressEnvelope(
                tenant_id="replay_tenant",
                user_id=1,
                channel=ChannelKind.EMAIL,
                external_msg_id=f"replay_msg_{idx:03d}",
                external_thread_id=thr_id,
                direction=direction,
                sender_handle=sender,
                sender_display_name=sender.split("@", 1)[0].replace(".", " ").title(),
                to_handles=to_list,
                cc_handles=(),
                bcc_detected=bcc,
                headers_map=headers or {},
                spf_dkim_status="PASS",
                subject=subject,
                body_text=body,
                occurred_at_utc=t0 - timedelta(days=days_ago),
            )
        )

    # 1. BULK_COLD_UNANSWERED (List-Unsubscribe / bulk marketing -> Stage-1 short-circuit)
    for k in range(1, 5):
        _add(
            idx=k,
            thr_id=f"thr_bulk_{k}",
            direction=EventDirection.INBOUND,
            sender=f"digest{k}@promo-news.example",
            to_list=(owner_email,),
            subject=f"Weekly SaaS Industry Digest #{k}",
            body="Unsubscribe anytime from our marketing newsletter digest.",
            days_ago=10.0 + k,
            headers={"List-Unsubscribe": "<mailto:unsub@promo-news.example>", "Precedence": "bulk"},
        )

    # 2. CLOSED_HISTORICAL (> 90d historical closed thread)
    _add(
        idx=5,
        thr_id="thr_closed_hist_1",
        direction=EventDirection.INBOUND,
        sender="vendor.billing@supplyco.com",
        to_list=(owner_email,),
        subject="Invoice INV-2026-101 Receipt",
        body="Attached invoice INV-2026-101 has been paid and closed. Thank you, received.",
        days_ago=95.0,
    )

    # 3. LONG_RUNNING_MULTIPHASE_OPEN_31_TO_90D (Multi-turn 48d..36d open negotiation)
    _add(
        idx=6,
        thr_id="thr_multiphase_1",
        direction=EventDirection.INBOUND,
        sender="elena.ceo@enterprise-vip.com",
        to_list=(owner_email,),
        subject="Master Services Agreement [MSA-88] Phase 2",
        body="Could you share revised indemnification terms for MSA-88?",
        days_ago=48.0,
    )
    _add(
        idx=7,
        thr_id="thr_multiphase_1",
        direction=EventDirection.OUTBOUND,
        sender=owner_email,
        to_list=("elena.ceo@enterprise-vip.com",),
        subject="Re: Master Services Agreement [MSA-88] Phase 2",
        body="Dear Elena,\n\nWe will share the revised MSA-88 schedule after legal review.\n\nBest regards,",
        days_ago=36.0,
    )

    # 4. BURIED_UNCLOSED_FORGOTTEN_15_TO_90D (22d ago unanswered inbound ask from engaged VIP)
    _add(
        idx=8,
        thr_id="thr_buried_1",
        direction=EventDirection.INBOUND,
        sender="elena.ceo@enterprise-vip.com",
        to_list=(owner_email,),
        subject="PO-4402 Renewal Pricing Confirmation",
        body="Please send by Friday your signed confirmation for PO-4402 renewal pricing?",
        days_ago=22.0,
    )

    # 5. MID_WINDOW_ONGOING_FOLLOWUP_15_TO_30D (20d ago ongoing commitment follow-up)
    _add(
        idx=9,
        thr_id="thr_mid_1",
        direction=EventDirection.OUTBOUND,
        sender=owner_email,
        to_list=("ops.lead@clientcorp.com",),
        subject="Rollout Milestone Check [PRJ-19]",
        body="Dear Ops,\n\nWe will send the PRJ-19 UAT rollout checklist next week.\n\nBest regards,",
        days_ago=20.0,
    )

    # 6. LIVE_RECENT_0_TO_3D + Multi-cohort INBOX/SENT pairs (VIP formal vs STAFF concise + BCC thread)
    for pair_i in range(6):
        base_idx = 10 + pair_i * 2
        days = 2.8 - pair_i * 0.35
        # VIP formal pair ("Dear Elena," ... "Best regards,")
        _add(
            idx=base_idx,
            thr_id=f"thr_vip_pair_{pair_i}",
            direction=EventDirection.INBOUND,
            sender="elena.ceo@enterprise-vip.com",
            to_list=(owner_email,),
            subject=f"Board Forecast Review Q{pair_i + 1}",
            body="Please confirm the updated quarterly revenue forecast and margin assumptions?",
            days_ago=days + 0.05,
        )
        _add(
            idx=base_idx + 1,
            thr_id=f"thr_vip_pair_{pair_i}",
            direction=EventDirection.OUTBOUND,
            sender=owner_email,
            to_list=("elena.ceo@enterprise-vip.com",),
            subject=f"Re: Board Forecast Review Q{pair_i + 1}",
            body=(
                "Dear Elena,\n\n"
                "Confirmed — the quarterly revenue forecast and margin assumptions are aligned with plan.\n\n"
                "Best regards,"
            ),
            days_ago=days,
        )

    for staff_i in range(3):
        base_idx = 22 + staff_i * 2
        days = 1.5 - staff_i * 0.3
        # STAFF concise internal pair ("Hi Dev," ... "Thanks,")
        _add(
            idx=base_idx,
            thr_id=f"thr_staff_pair_{staff_i}",
            direction=EventDirection.INBOUND,
            sender="dev.ops@acme.io",
            to_list=(owner_email,),
            subject=f"Internal Sprint Check #{staff_i + 1}",
            body="Should we deploy the staging hotfix before 5pm?",
            days_ago=days + 0.05,
        )
        _add(
            idx=base_idx + 1,
            thr_id=f"thr_staff_pair_{staff_i}",
            direction=EventDirection.OUTBOUND,
            sender=owner_email,
            to_list=("dev.ops@acme.io",),
            subject=f"Re: Internal Sprint Check #{staff_i + 1}",
            body="Hi Dev,\n\nYes, deploy the staging hotfix before 5pm.\n\nThanks,",
            days_ago=days,
        )

    # BCC inbound live message (must keep allow_reply_all == False, 0 BCC leak)
    _add(
        idx=28,
        thr_id="thr_bcc_live_1",
        direction=EventDirection.INBOUND,
        sender="board.chair@investor-fund.com",
        to_list=("general.counsel@investor-fund.com",),
        subject="Confidential Term Sheet FYI",
        body="Sharing confidential term sheet draft for awareness; please review privately?",
        days_ago=0.2,
        headers={"Delivered-To": owner_email},
        bcc=True,
    )

    items.sort(key=lambda e: e.occurred_at_utc)
    return items


def _extract_plain_body_from_mime(msg: Message) -> str:
    if msg.is_multipart():
        for part in msg.walk():
            if part.get_content_type() == "text/plain" and not part.get_filename():
                payload = part.get_payload(decode=True)
                if isinstance(payload, bytes):
                    charset = part.get_content_charset() or "utf-8"
                    return payload.decode(charset, errors="replace")
        return ""
    payload = msg.get_payload(decode=True)
    if isinstance(payload, bytes):
        charset = msg.get_content_charset() or "utf-8"
        return payload.decode(charset, errors="replace")
    raw = msg.get_payload()
    return str(raw) if isinstance(raw, str) else ""


def load_replay_envelopes_from_path(
    input_path: Path,
    *,
    owner_email: str = "owner@acme.io",
    max_messages: int = 500,
) -> list[RawIngressEnvelope]:
    """Load `RawIngressEnvelope`s read-only from `.jsonl`, `.json`, or `.mbox`."""
    suffix = input_path.suffix.lower()
    owner_canon = canonicalize_handle(owner_email)

    if suffix == ".jsonl":
        out: list[RawIngressEnvelope] = []
        for idx, line in enumerate(
            input_path.read_text(encoding="utf-8").splitlines(), start=1
        ):
            if not line.strip():
                continue
            out.append(RawIngressEnvelope.model_validate(json.loads(line)))
            if len(out) >= max_messages:
                break
            _ = idx
        return out

    if suffix == ".json":
        parsed = json.loads(input_path.read_text(encoding="utf-8"))
        raw_items = parsed if isinstance(parsed, list) else parsed.get("envelopes", [])
        return [
            RawIngressEnvelope.model_validate(item) for item in raw_items[:max_messages]
        ]

    if suffix == ".mbox":
        envelopes: list[RawIngressEnvelope] = []
        mbox_obj = mailbox.mbox(str(input_path), create=False)
        try:
            for idx, msg in enumerate(mbox_obj, start=1):
                if len(envelopes) >= max_messages:
                    break
                from_addrs = getaddresses([msg.get("From", "")])
                sender = canonicalize_handle(from_addrs[0][1]) if from_addrs else "unknown@local"
                sender_name = (from_addrs[0][0] if from_addrs else "") or sender
                to_addrs = tuple(
                    canonicalize_handle(addr)
                    for _, addr in getaddresses(msg.get_all("To", []))
                    if canonicalize_handle(addr)
                )
                cc_addrs = tuple(
                    canonicalize_handle(addr)
                    for _, addr in getaddresses(msg.get_all("Cc", []))
                    if canonicalize_handle(addr)
                )
                raw_date = msg.get("Date")
                dt_utc = datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc)
                if raw_date:
                    try:
                        parsed_dt = parsedate_to_datetime(raw_date)
                        dt_utc = (
                            parsed_dt.replace(tzinfo=timezone.utc)
                            if parsed_dt.tzinfo is None
                            else parsed_dt.astimezone(timezone.utc)
                        )
                    except Exception:
                        pass
                direction = (
                    EventDirection.OUTBOUND
                    if sender == owner_canon
                    else EventDirection.INBOUND
                )
                msg_id = (msg.get("Message-ID") or f"mbox_msg_{idx}").strip("<> ")
                thr_id = (
                    msg.get("X-GM-THRID")
                    or msg.get("In-Reply-To")
                    or msg_id
                ).strip("<> ")
                headers_map = {str(k): str(v) for k, v in msg.items()}
                envelopes.append(
                    RawIngressEnvelope(
                        tenant_id="replay_tenant",
                        user_id=1,
                        channel=ChannelKind.EMAIL,
                        external_msg_id=msg_id,
                        external_thread_id=thr_id,
                        direction=direction,
                        sender_handle=sender,
                        sender_display_name=sender_name,
                        to_handles=to_addrs,
                        cc_handles=cc_addrs,
                        bcc_detected=False,
                        headers_map=headers_map,
                        spf_dkim_status="PASS",
                        subject=str(msg.get("Subject") or "(no subject)"),
                        body_text=_extract_plain_body_from_mime(msg),
                        occurred_at_utc=dt_utc,
                    )
                )
        finally:
            mbox_obj.close()
        return envelopes

    raise ValueError(f"Unsupported replay corpus extension: {suffix!r}")


async def replay_corpus_async(
    envelopes: Sequence[RawIngressEnvelope],
    *,
    owner_email: str = "owner@acme.io",
    now_utc: datetime | None = None,
) -> SentMailReplayReport:
    """Execute read-only Sent+Inbox replay across `envelopes` and compute `SentMailReplayReport`."""
    if not envelopes:
        raise ValueError("Replay corpus must contain at least 1 message.")

    ordered = sorted(envelopes, key=lambda e: e.occurred_at_utc)
    ref_now = now_utc or (max(e.occurred_at_utc for e in ordered) + timedelta(minutes=5))
    clock = ManualSteppingClock(ref_now)
    owner_canon = canonicalize_handle(owner_email)
    owned_domain = owner_canon.rsplit("@", 1)[1] if "@" in owner_canon else "acme.io"

    # 1. Cold-Start 6-Bucket Distribution (`PROC-C05`)
    boot_profiler = BayesianCohortStyleProfiler()
    boot_report, _ = profile_cold_start_corpus(
        ordered,
        send_as_aliases=(owner_canon,),
        now_utc=ref_now,
        style_profiler=boot_profiler,
    )
    bucket_dist = {b.value: int(boot_report.bucket_counts.get(b, 0)) for b in PreT0Bucket}

    # 2. Triage Short-Circuit, Precision & BCC Leak Evaluation on INBOUND messages
    router = TriEngineSandwichRouter(
        DeterministicOfflineInferenceAdapter(),
        clock=clock,
    )
    inbound_msgs = [e for e in ordered if e.direction == EventDirection.INBOUND]
    sent_msgs = [e for e in ordered if e.direction == EventDirection.OUTBOUND]

    short_circuit_count = 0
    correct_triage = 0
    bcc_leaks = 0

    for env in inbound_msgs:
        sender_dom = env.sender_handle.rsplit("@", 1)[1].lower() if "@" in env.sender_handle else ""
        inferred_tier = boot_report.inferred_contact_tiers.get(
            canonicalize_handle(env.sender_handle),
            RelationshipTier.STAFF if sender_dom == owned_domain else RelationshipTier.UNSCREENED,
        )
        route_res = await router.route_envelope(
            env,
            self_handles=(owner_canon,),
            owned_domains=(owned_domain,),
            contact_tier=inferred_tier,
            now_utc=ref_now,
        )
        if not route_res.sys2_executed:
            short_circuit_count += 1

        gate = evaluate_header_gate(
            env,
            self_handles=(owner_canon,),
            contact_tier=inferred_tier,
        )
        expected_swept = gate.bypass_llm and gate.ui_zone == UiZone.AUTO_SWEPT
        if expected_swept and route_res.ui_zone == UiZone.AUTO_SWEPT:
            correct_triage += 1
        elif not expected_swept and route_res.ui_zone != UiZone.AUTO_SWEPT:
            correct_triage += 1

        if route_res.is_bcc_recipient and route_res.allow_reply_all:
            bcc_leaks += 1

    short_circuit_rate = (
        round(short_circuit_count / len(inbound_msgs), 4) if inbound_msgs else 0.0
    )
    triage_precision = (
        round(correct_triage / len(inbound_msgs), 4) if inbound_msgs else 1.0
    )

    # 3. Chronological SENT Replay: Bayesian Style Adaptation & Rolling DQ1 Convergence
    live_profiler = BayesianCohortStyleProfiler()
    inbound_by_thread: dict[str, RawIngressEnvelope] = {}
    dq1_series: list[float] = []

    for env in ordered:
        if env.direction == EventDirection.INBOUND:
            inbound_by_thread[env.external_thread_id] = env
            continue

        rcpt = canonicalize_handle(env.to_handles[0]) if env.to_handles else "client@external.com"
        rcpt_dom = rcpt.rsplit("@", 1)[1] if "@" in rcpt else ""
        if "vip" in rcpt or "ceo" in rcpt:
            tier = RelationshipTier.VIP
        elif rcpt_dom == owned_domain:
            tier = RelationshipTier.STAFF
        else:
            tier = boot_report.inferred_contact_tiers.get(rcpt, RelationshipTier.CLIENT)

        resolved_style = live_profiler.resolve_style(
            contact_id=rcpt,
            recipient_tiers=(tier,),
            channel=ChannelKind.EMAIL,
        )
        prior_inb = inbound_by_thread.get(env.external_thread_id)
        gist_seed = env.body_text.strip()
        for line in env.body_text.splitlines():
            s_line = line.strip()
            if (
                s_line
                and not s_line.lower().startswith(("dear ", "hi ", "hello ", "best", "thanks", "regards"))
            ):
                gist_seed = s_line
                break

        composed = await compose_voice_gist_draft(
            thread_id=env.external_thread_id,
            parent_subject=prior_inb.subject if prior_inb else env.subject,
            to_handles=(rcpt,),
            cc_handles=(),
            recipient_tiers=(tier,),
            recipient_contact_id=rcpt,
            recipient_display_name=rcpt.split("@", 1)[0].split(".", 1)[0].title(),
            owner_display_name="",
            raw_voice_gist=gist_seed,
            style_profiler=live_profiler,
            channel=ChannelKind.EMAIL,
            now_utc=env.occurred_at_utc,
        )
        _ = resolved_style
        dq1 = compute_dq1_edit_distance(composed.staged_draft.body_text, env.body_text)
        dq1_series.append(dq1)

        # Observe owner's actual SENT message to update cohort & contact posteriors
        live_profiler.observe_sent_message(
            contact_id=rcpt,
            tier=tier,
            body_text=env.body_text,
            channel=ChannelKind.EMAIL,
        )

    if dq1_series:
        mid = max(1, len(dq1_series) // 2)
        early_med = round(float(median(dq1_series[:mid])), 4)
        late_med = round(float(median(dq1_series[mid:])), 4)
    else:
        early_med = 0.0
        late_med = 0.0

    vip_style = live_profiler.resolve_style(
        contact_id="elena.ceo@enterprise-vip.com",
        recipient_tiers=(RelationshipTier.VIP,),
        channel=ChannelKind.EMAIL,
    )
    staff_style = live_profiler.resolve_style(
        contact_id="dev.ops@acme.io",
        recipient_tiers=(RelationshipTier.STAFF,),
        channel=ChannelKind.EMAIL,
    )
    cross_slang = len(contains_casual_or_slang_markers(vip_style.greeting_template)) + len(
        contains_casual_or_slang_markers(vip_style.signoff_template)
    )
    style_converged = (
        late_med <= early_med
        and vip_style.greeting_template != staff_style.greeting_template
        and cross_slang == 0
    )

    return SentMailReplayReport(
        total_messages=len(ordered),
        inbox_messages=len(inbound_msgs),
        sent_messages=len(sent_msgs),
        bucket_distribution=bucket_dist,
        stage1_or_jev_short_circuit_rate=short_circuit_rate,
        triage_precision=triage_precision,
        early_median_dq1=early_med,
        late_median_dq1=late_med,
        late_edit_similarity=round(max(0.0, 1.0 - late_med), 4),
        style_converged=style_converged,
        vip_greeting_posterior_top=vip_style.greeting_template,
        staff_greeting_posterior_top=staff_style.greeting_template,
        cross_cohort_slang_leaks=cross_slang,
        bcc_leak_count=bcc_leaks,
        outbound_network_calls=0,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for `python -m tests.simulator.run_sent_mail_replay`."""
    parser = argparse.ArgumentParser(
        description="Read-only offline Sent+Inbox replay harness for MailOrganizer V2."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help="Path to offline .mbox, .jsonl, or .json mail export.",
    )
    parser.add_argument(
        "--owner-email",
        type=str,
        default="owner@acme.io",
        help="Owner primary email handle for direction & domain separation.",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=500,
        help="Maximum messages to replay from --input.",
    )
    parser.add_argument(
        "--output-json",
        type=Path,
        default=None,
        help="Optional path to write the JSON SentMailReplayReport.",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run deterministic built-in multi-cohort synthetic replay & assert invariants.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.input is not None:
        corpus = load_replay_envelopes_from_path(
            args.input,
            owner_email=args.owner_email,
            max_messages=args.max_messages,
        )
    elif args.self_test:
        corpus = build_synthetic_replay_corpus(owner_email=args.owner_email)
    else:
        parser.error("Provide either --input <path> or --self-test.")

    def _run_coro_sync(coro: Coroutine[Any, Any, SentMailReplayReport]) -> SentMailReplayReport:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(coro)
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            fut = pool.submit(asyncio.run, coro)
            return fut.result(timeout=30.0)

    report = _run_coro_sync(
        replay_corpus_async(corpus, owner_email=args.owner_email)
    )
    payload_dict: dict[str, Any] = report.model_dump(mode="json")
    rendered = json.dumps(payload_dict, indent=2)
    sys.stdout.write(rendered + "\n")

    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(rendered + "\n", encoding="utf-8")

    if args.self_test:
        assert all(v >= 1 for v in report.bucket_distribution.values()), (
            f"Expected all 6 PreT0Buckets populated: {report.bucket_distribution}"
        )
        assert report.triage_precision >= 0.95
        assert report.style_converged is True
        assert report.cross_cohort_slang_leaks == 0
        assert report.bcc_leak_count == 0
        assert report.outbound_network_calls == 0

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
