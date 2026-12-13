"""v2.0.7 `PROC-C11`: alert-series latest-state, terminal resolution (0 live model calls)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from mail_organizer_v1.domain.triage_decision_policy import (
    choose_series_lead,
    extract_alert_series_info,
    is_series_terminal_notice,
)

_T0 = datetime(2026, 12, 10, 21, 0, tzinfo=timezone.utc)


def test_terminal_notice_detects_completion_from_automated_sender() -> None:
    assert is_series_terminal_notice("noreply@google.com", "Your account verification is complete")
    assert is_series_terminal_notice("no-reply@google.com", "Your spend cap limit has been reset")


def test_terminal_notice_rejects_open_progress_and_human_senders() -> None:
    assert not is_series_terminal_notice("noreply@google.com", "[Action required] More information is needed to verify your account")
    assert not is_series_terminal_notice("noreply@google.com", "Your account verification is in progress")
    assert not is_series_terminal_notice("noreply@google.com", "Your verification is not complete")
    assert not is_series_terminal_notice("gaurav@example.com", "Timesheet is complete")


def test_account_verification_series_keys_match() -> None:
    a = extract_alert_series_info("noreply@google.com", "[Action required] More information is needed to verify your account")
    b = extract_alert_series_info("noreply@google.com", "Your account verification is complete")
    assert a is not None and b is not None and a[0] == b[0]
    assert a[1] == 90 and b[1] == 30


def test_latest_terminal_resolves_older_high_severity_alert() -> None:
    members = [
        (90, _T0, False),
        (30, _T0 + timedelta(minutes=13), False),
        (30, _T0 + timedelta(hours=5), True),
    ]
    choice = choose_series_lead(members)
    assert choice.resolved is True
    assert choice.lead_index == 2
    assert set(choice.closed_indices) == {0, 1, 2}


def test_new_alert_after_terminal_reopens_episode() -> None:
    members = [
        (90, _T0, False),
        (30, _T0 + timedelta(hours=5), True),
        (90, _T0 + timedelta(days=2), False),
    ]
    choice = choose_series_lead(members)
    assert choice.resolved is False
    assert choice.lead_index == 2


def test_without_terminal_member_max_severity_rule_unchanged() -> None:
    members = [(50, _T0, False), (100, _T0 + timedelta(hours=1), False), (80, _T0 + timedelta(hours=2), False)]
    choice = choose_series_lead(members)
    assert choice.resolved is False
    assert choice.lead_index == 1
