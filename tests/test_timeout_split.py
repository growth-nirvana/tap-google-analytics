"""A request Google times out on is made smaller instead of being sent again and again (Aria
gn-947291-ga4-46fb40, 2026-11-29: page_paths for 2026-11-01..29 at 100,000 rows a page timed out
9 times over 13 minutes and failed the run): a daily report's range is split in halves before any
of its rows are out, then the page halves; the rows come out once each."""

from __future__ import annotations

import copy
from datetime import date, timedelta

import grpc
import pytest
from google.analytics.data_v1beta.types import RunReportResponse
from google.api_core.exceptions import DeadlineExceeded
from singer_sdk._singerlib import RecordMessage

from tests.test_custom_reports import _make_tap, _metadata


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr("tap_google_analytics.quota_manager.time.sleep", lambda _s: None)


def _timeout():
    error = DeadlineExceeded("Deadline Exceeded")
    error._grpc_status_code = grpc.StatusCode.DEADLINE_EXCEEDED
    return error


def _days(start: str, end: str) -> list[str]:
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    return [(first + timedelta(days=i)).strftime("%Y%m%d") for i in range((last - first).days + 1)]


def _sync(report, config, too_big):
    """Sync `report` for property 1. The fake API has `rows_per_day` rows each day and times out
    on any request too_big(days, limit) says is too big. Returns the records, the requests."""
    tap, streams, analytics = _make_tap({"reports_list": [report], **config}, {"1": _metadata()})
    requests = []
    rows_per_day = 4

    def run_report(request):
        start, end = request.date_ranges[0].start_date, request.date_ranges[0].end_date
        days = _days(start, end)
        requests.append((start, end, request.offset, request.limit))
        if too_big(len(days), request.limit):
            raise _timeout()
        every = [(d, n) for d in days for n in range(rows_per_day)]
        page = every[request.offset : request.offset + request.limit]
        return RunReportResponse(
            dimension_headers=[{"name": report["dimensions"][0]}, {"name": "pagePath"}],
            metric_headers=[{"name": "sessions"}],
            rows=[
                {"dimension_values": [{"value": d}, {"value": f"/p{n}"}], "metric_values": [{"value": "1"}]}
                for d, n in page
            ],
            row_count=len(every),
        )

    analytics.run_report.side_effect = run_report
    messages = []
    tap.write_message = lambda message: messages.append(copy.deepcopy(message))
    stream = streams[report["name"]]
    stream._tap = tap
    stream.sync()
    records = [(m.record["date"], m.record["pagePath"]) for m in messages if isinstance(m, RecordMessage)]
    return records, requests


REPORT = {"name": "page_paths", "dimensions": ["date", "pagePath"], "metrics": ["sessions"]}
CONFIG = {"start_date": "2026-11-01", "end_date": "2026-11-08", "page_size": 8, "min_page_size": 2}


def test_a_timed_out_range_is_split_into_halves_and_every_row_comes_once():
    records, requests = _sync(REPORT, CONFIG, too_big=lambda days, limit: days > 2)
    assert sorted(records) == sorted((d, f"/p{n}") for d in _days("2026-11-01", "2026-11-08") for n in range(4))
    assert len(records) == len(set(records))
    # The first try of the 8 days is retried once, then halves, quarters.
    assert requests[:2] == [("2026-11-01", "2026-11-08", 0, 8)] * 2
    assert ("2026-11-01", "2026-11-04", 0, 8) in requests
    assert ("2026-11-01", "2026-11-02", 0, 8) in requests
    assert all(start != "2026-11-01" or end in ("2026-11-08", "2026-11-04", "2026-11-02") for start, end, *_ in requests)


def test_a_timeout_after_rows_are_out_shrinks_the_page_and_goes_on_from_there():
    # One day (never split), 4 rows; after the first page, pages over 1 row time out.
    config = {**CONFIG, "start_date": "2026-11-01", "end_date": "2026-11-01", "page_size": 2, "min_page_size": 1}
    calls = []

    def too_big(days, limit):
        calls.append(limit)
        return len(calls) > 1 and limit > 1

    records, requests = _sync(REPORT, config, too_big)
    assert records == [("20261101", f"/p{n}") for n in range(4)]
    assert requests == [
        ("2026-11-01", "2026-11-01", 0, 2),
        ("2026-11-01", "2026-11-01", 2, 2),
        ("2026-11-01", "2026-11-01", 2, 2),
        ("2026-11-01", "2026-11-01", 2, 1),
        ("2026-11-01", "2026-11-01", 3, 1),
    ]


def test_pages_shrink_down_to_the_smallest_then_fail_as_before():
    config = {**CONFIG, "start_date": "2026-11-01", "end_date": "2026-11-01", "page_size": 4, "min_page_size": 2,
              "max_transient_retries": 2}
    with pytest.raises(RuntimeError, match="Property ID '1'"):
        _sync(REPORT, config, too_big=lambda days, limit: True)


def test_a_weekly_report_is_not_split_but_its_pages_shrink():
    report = {"name": "weekly", "dimensions": ["yearWeek", "pagePath"], "metrics": ["sessions"]}
    config = {**CONFIG, "start_date": "2026-11-01", "end_date": "2026-11-07", "page_size": 8, "min_page_size": 2}
    tap, streams, analytics = _make_tap({"reports_list": [report], **config}, {"1": _metadata()})
    requests = []

    def run_report(request):
        start, end = request.date_ranges[0].start_date, request.date_ranges[0].end_date
        requests.append((start, end, request.offset, request.limit))
        if request.limit > 2:
            raise _timeout()
        rows = [{"dimension_values": [{"value": "202644"}, {"value": f"/p{n}"}], "metric_values": [{"value": "1"}]}
                for n in range(request.offset, min(request.offset + request.limit, 5))]
        return RunReportResponse(
            dimension_headers=[{"name": "yearWeek"}, {"name": "pagePath"}],
            metric_headers=[{"name": "sessions"}],
            rows=rows,
            row_count=5,
        )

    analytics.run_report.side_effect = run_report
    messages = []
    tap.write_message = lambda message: messages.append(copy.deepcopy(message))
    stream = streams["weekly"]
    stream._tap = tap
    stream.sync()
    paths = [m.record["pagePath"] for m in messages if isinstance(m, RecordMessage)]
    assert paths == [f"/p{n}" for n in range(5)]
    assert {(s, e) for s, e, *_ in requests} == {("2026-11-01", "2026-11-07")}
    assert [limit for *_, limit in requests if limit == 2] and all(limit in (8, 4, 2) for *_, limit in requests)
