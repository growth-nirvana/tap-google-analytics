"""Report filters: GA4's REST JSON and the proto field names both reach the request."""

from __future__ import annotations

import json
from unittest.mock import patch

import pytest
from google.analytics.data_v1beta.types import (
    DateRange,
    Filter,
    FilterExpression,
    RunReportRequest,
)

from tap_google_analytics.client import GoogleAnalyticsStream
from tap_google_analytics.filters import filter_errors, parse_filter
from tap_google_analytics.tap import TapGoogleAnalytics

# Edwards' Hotglue reports (proto field names).
EVENT_SNAKE = {
    "and_group": {
        "expressions": [
            {
                "filter": {
                    "field_name": "eventName",
                    "string_filter": {"match_type": "FULL_REGEXP", "value": ".*download.*"},
                }
            }
        ]
    }
}
PAGE_SNAKE = {
    "filter": {
        "field_name": "fullPageUrl",
        "string_filter": {"match_type": "PARTIAL_REGEXP", "value": "(?i).*(alta).*"},
    }
}
# The same filters in GA4's documented REST JSON.
EVENT_CAMEL = {
    "andGroup": {
        "expressions": [
            {
                "filter": {
                    "fieldName": "eventName",
                    "stringFilter": {"matchType": "FULL_REGEXP", "value": ".*download.*"},
                }
            }
        ]
    }
}
PAGE_CAMEL = {
    "filter": {
        "fieldName": "fullPageUrl",
        "stringFilter": {"matchType": "PARTIAL_REGEXP", "value": "(?i).*(alta).*"},
    }
}
METRIC_CAMEL = {
    "filter": {
        "fieldName": "sessions",
        "numericFilter": {"operation": "GREATER_THAN", "value": {"int64Value": "10"}},
    }
}


@pytest.mark.parametrize(("snake", "camel"), [(EVENT_SNAKE, EVENT_CAMEL), (PAGE_SNAKE, PAGE_CAMEL)])
def test_both_spellings_parse_to_the_same_expression(snake, camel):
    assert parse_filter(snake) == parse_filter(camel)
    assert parse_filter(json.dumps(snake)) == parse_filter(camel)


def test_parsed_filter_has_the_fields():
    expr = parse_filter(EVENT_SNAKE)
    inner = expr.and_group.expressions[0].filter
    assert inner.field_name == "eventName"
    assert inner.string_filter.match_type == Filter.StringFilter.MatchType.FULL_REGEXP
    assert inner.string_filter.value == ".*download.*"


def test_none_and_expressions_pass_through():
    assert parse_filter(None) is None
    expr = FilterExpression(filter=Filter(field_name="x"))
    assert parse_filter(expr) is expr


@pytest.mark.parametrize(
    ("report", "message"),
    [
        (
            {"name": "r", "dimensionFilter": {"filter": {"fieldNme": "eventName"}}},
            "report 'r' dimensionFilter",
        ),
        (
            {
                "name": "r",
                "dimensionFilter": {
                    "filter": {"fieldName": "x", "stringFilter": {"matchType": "NOPE"}}
                },
            },
            "NOPE",
        ),
        ({"name": "r", "metricFilter": "not json"}, "report 'r' metricFilter"),
    ],
)
def test_bad_filters_are_named(report, message):
    errors = filter_errors([report])
    assert len(errors) == 1
    assert message in errors[0]


def test_good_filters_have_no_errors():
    reports = [
        {"name": "a", "dimensionFilter": EVENT_SNAKE},
        {"name": "b", "dimensionFilter": PAGE_CAMEL, "metricFilter": METRIC_CAMEL},
        {"name": "c"},
    ]
    assert filter_errors(reports) == []


@pytest.mark.parametrize("dimension_filter", [EVENT_SNAKE, EVENT_CAMEL])
def test_report_definition_builds_a_request(dimension_filter):
    report_def = GoogleAnalyticsStream._generate_report_definition(
        {
            "name": "downloads",
            "dimensions": ["date", "eventName"],
            "metrics": ["eventCount"],
            "dimensionFilter": dimension_filter,
            "metricFilter": METRIC_CAMEL,
        }
    )
    request = RunReportRequest(
        property="properties/1",
        dimensions=report_def["dimensions"],
        metrics=report_def["metrics"],
        date_ranges=[DateRange(start_date="2026-01-01", end_date="2026-01-02")],
        dimension_filter=report_def["dimensionFilter"],
        metric_filter=report_def["metricFilter"],
    )
    assert request.dimension_filter == parse_filter(EVENT_CAMEL)
    assert request.metric_filter.filter.numeric_filter.value.int64_value == 10


def test_tap_refuses_a_bad_filter_before_any_request():
    config = {
        "property_ids": "1",
        "start_date": "2026-01-01",
        "client_id": "x",
        "client_secret": "x",
        "refresh_token": "x",
        "reports_list": [
            {
                "name": "downloads",
                "dimensions": ["date", "eventName"],
                "metrics": ["eventCount"],
                "dimensionFilter": {"filter": {"fieldNme": "eventName"}},
            }
        ],
    }
    with (
        patch.object(TapGoogleAnalytics, "_initialize_credentials"),
        patch.object(TapGoogleAnalytics, "_initialize_analytics"),
        patch.object(TapGoogleAnalytics, "_fetch_valid_api_metadata") as metadata,
        pytest.raises(ValueError, match="report 'downloads' dimensionFilter"),
    ):
        TapGoogleAnalytics(config=config, validate_config=True)
    metadata.assert_not_called()
