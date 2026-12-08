"""GA4 report filters (``dimensionFilter``, ``metricFilter``) as API FilterExpressions."""

from __future__ import annotations

import json
import typing as t

from google.analytics.data_v1beta.types import FilterExpression

FILTER_KEYS = ("dimensionFilter", "metricFilter")


def parse_filter(value: t.Any) -> FilterExpression | None:
    """Return a report filter as a FilterExpression.

    Accepts the GA4 REST JSON form (``andGroup``, ``fieldName``, ``stringFilter``) and the
    proto field names (``and_group``, ``field_name``, ``string_filter``), as a dict or a JSON
    string. Unknown fields and bad enum values raise ValueError (protobuf's ParseError).
    """
    if value is None or isinstance(value, FilterExpression):
        return value
    text = value if isinstance(value, str) else json.dumps(value)
    return FilterExpression.from_json(text)


def filter_errors(reports: t.Iterable[dict]) -> list[str]:
    """One line per report filter the GA4 API would refuse to build a request from."""
    errors = []
    for report in reports:
        for key in FILTER_KEYS:
            if report.get(key) is None:
                continue
            try:
                parse_filter(report[key])
            except Exception as e:  # noqa: BLE001 - ParseError, TypeError, JSON errors
                errors.append(f"report '{report.get('name')}' {key}: {e}")
    return errors
