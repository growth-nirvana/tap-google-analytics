"""Custom client handling, including GoogleAnalyticsStream base class."""

from __future__ import annotations

import copy
import functools
import json
import sys
import typing as t
from datetime import date, datetime, timedelta, timezone
import uuid

from google.analytics.data_v1beta.types import (
    DateRange,
    Metric,
    RunReportRequest,
    RunReportResponse,
)
from singer_sdk import typing as th
from singer_sdk.streams import Stream

from tap_google_analytics.error import TapGaQuotaExhaustedError
from tap_google_analytics.error import describe_error
from tap_google_analytics.error import is_permission_denied_error
from tap_google_analytics.error import is_quota_error
from tap_google_analytics.filters import parse_filter
from tap_google_analytics.error import is_timeout_error
from tap_google_analytics.property_ids import get_configured_property_ids
from tap_google_analytics.quota_manager import DEFAULT_TRANSIENT_RETRIES, QuotaManager
from tap_google_analytics.time_dimensions import (
    date_windows,
    get_time_dimension,
    period_start,
    snap_to_period_start,
)
if t.TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

if sys.version_info < (3, 11):
    from backports.datetime_fromisoformat import MonkeyPatch

    MonkeyPatch.patch_fromisoformat()


# Stream state key: {property_id: last day of the last date window finished} for a sync that
# has not finished yet. A run that stops resumes each property the day after it; a stream that
# finishes removes it.
PROGRESS_KEY = "property_progress"
# Stream state key: {property_id: last day pulled}, kept across runs. Each property resumes from
# its own bookmark (less the lookback), so a property added to a connection starts at start_date
# instead of the stream's bookmark (Aria gn-947291-ga4-8a53c1: a property swapped in got 30 days).
BOOKMARKS_KEY = "property_bookmarks"
LOOKBACK = timedelta(days=30)
# Rows per page (the API's maximum is 250,000) and the smallest page a timeout shrinks it to.
DEFAULT_PAGE_SIZE = 100000
DEFAULT_MIN_PAGE_SIZE = 10000
# Timed-out attempts at one request before it is made smaller (fewer days, then fewer rows).
TIMEOUT_RETRIES_BEFORE_SPLIT = 1
# Time dimensions whose rows are one per day or hour: a window can be split into days without
# changing any row (a week's or month's row would be split in two).
SPLITTABLE_TIME_DIMENSIONS = ("date", "dateHour")


class GoogleAnalyticsStream(Stream):
    """Stream class for GoogleAnalytics streams."""

    _shared_run_id = None  # Class variable to store the run_id shared across all streams

    def __init__(self, *args, **kwargs) -> None:
        """Init GoogleAnalyticsStream."""
        self.report = kwargs.pop("ga_report")
        self.dimensions_ref = kwargs.pop("ga_dimensions_ref")
        self.metrics_ref = kwargs.pop("ga_metrics_ref")
        # {property_id: (dimensions, metrics)}; missing properties get every field
        self.property_metadata = kwargs.pop("ga_property_metadata", None) or {}
        self.analytics = kwargs.pop("ga_analytics_client")
        self.time_dimension = get_time_dimension(self.report["dimensions"])
        self._logged_dropped_fields: set[str] = set()

        super().__init__(*args, **kwargs)

        self.end_date = self._get_end_date()
        self.property_ids = get_configured_property_ids(self.config)
        self.page_size = max(1, int(self.config.get("page_size") or DEFAULT_PAGE_SIZE))
        self.min_page_size = min(
            self.page_size, max(1, int(self.config.get("min_page_size") or DEFAULT_MIN_PAGE_SIZE))
        )
        tap = getattr(self, "_tap", None)
        self.quota_manager = getattr(tap, "quota_manager", None) or QuotaManager(
            min_request_interval=float(self.config.get("request_delay_seconds", 0.5)),
            max_hourly_retries=int(self.config.get("quota_max_hourly_retries", 24)),
            hourly_action=str(self.config.get("quota_hourly_action") or "wait"),
            max_transient_retries=int(
                self.config.get("max_transient_retries", DEFAULT_TRANSIENT_RETRIES)
            ),
        )

        # Generate a unique run_id for this tap run if not already set
        if GoogleAnalyticsStream._shared_run_id is None:
            GoogleAnalyticsStream._shared_run_id = int(datetime.now().timestamp() * 1000)

    @property
    def run_id(self) -> str:
        """Return the unique run_id for this tap run."""
        return GoogleAnalyticsStream._shared_run_id

    def _get_end_date(self):
        end_date_config = self.config.get("end_date")
        if not end_date_config:
            return datetime.now(timezone.utc).strftime("%Y-%m-%d")
            
        try:
            # Try parsing as ISO format first
            parsed = datetime.fromisoformat(end_date_config.replace('Z', '+00:00'))
        except ValueError:
            # If that fails, try parsing as YYYY-MM-DD
            parsed = datetime.strptime(end_date_config, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            
        return parsed.strftime("%Y-%m-%d")

    def _parse_dimension_type(self, attribute, dimensions_ref):
        if attribute in dimensions_ref:
            return self._parse_other_attrb_type(dimensions_ref[attribute])
        self.logger.critical("Unsupported GA type: %s", type)
        sys.exit(1)

    def _parse_metric_type(self, attribute, metrics_ref):
        # Custom Google Analytics Metrics {ga:goalXXStarts, ga:metricXX, ... }
        # We always treat them as strings as we can not be sure of
        # their data type
        if (
            (attribute.startswith("goal"))
            and attribute.endswith(
                (
                    "Starts",
                    "Completions",
                    "Value",
                    "ConversionRate",
                    "Abandons",
                    "AbandonRate",
                )
            )
        ) or attribute.startswith(("metric", "calcMetric")):
            return "string"

        if attribute in metrics_ref:
            return self._parse_other_attrb_type(metrics_ref[attribute])

        self.logger.critical("Unsupported GA type: %s", type)
        sys.exit(1)

    def _parse_other_attrb_type(self, attr_type):
        data_type = "string"

        if attr_type in ["integer"]:
            data_type = "integer"
        elif attr_type in ["float", "percent", "time", "seconds"]:
            data_type = "number"

        return data_type

    def _lookup_data_type(self, field_type, attribute, dimensions_ref, metrics_ref):
        """Get the data type of a metric or a dimension."""
        if field_type == "dimension":
            return self._parse_dimension_type(attribute, dimensions_ref)

        if field_type == "metric":
            return self._parse_metric_type(attribute, metrics_ref)

        self.logger.critical("Unsupported GA type: %s", field_type)
        sys.exit(1)

    @staticmethod
    def _generate_report_definition(report_def_raw):
        report_definition = {
            "metrics": [],
            "dimensions": [],
            "metricFilter": None,
            "dimensionFilter": None,
        }

        for dimension in report_def_raw["dimensions"]:
            report_definition["dimensions"].append({"name": dimension})

        for metric in report_def_raw["metrics"]:
            report_definition["metrics"].append(Metric(name=metric))

        # GA4's REST JSON (andGroup, fieldName) or the proto names (and_group, field_name).
        report_definition["metricFilter"] = parse_filter(report_def_raw.get("metricFilter"))
        report_definition["dimensionFilter"] = parse_filter(report_def_raw.get("dimensionFilter"))

        # Add segmentIds to the request if the stream contains them
        if "segments" in report_def_raw:
            report_definition["segments"] = [
                {"segmentId": segment_id} for segment_id in report_def_raw["segments"]
            ]
        return report_definition

    def _request_data(
        self,
        api_report_def,
        state_filter: str,
        next_page_token: t.Any | None,
        end_date: str | None = None,
    ) -> RunReportResponse:
        return self._query_api(api_report_def, state_filter, next_page_token, end_date=end_date)

    def _start_date(self) -> date:
        # Handles both YYYY-MM-DD and ISO format dates
        return max(period_start("date", self.config["start_date"]), date(2019, 1, 1))

    def _snap(self, day: date) -> str:
        # Start on a week / month boundary so the first period is complete
        if self.time_dimension:
            day = snap_to_period_start(self.time_dimension, day)
        # state bookmarks need to be reformatted for API requests
        return date.strftime(day, "%Y-%m-%d")

    def _get_state_filter(self, context: Context | None) -> str:
        """Return the stream's start from its SDK bookmark (state before per-property ones)."""
        state = self.get_context_state(context)
        state_bookmark = state.get("replication_key_value")

        if state_bookmark:
            # The bookmark is a value of the report's time dimension
            # (YYYYMMDD, YYYYMMDDHH, YYYYWW or YYYYMM): resume from its period start
            parsed = period_start(self.time_dimension or "date", state_bookmark)
            parsed = max(parsed, date(2019, 1, 1))
            # Only apply lookback window if we have a state bookmark
            parsed = parsed - LOOKBACK
        else:
            parsed = self._start_date()
        return self._snap(parsed)

    def _property_bookmarks(self, state: dict, property_ids: list[str]) -> dict[str, str]:
        """Return {property_id: last day pulled}.

        State written before per-property bookmarks has one bookmark for the stream: it is given
        to every property configured now (they were the ones synced, as far as state can tell),
        except backfill_properties, so an upgrade pulls nothing again. From then on a property
        without a bookmark is new and starts at start_date.
        """
        bookmarks = state.get(BOOKMARKS_KEY)
        if bookmarks is not None or not self.time_dimension:
            return dict(bookmarks or {})
        legacy = state.get("replication_key_value")
        if not legacy:
            return {}
        day = max(period_start(self.time_dimension, legacy), date(2019, 1, 1)).isoformat()
        backfill = self._backfill_properties()
        seeded = {property_id: day for property_id in property_ids if property_id not in backfill}
        self.logger.info(
            "Report %s: per-property bookmarks start from the stream's bookmark %s for %s",
            self.name,
            day,
            ", ".join(sorted(seeded)) or "no property",
        )
        return seeded

    def _backfill_properties(self) -> set[str]:
        ids = self.config.get("backfill_properties") or []
        return {str(p).strip().removeprefix("properties/") for p in ids}

    def _bookmark_start(self, property_id: str, bookmarks: dict[str, str]) -> str:
        """Return where this property starts.

        start_date when it has no bookmark (new) or is listed in backfill_properties, else its
        bookmark less the lookback.
        """
        if not self.time_dimension:
            return self._snap(self._start_date())
        bookmark = bookmarks.get(property_id)
        if property_id in self._backfill_properties():
            self.logger.info(
                "Report %s: property %s backfills from start_date", self.name, property_id
            )
            return self._snap(self._start_date())
        if not bookmark:
            self.logger.info(
                "Report %s: property %s has no bookmark; starting at start_date",
                self.name,
                property_id,
            )
            return self._snap(self._start_date())
        return self._snap(max(date.fromisoformat(bookmark), date(2019, 1, 1)) - LOOKBACK)

    def _report_for_property(self, property_id: str) -> dict | None:
        """Return the report without the fields this property does not have.

        Custom dimensions/metrics only exist on some properties. Fields are
        dropped only when the property's metadata was fetched; they are emitted
        as null. Returns None when no metric is left to request.
        """
        metadata = self.property_metadata.get(property_id)
        if metadata is None:
            return self.report

        property_dimensions, property_metrics = metadata
        dimensions = [
            d
            for d in self.report["dimensions"]
            if d in property_dimensions or d not in self.dimensions_ref
        ]
        metrics = [
            m
            for m in self.report["metrics"]
            if m in property_metrics or m not in self.metrics_ref
        ]
        dropped = [d for d in self.report["dimensions"] if d not in dimensions] + [
            m for m in self.report["metrics"] if m not in metrics
        ]
        if not dropped:
            return self.report

        if property_id not in self._logged_dropped_fields:
            self._logged_dropped_fields.add(property_id)
            self.logger.warning(
                "Report %s: property %s does not have %s; requesting without them "
                "and emitting them as null.",
                self.name,
                property_id,
                ", ".join(dropped),
            )
        if not metrics:
            self.logger.warning(
                "Report %s: property %s has none of the report's metrics; skipping it.",
                self.name,
                property_id,
            )
            return None

        report = dict(self.report)
        report["dimensions"] = dimensions
        report["metrics"] = metrics
        return report

    def _request_records(self, context: Context | None) -> t.Iterable[dict]:
        """Request records from multiple properties."""

        """Request records from REST endpoint(s), returning response records.

        If pagination is detected, pages will be recursed automatically.

        Args:
            context: Stream partition or context dictionary.

        Yields:
            An item for every record in the response.

        Raises:
            RuntimeError: If a loop in pagination is detected. That is, when two
                consecutive pagination tokens are identical.
        """

        property_ids = get_configured_property_ids(self.config)

        state = self.get_context_state(context)
        progress: dict[str, str] = dict(state.get(PROGRESS_KEY) or {})
        bookmarks = self._property_bookmarks(state, property_ids)
        if self.time_dimension:
            state[BOOKMARKS_KEY] = dict(bookmarks)
        end = date.fromisoformat(self.end_date)

        # Fetch data for each property; skip properties we no longer have access to
        for property_id in property_ids:
            self.property_id = property_id  # Set current property_id for API calls
            property_report = self._report_for_property(property_id)
            if property_report is None:
                continue
            api_report_def = self._generate_report_definition(property_report)
            bookmark_start = self._bookmark_start(property_id, bookmarks)
            start = self._property_start(property_id, bookmark_start, progress)

            try:
                for window_start, window_end in self._windows(start, end):
                    yield from self._request_window(
                        api_report_def, window_start.isoformat(), window_end.isoformat()
                    )
                    # Every row of the window is out: say so, so a run that stops later
                    # resumes this property after it.
                    progress[property_id] = window_end.isoformat()
                    if self.time_dimension:
                        done = max(bookmarks.get(property_id, ""), window_end.isoformat())
                        bookmarks[property_id] = done
                        state[BOOKMARKS_KEY] = dict(bookmarks)
                    self._checkpoint(state, progress)
            except Exception as e:
                if is_permission_denied_error(e):
                    self.logger.warning(
                        "Skipping property ID %s (no access): %s",
                        property_id,
                        e,
                    )
                    continue
                raise

        # The stream finished: each property's bookmark says where its next run starts.
        state.pop(PROGRESS_KEY, None)

    def _windows(self, start: date, end: date) -> list[tuple[date, date]]:
        """The date windows to request, each checkpointed when done (config date_windows)."""
        if not self.config.get("date_windows", True):
            return [(start, end)] if start <= end else []
        return date_windows(self.time_dimension, start, end)

    def _property_start(self, property_id: str, state_filter: str, progress: dict) -> date:
        """Where this property starts: the stream's start, or, when a run that stopped had
        finished windows of it, the period after the last one."""
        start = date.fromisoformat(state_filter)
        done = progress.get(property_id)
        if not done:
            return start
        if not self.time_dimension:
            # Its rows add up the whole range: finished for this range, or pulled again whole.
            return date.fromisoformat(self.end_date) + timedelta(days=1) if done >= self.end_date else start
        resume = date.fromisoformat(done) + timedelta(days=1)
        if self.time_dimension:
            resume = snap_to_period_start(self.time_dimension, resume)
        if resume > start:
            self.logger.info(
                "Report %s: property %s resumes at %s (pulled through %s before)",
                self.name,
                property_id,
                resume.isoformat(),
                done,
            )
            return resume
        return start

    def _checkpoint(self, state: dict, progress: dict[str, str]) -> None:
        """Write a STATE now: every record sent so far is vouched for (Singer targets load up to
        the last STATE; Aria's singer-connector loads up to it when a run stops early)."""
        state[PROGRESS_KEY] = dict(progress)
        self._is_state_flushed = False
        self._write_state_message()

    def _request_window(self, api_report_def, start: str, end: str) -> t.Iterable[dict]:
        """Every row of one property's report for start..end, page by page.

        When Google times out (504 / DEADLINE_EXCEEDED) on a request, it is made smaller
        instead of being sent again and again (Aria gn-947291-ga4-46fb40: page_paths for
        2026-11-01..29, 100,000 rows a page, timed out 9 times over 13 minutes):
        - before any row of the range is out, a daily (or hourly) report's range is split in
          two halves, each requested on its own, down to one day;
        - after that, or when the range cannot be split, the page shrinks by half, down to
          min_page_size, and the next page starts where the rows sent stop.
        At the smallest request a timeout is retried as any transient error is.
        """
        offset = 0
        page_size = self.page_size
        first, last = date.fromisoformat(start), date.fromisoformat(end)
        while True:
            can_split = offset == 0 and first < last and self.time_dimension in SPLITTABLE_TIME_DIMENSIONS
            can_shrink = page_size > self.min_page_size
            try:
                resp = self._query_api(
                    api_report_def,
                    start,
                    end_date=end,
                    offset=offset,
                    limit=page_size,
                    max_timeout_retries=TIMEOUT_RETRIES_BEFORE_SPLIT if (can_split or can_shrink) else None,
                    log_failure=not (can_split or can_shrink),
                )
            except Exception as e:
                if not is_timeout_error(e) or not (can_split or can_shrink):
                    raise
                if can_split:
                    middle = first + (last - first) // 2
                    self.logger.warning(
                        "GA4 timed out on property %s, stream %s, %s..%s; requesting %s..%s and "
                        "%s..%s on their own",
                        self.property_id, self.name, start, end,
                        start, middle.isoformat(), (middle + timedelta(days=1)).isoformat(), end,
                    )
                    yield from self._request_window(api_report_def, start, middle.isoformat())
                    yield from self._request_window(
                        api_report_def, (middle + timedelta(days=1)).isoformat(), end
                    )
                    return
                page_size = max(self.min_page_size, page_size // 2)
                self.logger.warning(
                    "GA4 timed out on property %s, stream %s, %s..%s, offset %s; pages of %s "
                    "rows from here",
                    self.property_id, self.name, start, end, offset, page_size,
                )
                continue

            yield from self._parse_response(resp)
            offset += page_size
            if not resp or offset >= resp.row_count:
                return

    def _get_next_page_token(self, response: RunReportResponse, previous_token) -> t.Any:
        """Get the next page token from a response.

        Args:
            response: The response from the API.
            previous_token: The previous page token.

        Returns:
            The next page token, or None if there are no more pages.
        """
        previous_token = previous_token or 0
        next_token = previous_token + 1
        total_rows = response.row_count
        return next_token if total_rows >= next_token * self.page_size else None

    def _parse_response(self, response):
        if not response:
            return
        dimensionHeaders = [d.name for d in response.dimension_headers]  # noqa: N806
        metricHeaders = [mh.name for mh in response.metric_headers]  # noqa: N806

        for row in response.rows:
            record = {}
            dimensions = [d.value for d in row.dimension_values]
            dateRangeValues = row.metric_values  # noqa: N806

            for header, dimension in zip(dimensionHeaders, dimensions):
                data_type = self._lookup_data_type(
                    "dimension", header, self.dimensions_ref, self.metrics_ref
                )

                # Convert empty strings to "(no value)", preserve "(not set)" values
                if not dimension and dimension != "(not set)":
                    value = "(no value)"
                elif data_type == "integer":
                    value = int(dimension)
                elif data_type == "number":
                    value = float(dimension)
                else:
                    value = dimension

                record[header] = value

            for metric_name, value in zip(metricHeaders, dateRangeValues):
                metric_type = self._lookup_data_type(
                    "metric", metric_name, self.dimensions_ref, self.metrics_ref
                )

                if hasattr(value, "value"):
                    value = value.value  # noqa: PLW2901

                # Convert empty strings to "(no value)", preserve "(not set)" values for metrics
                if not value and value != "(not set)":
                    value = "(no value)"
                elif metric_type == "integer":
                    value = int(value)  # noqa: PLW2901
                elif metric_type == "number":
                    value = float(value)  # noqa: PLW2901

                record[metric_name] = value

            # Fields this property does not have were not requested
            for field in (*self.report["dimensions"], *self.report["metrics"]):
                record.setdefault(field, None)

            # Weekly / monthly / hourly reports also get the period's first day
            # as `date` so loaders can partition and replace by date
            if self.time_dimension and self.time_dimension != "date":
                try:
                    record["date"] = period_start(
                        self.time_dimension, record[self.time_dimension]
                    ).strftime("%Y%m%d")
                except (TypeError, ValueError):
                    record["date"] = None

            # Add the property_id to each record. This is used to identify the property in the API response so that we can load multiple properties in the same sync eventually.
            record["property_id"] = f"properties/{self.property_id}"

            # Also add the [start_date,end_date) used for the report
            record["report_start_date"] = self.config.get("start_date")
            record["report_end_date"] = self.end_date

            # Add run_id to every record
            record["run_id"] = self.run_id

            yield record

    def _query_api(
        self,
        report_definition,
        state_filter,
        pageToken=None,
        end_date=None,
        *,
        offset: int | None = None,
        limit: int | None = None,
        max_timeout_retries: int | None = None,
        log_failure: bool = True,
    ) -> RunReportResponse:
        """Run one page of the report for the current property.

        QuotaManager retries quota waits, rate limits, server errors and dropped connections.
        When it gives up, a ``REQUEST FAILED {json}`` line says which request failed and what
        Google returned (property, stream, date range, offset, HTTP / gRPC status, reason,
        attempts), and the error raised names the property.
        """
        limit = limit or self.page_size
        offset = (pageToken or 0) * limit if offset is None else offset
        end_date = end_date or self.end_date
        request = RunReportRequest(
            property=f"properties/{self.property_id}",
            dimensions=report_definition["dimensions"],
            metrics=report_definition["metrics"],
            date_ranges=[DateRange(start_date=state_filter, end_date=end_date)],
            limit=limit,
            metric_filter=report_definition["metricFilter"],
            dimension_filter=report_definition["dimensionFilter"],
            offset=offset,
            return_property_quota=True,
        )
        label = (
            f"property {self.property_id}, stream {self.name}, "
            f"{state_filter}..{end_date}, offset {offset}"
        )

        try:
            return self.quota_manager.call(
                self.analytics.run_report,
                request,
                max_timeout_retries=max_timeout_retries,
                label=label,
                quota_context={"property_id": self.property_id, "stream": self.name},
            )
        except TapGaQuotaExhaustedError:
            # quota_hourly_action "exit": its QUOTA EXHAUSTED line is logged; the tap stops.
            raise
        except Exception as e:
            if is_permission_denied_error(e):
                # _request_records skips the property; not a failure
                raise RuntimeError(f"Property ID '{self.property_id}': {e}") from e  # noqa: TRY003
            detail = {
                "tap": "tap-google-analytics",
                "stream": self.name,
                "account_id": str(self.property_id),
                "start_date": state_filter,
                "end_date": end_date,
                "offset": offset,
                "limit": limit,
                "attempts": self.quota_manager.last_attempts,
                "seconds": round(self.quota_manager.last_seconds, 1),
                **describe_error(e),
            }
            if log_failure or not is_timeout_error(e):
                # One line with no traceback: the caller (e.g. Aria's singer-connector) reads
                # it. Not for a timeout the caller answers with a smaller request.
                self.logger.error("REQUEST FAILED %s", json.dumps(detail, sort_keys=True))  # noqa: TRY400
            else:
                self.logger.warning("REQUEST TIMED OUT %s", json.dumps(detail, sort_keys=True))
            if is_quota_error(e):
                raise RuntimeError(
                    f"Exceeded maximum retries waiting for GA4 quota reset on property "
                    f"'{self.property_id}'. Last error: {e}"
                ) from e
            raise RuntimeError(f"Property ID '{self.property_id}': {e}") from e

    @staticmethod
    def _get_datatype(string_type):
        mapping = {
            "string": th.StringType(),
            "integer": th.IntegerType(),
            "number": th.NumberType(),
        }
        return mapping.get(string_type, th.StringType())

    def get_records(self, context: Context | None) -> t.Iterable[dict[str, t.Any]]:
        """Return a generator of row-type dictionary objects.

        Each row emitted should be a dictionary of property names to their values.

        Args:
            context: Stream partition or context dictionary.

        Yields:
            One item per (possibly processed) record in the API.

        """
        yield from self._request_records(context)

    @functools.cached_property
    def schema(self) -> dict:
        """Return dictionary of record schema.

        Dynamically detect the json schema for the stream.
        This is evaluated prior to any records being retrieved.
        """
        properties: list[th.Property] = []
        primary_keys = []
        # : List[th.StringType] = []

        # The time dimension (date, dateHour, yearWeek, ...) is the replication key
        if self.time_dimension:
            self.replication_key = self.time_dimension

        # Fields missing on some property are null in that property's records
        partial_fields = set()
        for property_dimensions, _property_metrics in self.property_metadata.values():
            partial_fields.update(
                d for d in self.report["dimensions"] if d not in property_dimensions
            )

        # Add the dimensions to the schema and as key_properties
        for dimension in self.report["dimensions"]:
            data_type = self._lookup_data_type(
                "dimension", dimension, self.dimensions_ref, self.metrics_ref
            )
            properties.append(
                th.Property(
                    dimension,
                    self._get_datatype(data_type),
                    required=dimension not in partial_fields,
                )
            )
            primary_keys.append(dimension)

        # Add the metrics to the schema
        for metric in self.report["metrics"]:
            data_type = self._lookup_data_type(
                "metric", metric, self.dimensions_ref, self.metrics_ref
            )
            properties.append(th.Property(metric, self._get_datatype(data_type)))

        # First day of the period (YYYYMMDD) for non-daily time dimensions
        if self.time_dimension and self.time_dimension != "date":
            properties.append(th.Property("date", th.StringType()))

        # Add property_id to primary keys once
        primary_keys.append("property_id")

        properties.extend(
            (
                th.Property("property_id", th.StringType(), required=True),
                th.Property("report_start_date", th.StringType(), required=True),
                th.Property("report_end_date", th.StringType(), required=True),
                th.Property("run_id", th.IntegerType(), required=True),
            )
        )
        # Without a time dimension, add the {start_date, end_date} params as keys
        if not self.time_dimension:
            self.logger.warning(
                "Incremental sync not supported for stream %s: it has none of the time "
                "dimensions date, dateHour, yearWeek, isoYearIsoWeek, yearMonth.",
                self.tap_stream_id,
            )
            primary_keys.extend(("report_start_date", "report_end_date"))
        self.primary_keys = primary_keys
        return th.PropertiesList(*properties).to_dict()
