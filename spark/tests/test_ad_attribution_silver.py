from datetime import datetime, timedelta

import pytest

from spark.apps.ad_attribution.quality import QualityError, require_all, require_not_null, require_unique
from spark.apps.ad_attribution.silver_attribution.transforms import attribute, build_journeys, with_journey_start
from spark.apps.ad_attribution.silver_conversions.transforms import clean_conversions
from spark.apps.ad_attribution.silver_events.transforms import CATEGORIES, clean_impressions

CONVERTED_AT = datetime(2024, 2, 19, 12)


def days_before(days):
    return CONVERTED_AT - timedelta(days=days)


@pytest.fixture
def conversions(spark_session):
    def _conversions(*rows):
        """(key, user, campaign, conversion_ts)"""
        schema = "conversion_key STRING, user_id BIGINT, campaign_id BIGINT, conversion_ts TIMESTAMP"
        return spark_session.createDataFrame(rows, schema).selectExpr("*", "true AS criteo_attributed")

    return _conversions


@pytest.fixture
def journeys(spark_session, conversions):
    """Journeys of user 1 on campaign 7 from touches given as (id, kind, time)."""

    def _journeys(touches, *converted):
        schema = "impression_id STRING, kind STRING, event_ts TIMESTAMP, user_id BIGINT, campaign_id BIGINT"
        rows = [(*touch, 1, 7)[:5] if len(touch) == 3 else touch for touch in touches]
        events = spark_session.createDataFrame(rows, schema).selectExpr("*", "kind = 'click' AS is_clicked")
        clicks = events.where("is_clicked").selectExpr("*", "concat('click-', impression_id) AS click_id")
        converted = converted or [("c", 1, 7, CONVERTED_AT)]
        return build_journeys(with_journey_start(conversions(*converted)), events, clicks)

    return _journeys


def touch_ids(rows, key="c"):
    return {row.impression_id for row in rows.where(f"conversion_key = '{key}'").collect()}


def test_journey_keeps_touches_of_the_last_30_days(journeys):
    rows = journeys(
        [("old", "click", days_before(36)), ("a", "click", days_before(22)), ("b", "view", days_before(21))]
    )
    assert touch_ids(rows) == {"a", "b"}


def test_journey_bounds(journeys):
    second = timedelta(seconds=1)
    rows = journeys(
        [
            ("at_start", "click", days_before(30)),
            ("after_start", "click", days_before(30) + second),
            ("at_conversion", "click", CONVERTED_AT),
            ("after_conversion", "click", CONVERTED_AT + second),
        ]
    )
    assert touch_ids(rows) == {"after_start", "at_conversion"}


def test_journey_restarts_after_a_conversion(journeys):
    rows = journeys(
        [("a", "click", days_before(5)), ("b", "click", days_before(1))],
        ("first", 1, 7, days_before(3)),
        ("second", 1, 7, CONVERTED_AT),
    )
    assert touch_ids(rows, "first") == {"a"}
    assert touch_ids(rows, "second") == {"b"}


def test_journey_ignores_other_users_and_campaigns(journeys):
    rows = journeys(
        [
            ("mine", "click", days_before(1), 1, 7),
            ("other_user", "click", days_before(1), 2, 7),
            ("other_campaign", "click", days_before(1), 1, 8),
        ]
    )
    assert touch_ids(rows) == {"mine"}


def test_journey_counts_and_orders_clicks(journeys):
    rows = journeys([("b", "click", days_before(1)), ("v", "view", days_before(2)), ("a", "click", days_before(3))])
    actual = {r.impression_id: (r.click_seq, r.clicks_in_journey, r.views_in_journey, r.lag_s) for r in rows.collect()}
    assert actual == {"a": (1, 2, 1, 3 * 86_400), "b": (2, 2, 1, 86_400), "v": (None, 2, 1, 2 * 86_400)}


def test_credits_per_model(journeys):
    rows = attribute(
        journeys([("a", "click", days_before(8)), ("v", "view", days_before(4)), ("b", "click", days_before(1))])
    )
    credits = {(r.model, r.click_id): pytest.approx(r.credit) for r in rows.collect()}
    # "a" is one half-life older than "b", so it weighs half as much.
    assert credits == {
        ("last_click", "click-b"): 1,
        ("first_click", "click-a"): 1,
        ("linear", "click-a"): 0.5,
        ("linear", "click-b"): 0.5,
        ("time_decay_7d", "click-a"): 1 / 3,
        ("time_decay_7d", "click-b"): 2 / 3,
    }


def test_conversion_without_a_click_gets_no_credit(journeys):
    assert attribute(journeys([("v", "view", days_before(1))])).count() == 0


def test_conversions_sharing_an_id_stay_separate(spark_session):
    schema = (
        "conversion_id BIGINT, user_id BIGINT, campaign_id BIGINT, conversion_ts TIMESTAMP, criteo_attributed INT, "
        "_source_file STRING, _ingested_at TIMESTAMP"
    )
    row = (100, 1, 7, CONVERTED_AT, 1, "f", CONVERTED_AT)
    sent = spark_session.createDataFrame([row, row, (100, 2, 7, CONVERTED_AT, 0, "f", CONVERTED_AT)], schema)
    rows = {r.conversion_key: r.criteo_attributed for r in clean_conversions(sent).collect()}
    assert rows == {"100:1": True, "100:2": False}
    assert clean_conversions(sent).count() == 2


def test_impressions_know_if_they_were_clicked(spark_session):
    impressions = spark_session.createDataFrame(
        [("a", -1), ("b", 60)], "impression_id STRING, time_since_last_click BIGINT"
    ).selectExpr(
        "*",
        "timestamp'2024-01-01' AS event_ts",
        "1L AS user_id",
        "7L AS campaign_id",
        "0.1D AS cost",
        "0.2D AS cpo",
        "now() AS _ingested_at",
        *(f"1L AS {c}" for c in CATEGORIES),
    )
    clicks = spark_session.createDataFrame([("b",)], "impression_id STRING")
    rows = clean_impressions(impressions, clicks).collect()
    assert {r.impression_id: (r.is_clicked, r.time_since_last_click_s) for r in rows} == {
        "a": (False, None),
        "b": (True, 60),
    }


def test_quality_checks_stop_bad_rows(spark_session):
    rows = spark_session.createDataFrame([(1, 1.0), (1, None)], "id INT, cost DOUBLE")
    with pytest.raises(QualityError, match="duplicate id"):
        require_unique(rows, "id")
    with pytest.raises(QualityError, match="NULL cost"):
        require_not_null(rows, "cost")
    with pytest.raises(QualityError, match="negative"):
        require_all(rows, rows.cost >= 0, "negative cost")
    require_not_null(rows, "id")
