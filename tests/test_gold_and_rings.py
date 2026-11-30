"""Tests for gold risk features, the risk score and fraud ring links."""

from datetime import timedelta

from pyspark.sql import functions as F

from src.fraud_rings import build_edges, prepare
from src.gold import add_risk_score, add_shared_attribute_counts, add_signup_velocity
from tests.conftest import BASE_TIME, seller

HOUSE = {"street": "865 Frye Motorway", "city": "Springfield", "state": "NJ"}


def with_entities(df, entity_of=None):
    """Each seller is its own entity unless mapped otherwise."""
    entity_of = entity_of or {}
    mapping = F.create_map(*[F.lit(x) for pair in entity_of.items() for x in pair]) if entity_of else None
    entity = F.coalesce(mapping[F.col("seller_id")], F.col("seller_id")) if mapping is not None else F.col("seller_id")
    return df.withColumn("entity_id", entity)


def by_id(df):
    return {r["seller_id"]: r for r in df.collect()}


def test_household_counts_as_two_people_at_one_address(sellers_df):
    rows = [seller(full_name="William Foster", **HOUSE), seller(full_name="Lisa Foster", **HOUSE)]
    out = by_id(add_shared_attribute_counts(with_entities(sellers_df(rows))))
    r = out[rows[0]["seller_id"]]
    assert r["sellers_at_address"] == 2
    assert r["people_at_address"] == 2
    assert r["likely_same_person_at_address"] is False


def test_one_person_with_name_variants(sellers_df):
    rows = [seller(full_name="Tanya Carter", **HOUSE), seller(full_name="Tanya Cartre", **HOUSE)]
    entity = {rows[1]["seller_id"]: rows[0]["seller_id"]}
    out = by_id(add_shared_attribute_counts(with_entities(sellers_df(rows), entity)))
    r = out[rows[1]["seller_id"]]
    assert r["people_at_address"] == 1
    assert r["name_variants_per_entity"] == 2
    assert r["likely_same_person_at_address"] is True


def test_multi_store_owner_shares_bank_as_one_person(sellers_df):
    rows = [seller(full_name="Dana White", bank_account="B1") for _ in range(3)]
    entity = {r["seller_id"]: rows[0]["seller_id"] for r in rows}
    out = by_id(add_shared_attribute_counts(with_entities(sellers_df(rows), entity)))
    r = out[rows[0]["seller_id"]]
    assert r["sellers_sharing_bank"] == 3
    assert r["entities_sharing_bank"] == 1
    assert r["name_variants_per_entity"] == 1


def test_velocity_counts_only_signups_within_24_hours(sellers_df):
    rows = [seller(device_id="farm", signup_ts=BASE_TIME + timedelta(hours=h)) for h in (0, 2, 5, 23)]
    rows.append(seller(device_id="farm", signup_ts=BASE_TIME + timedelta(days=5)))
    out = by_id(add_signup_velocity(sellers_df(rows)))
    assert out[rows[0]["seller_id"]]["device_signups_24h"] == 4
    assert out[rows[4]["seller_id"]]["device_signups_24h"] == 1


def test_risk_score_adds_points_caps_and_explains(spark):
    rules = {"a": ("x", 2, 40), "b": ("y", 1, 30), "c": ("z", 1, 50)}
    df = spark.createDataFrame([("S1", 2, 1, 1), ("S2", 2, 0, 0), ("S3", 0, 0, 0)], ["seller_id", "x", "y", "z"])
    out = by_id(add_risk_score(df, rules))
    assert (out["S1"]["risk_score"], out["S1"]["risk_tier"]) == (100, "high")   # 120 capped
    assert out["S1"]["risk_reasons"] == "a,b,c"
    assert (out["S2"]["risk_score"], out["S2"]["risk_tier"]) == (40, "medium")
    assert (out["S3"]["risk_score"], out["S3"]["risk_tier"]) == (0, "low")


def test_prefixed_score_keeps_its_own_columns(spark):
    df = spark.createDataFrame([("S1", 3)], ["seller_id", "x"])
    out = add_risk_score(df, {"a": ("x", 2, 35)}, prefix="baseline_")
    assert {"baseline_risk_score", "baseline_risk_tier", "baseline_risk_reasons"} <= set(out.columns)
    assert "flag_a" not in out.columns


def ring_edges(sellers_df, rows):
    df = sellers_df(rows)
    entities = df.select("seller_id", F.col("seller_id").alias("entity_id"))
    return {(r["src"], r["dst"], r["link_type"]) for r in build_edges(prepare(df, entities)).collect()}


def test_device_farm_links_but_library_computer_does_not(sellers_df):
    farm = [seller(device_id="farm", signup_ts=BASE_TIME + timedelta(hours=h)) for h in (0, 1, 2)]
    library = [seller(device_id="library", signup_ts=BASE_TIME + timedelta(days=d)) for d in (0, 6, 12)]
    edges = ring_edges(sellers_df, farm + library)
    device_links = {(s, d) for s, d, t in edges if t == "device"}
    farm_ids = sorted(r["seller_id"] for r in farm)
    assert len(device_links) == 3
    assert all(s in farm_ids and d in farm_ids for s, d in device_links)


def test_ip_burst_links_spoofed_devices(sellers_df):
    burst = [seller(ip_address=f"77.1.2.{i}", signup_ts=BASE_TIME + timedelta(minutes=20 * i)) for i in range(6)]
    edges = ring_edges(sellers_df, burst)
    assert sum(t == "ip_burst" for _, _, t in edges) == 15  # every pair of 6 people


def test_slow_campus_traffic_is_not_a_burst(sellers_df):
    campus = [seller(ip_address=f"88.1.2.{i}", signup_ts=BASE_TIME + timedelta(hours=8 * i)) for i in range(6)]
    assert not any(t == "ip_burst" for _, _, t in ring_edges(sellers_df, campus))


def test_shared_bank_links_regardless_of_time(sellers_df):
    ring = [seller(bank_account="RING", signup_ts=BASE_TIME + timedelta(days=d)) for d in (0, 10, 20)]
    assert sum(t == "bank" for _, _, t in ring_edges(sellers_df, ring)) == 3
