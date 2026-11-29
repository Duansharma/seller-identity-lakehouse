"""Fraud ring detection: find groups of different people linked by what
they share.

Entity resolution answers "is this the same person?". Ring detection
answers the next question: "are these different people working
together?". It builds a graph where each node is a person (an entity
from silver.seller_entities) and an edge means two people share
something:

  bank       the same payout bank account
  phone      the same phone number
  device     the same device, with signups within RING_WINDOW_HOURS
  ip_burst   the same /24 IP range, both signing up inside a burst of
             RING_BURST_MIN_SIGNUPS or more signups, within RING_WINDOW_HOURS

Device and IP links need timing on purpose. Neighbours on a library
computer share a device too, but over weeks. A device farm signs up
dozens of accounts in a few hours. Busy campus networks have steady
traffic, not bursts, so they do not link either.

Connected people form a ring. Outputs:
  gold.fraud_rings         one row per ring with 2+ people
  gold.fraud_ring_members  seller_id to ring_id for every ring member
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import (
    GOLD_FRAUD_RINGS,
    GOLD_RING_MEMBERS,
    RING_BURST_MIN_SIGNUPS,
    RING_SUSPICIOUS_PEOPLE,
    RING_WINDOW_HOURS,
    SILVER_ENTITIES,
    SILVER_SELLERS,
)
from src.graph import connected_components

WINDOW_SECONDS = RING_WINDOW_HOURS * 3600


def prepare(silver: DataFrame, entities: DataFrame) -> DataFrame:
    ts = F.col("signup_ts").cast("long")
    half = WINDOW_SECONDS // 2
    burst_window = Window.partitionBy("ip_subnet").orderBy(ts).rangeBetween(-half, half)
    return (
        silver.join(entities.select("seller_id", "entity_id"), "seller_id")
        .withColumn("ts", ts)
        .withColumn("address_key", F.lower(F.concat_ws("|", "street", "city", "state")))
        .withColumn("ip_subnet", F.regexp_extract("ip_address", r"^(\d+\.\d+\.\d+)\.", 1))
        # Signups on the same IP range within half a window either side.
        .withColumn("subnet_signups_window", F.count("*").over(burst_window))
        .select("seller_id", "entity_id", "ts", "signup_ts", "address_key", "bank_account",
                "phone", "device_id", "ip_subnet", "subnet_signups_window")
    )


def link(df: DataFrame, key: str, link_type: str, timed: bool) -> DataFrame:
    """Pairs of different people that share `key` (optionally close in time)."""
    a = df.select(key, F.col("entity_id").alias("src"), F.col("ts").alias("ts_a"))
    b = df.select(key, F.col("entity_id").alias("dst"), F.col("ts").alias("ts_b"))
    pairs = a.join(b, key).filter(F.col("src") < F.col("dst"))
    if timed:
        pairs = pairs.filter(F.abs(F.col("ts_a") - F.col("ts_b")) <= WINDOW_SECONDS)
    return pairs.select("src", "dst", F.lit(link_type).alias("link_type")).distinct()


def build_edges(df: DataFrame) -> DataFrame:
    bursts = df.filter(F.col("subnet_signups_window") >= RING_BURST_MIN_SIGNUPS)
    edges = (
        link(df, "bank_account", "bank", timed=False)
        .unionByName(link(df, "phone", "phone", timed=False))
        .unionByName(link(df, "device_id", "device", timed=True))
        .unionByName(link(bursts, "ip_subnet", "ip_burst", timed=True))
    )
    return edges.localCheckpoint()


def summarize_rings(members: DataFrame, edges: DataFrame) -> DataFrame:
    link_types = (
        edges.join(members.select(F.col("entity_id").alias("src"), "ring_id").distinct(), "src")
        .groupBy("ring_id")
        .agg(F.concat_ws(",", F.sort_array(F.collect_set("link_type"))).alias("link_types"),
             F.countDistinct("src", "dst").alias("links"))
    )
    rings = (
        members.groupBy("ring_id")
        .agg(
            F.count("*").alias("ring_size"),
            F.countDistinct("entity_id").alias("ring_people"),
            F.countDistinct("address_key").alias("ring_addresses"),
            F.countDistinct("bank_account").alias("ring_bank_accounts"),
            F.countDistinct("device_id").alias("ring_devices"),
            F.min("signup_ts").alias("first_signup"),
            F.max("signup_ts").alias("last_signup"),
        )
        .withColumn("ring_signup_span_hours",
                    F.round((F.col("last_signup").cast("long") - F.col("first_signup").cast("long")) / 3600, 1))
        .join(link_types, "ring_id", "left")
    )

    # A ring is suspicious when enough different people are connected.
    # The reason says what kind of ring it looks like, for reviewers.
    suspicious = F.col("ring_people") >= RING_SUSPICIOUS_PEOPLE
    reason = (
        F.when(~suspicious, F.lit(""))
        .when(F.col("link_types").contains("bank") & (F.col("ring_bank_accounts") < F.col("ring_people")),
              F.lit("people_paid_into_shared_account"))
        .when(F.col("ring_signup_span_hours") <= RING_WINDOW_HOURS * 2, F.lit("coordinated_signup_burst"))
        .otherwise(F.lit("linked_people"))
    )
    return (
        rings.withColumn("is_suspicious_ring", suspicious)
        .withColumn("ring_reason", reason)
        .orderBy(F.desc("ring_people"))
    )


def build_rings(spark: SparkSession) -> DataFrame:
    df = prepare(spark.read.parquet(str(SILVER_SELLERS)),
                 spark.read.parquet(str(SILVER_ENTITIES))).localCheckpoint()
    edges = build_edges(df)

    nodes = df.select(F.col("entity_id").alias("node")).distinct()
    components = connected_components(nodes, edges, name="rings")

    with_ring = df.join(components.select(F.col("node").alias("entity_id"), F.col("component")), "entity_id")
    people_per_component = with_ring.groupBy("component").agg(F.countDistinct("entity_id").alias("_people"))
    members = (
        with_ring.join(people_per_component, "component")
        .filter(F.col("_people") >= 2)
        .withColumn("ring_id", F.concat(F.lit("R"), F.substring("component", 2, 10)))
        .drop("component", "_people")
        .localCheckpoint()
    )

    rings = summarize_rings(members, edges)
    rings.write.mode("overwrite").parquet(str(GOLD_FRAUD_RINGS))
    members.select("seller_id", "entity_id", "ring_id").write.mode("overwrite").parquet(str(GOLD_RING_MEMBERS))
    rings = spark.read.parquet(str(GOLD_FRAUD_RINGS))

    counts = edges.groupBy("link_type").count().collect()
    print("[rings] links between different people: "
          + ", ".join(f"{r['link_type']}={r['count']:,}" for r in sorted(counts, key=lambda r: r["link_type"])))
    n_susp = rings.filter("is_suspicious_ring").count()
    print(f"[rings] {rings.count():,} rings with 2+ people, {n_susp:,} suspicious "
          f"({RING_SUSPICIOUS_PEOPLE}+ people), covering {members.count():,} sellers")
    return rings
