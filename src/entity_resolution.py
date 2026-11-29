"""Entity resolution: link seller accounts that belong to the same real person.

Comparing every seller with every other seller would be 50 million pairs
for 10,000 sellers. Instead the comparison runs in three stages:

  1. Blocking. Only sellers that already share a strong key are
     compared: the same street address, or the same bank account.
  2. Pair matching. Each candidate pair is compared on names, after
     normalizing them: lowercase, middle initials removed, nicknames
     mapped to formal names (Bill becomes William). A pair matches when
     the first names agree and the last names are equal or differ by a
     small typo (one edit, or two swapped letters).
  3. Clustering. Matched pairs are joined into connected groups. Each
     group gets one entity_id, the smallest seller_id in it.

The result is silver.seller_entities: one row per seller with its
entity_id, how many accounts the entity has, and the evidence for each
link. Sellers with no match are their own entity of size 1.

This lets gold tell apart two cases that look the same from the address
alone: "Tanya Carter" and "Tanya Cartre" (one person, two accounts) and
"Maria Lopez" and "Carlos Lopez" (two people in one household).
"""

from itertools import chain

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import SILVER_ENTITIES, SILVER_SELLERS
from src.names import CANONICAL_FIRST_NAME

BLOCKING_KEYS = ["address_key", "bank_account"]
MAX_CLUSTER_ITERATIONS = 20


def parse_names(sellers: DataFrame) -> DataFrame:
    """Adds normalized first, middle and last name columns."""
    nickname_map = F.create_map(*[F.lit(x) for x in chain(*CANONICAL_FIRST_NAME.items())])
    tokens = F.split(F.lower(F.trim("full_name")), r"\s+")

    return (
        sellers.withColumn("address_key", F.lower(F.concat_ws("|", "street", "city", "state")))
        .withColumn("_tokens", tokens)
        .withColumn("first_raw", F.element_at("_tokens", 1))
        .withColumn("last_name", F.element_at("_tokens", -1))
        # Anything between first and last, such as "s." in "tanya s. carter".
        .withColumn("middle", F.when(F.size("_tokens") > 2,
                                     F.array_join(F.slice("_tokens", 2, F.size("_tokens") - 2), " ")))
        .withColumn("first_name", F.coalesce(nickname_map[F.col("first_raw")], F.col("first_raw")))
        .drop("_tokens")
    )


def candidate_pairs(people: DataFrame) -> DataFrame:
    """Self joins sellers within each blocking key. Each pair appears once."""
    cols = ["seller_id", "first_raw", "first_name", "middle", "last_name"]
    pairs = []
    for key in BLOCKING_KEYS:
        a = people.select(key, *[F.col(c).alias(f"a_{c}") for c in cols])
        b = people.select(key, *[F.col(c).alias(f"b_{c}") for c in cols])
        pairs.append(
            a.join(b, key)
            .filter(F.col("a_seller_id") < F.col("b_seller_id"))
            .withColumn("blocked_on", F.lit(key))
            .drop(key)
        )
    all_pairs = pairs[0]
    for p in pairs[1:]:
        all_pairs = all_pairs.unionByName(p)

    # A pair found by both keys is kept once, remembering both keys.
    return all_pairs.groupBy(
        *[c for c in all_pairs.columns if c != "blocked_on"]
    ).agg(F.concat_ws("+", F.sort_array(F.collect_set("blocked_on"))).alias("blocked_on"))


def score_pairs(pairs: DataFrame) -> DataFrame:
    """Compares names and decides which pairs are the same person."""
    last_a, last_b = F.col("a_last_name"), F.col("b_last_name")
    last_edits = F.levenshtein(last_a, last_b)
    # "carter" vs "cartre" is 2 edits but only one swapped pair of letters.
    same_letters = F.array_sort(F.split(last_a, "")) == F.array_sort(F.split(last_b, ""))
    is_transposition = (F.length(last_a) == F.length(last_b)) & same_letters & (last_edits == 2)

    first_match = F.col("a_first_name") == F.col("b_first_name")
    last_match = (last_edits == 0) | ((last_edits == 1) & (F.length(last_a) > 3)) | is_transposition

    # Readable evidence: which differences were forgiven to make the match.
    evidence = F.concat_ws(
        ",",
        F.when(F.col("a_first_raw") != F.col("b_first_raw"), F.lit("nickname")),
        F.when(last_edits > 0, F.lit("last_name_typo")),
        F.when(~F.col("a_middle").eqNullSafe(F.col("b_middle")), F.lit("middle_initial")),
    )

    return (
        pairs.withColumn("last_name_edits", last_edits)
        .withColumn("is_match", first_match & last_match)
        .withColumn("evidence", F.when(evidence == "", "exact_name").otherwise(evidence))
    )


def cluster(people: DataFrame, matches: DataFrame) -> DataFrame:
    """Connected components by min label propagation.

    Every seller starts with its own ID as a label. On each pass a seller
    takes the smallest label among itself and its matched neighbours.
    When no label changes, each connected group shares one label.
    """
    edges = matches.select(F.col("a_seller_id").alias("src"), F.col("b_seller_id").alias("dst"))
    edges = edges.unionByName(edges.select(F.col("dst").alias("src"), F.col("src").alias("dst"))).cache()

    labels = people.select("seller_id", F.col("seller_id").alias("entity_id")).cache()
    for i in range(MAX_CLUSTER_ITERATIONS):
        neighbour_min = (
            edges.join(labels.withColumnRenamed("seller_id", "dst"), "dst")
            .groupBy("src")
            .agg(F.min("entity_id").alias("neighbour_label"))
            .withColumnRenamed("src", "seller_id")
        )
        updated = (
            labels.join(neighbour_min, "seller_id", "left")
            .select("seller_id", F.least("entity_id", F.coalesce("neighbour_label", "entity_id")).alias("entity_id"))
            .cache()
        )
        changed = updated.join(labels.withColumnRenamed("entity_id", "old"), "seller_id").filter(
            F.col("entity_id") != F.col("old")
        ).count()
        labels.unpersist()
        labels = updated
        if changed == 0:
            print(f"[entities] clustering converged after {i + 1} passes")
            break
    return labels


def build_entities(spark: SparkSession) -> DataFrame:
    people = parse_names(spark.read.parquet(str(SILVER_SELLERS))).cache()

    scored = score_pairs(candidate_pairs(people)).cache()
    matches = scored.filter("is_match")
    labels = cluster(people, matches)

    # Evidence per seller: every reason it was linked to another account.
    seller_evidence = (
        matches.select(F.col("a_seller_id").alias("seller_id"), "evidence", "blocked_on")
        .unionByName(matches.select(F.col("b_seller_id").alias("seller_id"), "evidence", "blocked_on"))
        .groupBy("seller_id")
        .agg(
            F.concat_ws(",", F.sort_array(F.array_distinct(F.flatten(
                F.collect_list(F.split("evidence", ",")))))).alias("match_evidence"),
            F.concat_ws(",", F.sort_array(F.collect_set("blocked_on"))).alias("matched_on"),
        )
    )

    entities = (
        labels.join(people.select("seller_id", "first_name", "last_name", "address_key"), "seller_id")
        .join(seller_evidence, "seller_id", "left")
        .withColumn("accounts_per_entity", F.count("*").over(Window.partitionBy("entity_id")))
        .select("seller_id", "entity_id", "accounts_per_entity", "first_name", "last_name",
                "match_evidence", "matched_on")
    )
    entities.write.mode("overwrite").parquet(str(SILVER_ENTITIES))
    entities = spark.read.parquet(str(SILVER_ENTITIES))

    n_pairs, n_matches = scored.count(), matches.count()
    n_multi = entities.filter("accounts_per_entity > 1").select("entity_id").distinct().count()
    print(f"[entities] compared {n_pairs:,} candidate pairs (instead of "
          f"{people.count() * (people.count() - 1) // 2:,} without blocking), {n_matches:,} matched")
    print(f"[entities] {entities.select('entity_id').distinct().count():,} entities, "
          f"{n_multi:,} with more than one account")
    return entities
