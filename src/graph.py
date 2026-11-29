"""Connected components in plain Spark, shared by entity resolution and
fraud ring detection.

Uses min label propagation: every node starts with its own ID as its
label. On each pass a node takes the smallest label among itself and its
neighbours. When no label changes, every connected group of nodes shares
one label (the smallest node ID in the group).

Each pass costs one join, and the number of passes grows with the
longest chain in a group, so this suits graphs made of many small groups,
which is what identity and ring graphs look like.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

MAX_ITERATIONS = 30


def connected_components(nodes: DataFrame, edges: DataFrame, name: str = "graph") -> DataFrame:
    """nodes: one column "node". edges: columns "src" and "dst".

    Returns columns "node" and "component".
    """
    edges = edges.select("src", "dst").filter(F.col("src") != F.col("dst"))
    edges = edges.unionByName(edges.select(F.col("dst").alias("src"), F.col("src").alias("dst")))
    # localCheckpoint materializes the data and cuts its query plan. Without
    # it the plan grows on every pass until the driver runs out of memory.
    edges = edges.distinct().localCheckpoint()

    labels = nodes.select("node", F.col("node").alias("component")).distinct().localCheckpoint()
    for i in range(MAX_ITERATIONS):
        neighbour_min = (
            edges.join(labels.withColumnRenamed("node", "dst"), "dst")
            .groupBy("src")
            .agg(F.min("component").alias("neighbour_label"))
            .withColumnRenamed("src", "node")
        )
        updated = (
            labels.join(neighbour_min, "node", "left")
            .select("node", F.least("component", F.coalesce("neighbour_label", "component")).alias("component"))
            .localCheckpoint()
        )
        changed = (
            updated.join(labels.withColumnRenamed("component", "old"), "node")
            .filter(F.col("component") != F.col("old"))
            .count()
        )
        labels = updated
        if changed == 0:
            print(f"[{name}] connected components converged after {i + 1} passes")
            break
    else:
        print(f"[{name}] WARNING: stopped after {MAX_ITERATIONS} passes without converging")
    return labels
