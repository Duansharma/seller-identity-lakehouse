"""Tests for name parsing, pair matching and clustering."""

import pytest

from src.entity_resolution import candidate_pairs, cluster, parse_names, score_pairs
from src.graph import connected_components
from tests.conftest import seller

ADDRESS = {"street": "356 Velasquez Lock", "city": "Springfield", "state": "NJ"}


def match_result(sellers_df, name_a, name_b, **shared):
    shared = shared or ADDRESS
    df = sellers_df([seller(full_name=name_a, **shared), seller(full_name=name_b, **shared)])
    row = score_pairs(candidate_pairs(parse_names(df))).first()
    return row["is_match"], row["evidence"]


def test_parse_names_handles_middle_initial_and_nickname(sellers_df):
    row = parse_names(sellers_df([seller(full_name="  Bill  K. Smith ")])).first()
    assert row["first_raw"] == "bill"
    assert row["first_name"] == "william"
    assert row["middle"] == "k."
    assert row["last_name"] == "smith"


@pytest.mark.parametrize("name_a, name_b, evidence", [
    ("Tanya Carter", "Tanya Carter", "exact_name"),
    ("Tanya Carter", "Tanya Cartre", "last_name_typo"),
    ("Tanya Carter", "Tanya Carterr", "last_name_typo"),
    ("Tanya Carter", "Tanya S. Carter", "middle_initial"),
    ("Chris Tucker", "Christopher Tucker", "nickname"),
])
def test_same_person_variations_match(sellers_df, name_a, name_b, evidence):
    is_match, ev = match_result(sellers_df, name_a, name_b)
    assert is_match
    assert evidence in ev.split(",")


@pytest.mark.parametrize("name_a, name_b", [
    ("Michael Mooney", "Natasha Mooney"),   # household: same last name
    ("Tanya Carter", "Tanya Morales"),      # same first name only
    ("Ann Lee", "Ann Lea"),                 # short last names need an exact match
])
def test_different_people_do_not_match(sellers_df, name_a, name_b):
    is_match, _ = match_result(sellers_df, name_a, name_b)
    assert not is_match


def test_blocking_only_compares_sellers_sharing_a_key(sellers_df):
    df = sellers_df([
        seller(full_name="Tanya Carter", **ADDRESS),
        seller(full_name="Tanya Carter", street="9 Other Rd"),  # same name, nothing shared
    ])
    assert candidate_pairs(parse_names(df)).count() == 0


def test_bank_account_is_a_blocking_key(sellers_df):
    df = sellers_df([
        seller(full_name="Dana White", bank_account="SHARED1"),
        seller(full_name="Dana White", bank_account="SHARED1"),
    ])
    pairs = candidate_pairs(parse_names(df)).collect()
    assert len(pairs) == 1
    assert pairs[0]["blocked_on"] == "bank_account"


def test_cluster_links_chains_into_one_entity(sellers_df):
    rows = [seller(full_name=n, **ADDRESS) for n in ["Tanya Carter", "Tanya Cartre", "Tanya S. Carter"]]
    rows.append(seller(full_name="Lisa Carter", **ADDRESS))  # household member
    people = parse_names(sellers_df(rows))
    matches = score_pairs(candidate_pairs(people)).filter("is_match")
    entities = {r["seller_id"]: r["entity_id"] for r in cluster(people, matches).collect()}

    tanya_ids = [r["seller_id"] for r in rows[:3]]
    assert len({entities[i] for i in tanya_ids}) == 1
    assert entities[tanya_ids[0]] == min(tanya_ids)
    assert entities[rows[3]["seller_id"]] == rows[3]["seller_id"]


def test_connected_components_on_a_small_graph(spark):
    nodes = spark.createDataFrame([(n,) for n in "ABCDEF"], ["node"])
    edges = spark.createDataFrame([("A", "B"), ("C", "B"), ("D", "C"), ("E", "F")], ["src", "dst"])
    result = {r["node"]: r["component"] for r in connected_components(nodes, edges).collect()}
    assert result == {"A": "A", "B": "A", "C": "A", "D": "A", "E": "E", "F": "E"}
