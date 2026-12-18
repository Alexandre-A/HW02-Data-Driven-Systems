"""Rename matching: a column removed and another added in the same file, same type, similar name ->
suggest it is a rename; the admin decides; silver reads the new name for that zone only."""
import csv
import io
import uuid

import duckdb
import pytest

from lakehouse import matching
from lakehouse.access import User

ADMIN = User("admin", None, "admin")
NIKE = User("ana", "nike", "analyst")


def test_pairs_same_type_and_similar_name():
    removed = [("Impressions", "BIGINT"), ("Campaign", "VARCHAR")]
    added = [("Imps", "BIGINT"), ("Region", "VARCHAR")]
    got = matching.pairs(removed, added)
    assert [(new, old) for new, old, _ in got] == [("Imps", "Impressions")]
    assert 0.5 <= got[0][2] <= 1.0


def test_no_pair_when_the_type_differs_or_names_are_unrelated():
    assert matching.pairs([("Impressions", "BIGINT")], [("Imps", "VARCHAR")]) == []
    assert matching.pairs([("Impressions", "BIGINT")], [("Budget", "BIGINT")]) == []


def test_each_column_is_used_once_best_match_first():
    got = matching.pairs([("Impressions", "BIGINT"), ("Engagements", "BIGINT")],
                         [("Impressions_total", "BIGINT"), ("Engagement", "BIGINT")])
    assert sorted((new, old) for new, old, _ in got) == [("Engagement", "Engagements"),
                                                        ("Impressions_total", "Impressions")]


ADIDAS = User("bea", "adidas", "analyst")


def test_a_tenant_decides_only_for_its_own_zone():
    """Refused before Postgres is touched: another tenant's zone, or public (it reaches everyone)."""
    with pytest.raises(PermissionError):
        matching.decide(ADIDAS, "nike", "kpis", "Imps", "Impressions", True)
    with pytest.raises(PermissionError):
        matching.decide(NIKE, "public", "news", "headline", "title", True)



# ---------- against Postgres ----------

def _csv(rows):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
    return buf.getvalue().encode()


@pytest.fixture
def renamed(tmp_path, pg_admin):
    """A throwaway nike source: a first file, then one where `Impressions` is called `Imps`."""
    from lakehouse import drift, ops
    from lakehouse.arrival.watcher import parse_key
    from lakehouse.bronze import prepare

    ops.apply_schema()
    source = f"mt{uuid.uuid4().hex[:8]}"
    con = duckdb.connect()
    prepare(con)
    row = {"Athlete": "RCS", "Month": "2026-11", "Impressions": 5, "Campaign": "C"}
    for name, r in [("base", row), ("renamed", {("Imps" if k == "Impressions" else k): v for k, v in row.items()})]:
        key = f"raw/private/tenant_id=nike/{source}/arrival_date=2026-12-18/{name}.csv"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(_csv([r]))
        pg_admin.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
                         "VALUES (%s, 'nike', %s, '2026-12-18', 1, '', 'csv')", (key, source))
        drift.check(pg_admin, con, str(tmp_path), parse_key(key))
    yield source
    pg_admin.execute("DELETE FROM ops.file_registry WHERE source = %s", (source,))
    pg_admin.execute("DELETE FROM ops.schemas WHERE source = %s", (source,))
    pg_admin.execute("DELETE FROM ops.column_mappings WHERE source = %s", (source,))


@pytest.mark.integration
def test_a_rename_is_suggested_then_accepted_for_its_zone(renamed):
    mine = [s for s in matching.suggestions(ADMIN) if s["source"] == renamed]
    assert [(s["zone"], s["from_name"], s["to_name"]) for s in mine] == [("nike", "Imps", "Impressions")]
    assert mine[0]["file"] == "renamed.csv"

    matching.decide(ADMIN, "nike", renamed, "Imps", "Impressions", True, mine[0]["confidence"])
    assert [s for s in matching.suggestions(ADMIN) if s["source"] == renamed] == []        # decided: gone
    assert (("nike", renamed, "Imps", "Impressions") in matching.mappings(["public", "nike"]))
    assert all(m[1] != renamed for m in matching.mappings(["public", "adidas"]))           # other zones: not theirs


@pytest.mark.integration
def test_not_a_rename_is_remembered_and_not_applied(renamed):
    matching.decide(ADMIN, "nike", renamed, "Imps", "Impressions", False)
    assert [s for s in matching.suggestions(ADMIN) if s["source"] == renamed] == []
    assert all(m[1] != renamed for m in matching.mappings(["nike"]))


def test_a_session_gets_only_its_zones_renames_and_rebuilds_when_they_change(bronze_lake, monkeypatch):
    """The session passes silver the renames of its own zones, and a newly accepted rename reaches an
    open session without any new file."""
    from lakehouse import access, silver

    bronze_lake.add("kpis", [{"Athlete": "RCS", "Month": "2026-11", "Imps": 7, "Campaign": "C"}], "xlsx",
                    tenant="nike")
    asked, accepted = [], []
    monkeypatch.setattr(matching, "mappings", lambda zones: (asked.append(zones), list(accepted))[1])
    session = access.Session(NIKE, bronze_lake.bronze())
    session._refresh([])
    assert asked[-1] == ["public", "nike"]
    assert session.con.execute("SELECT impressions FROM silver_kpis").fetchall() == [(None,)]
    accepted.append(("nike", "kpis", "Imps", "Impressions"))
    session._refresh([])
    assert session.con.execute("SELECT impressions FROM silver_kpis").fetchall() == [(7,)]


@pytest.mark.integration
def test_the_owner_sees_and_accepts_its_rename_and_nobody_else_sees_it(renamed):
    assert [(s["from_name"], s["to_name"]) for s in matching.suggestions(NIKE) if s["source"] == renamed] \
        == [("Imps", "Impressions")]
    assert [s for s in matching.suggestions(ADIDAS) if s["source"] == renamed] == []      # not adidas's
    assert any(s["source"] == renamed for s in matching.suggestions(ADMIN))               # admin sees all

    matching.decide(NIKE, "nike", renamed, "Imps", "Impressions", True, 0.7)
    decided = [h for h in matching.history(NIKE) if h["source"] == renamed]
    assert [(h["to_name"], h["decided_by"]) for h in decided] == [("Impressions", "ana")]
    assert [h for h in matching.history(ADIDAS) if h["source"] == renamed] == []
    assert all(h["zone"] in ("nike",) for h in matching.history(NIKE))


# ---------- a needed column disappears and no name looks like it ----------

def test_needed_columns_come_from_what_silver_reads():
    from lakehouse import silver
    assert silver.needed("kpis", "Impressions") == "impressions"
    assert silver.needed("kpis", "impr") == "impressions"            # a known synonym counts too
    assert silver.needed("kpis", "Notes") is None
    assert silver.needed("sales", "Impressions") is None              # no silver view for that source


@pytest.fixture
def views_instead(tmp_path, pg_admin):
    """A throwaway tenant zone of the real kpis source: a first file, then one where `Impressions` is
    called `Views` (too different to suggest) and `Notes` (not read by silver) is dropped."""
    from lakehouse import drift, ops
    from lakehouse.arrival.watcher import parse_key
    from lakehouse.bronze import prepare

    ops.apply_schema()
    zone = f"t{uuid.uuid4().hex[:8]}"
    con = duckdb.connect()
    prepare(con)
    row = {"Athlete": "RCS", "Month": "2026-11", "Impressions": 5, "Campaign": "C", "Notes": "x"}
    later = {"Athlete": "RCS", "Month": "2026-12", "Views": 6, "Campaign": "C"}
    for name, r in [("base", row), ("views", later)]:
        key = f"raw/private/tenant_id={zone}/kpis/arrival_date=2026-12-18/{name}.csv"
        (tmp_path / key).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / key).write_bytes(_csv([r]))
        pg_admin.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
                         "VALUES (%s, %s, 'kpis', '2026-12-18', 1, '', 'csv')", (key, zone))
        drift.check(pg_admin, con, str(tmp_path), parse_key(key))
    def add(name, r):
        key = f"raw/private/tenant_id={zone}/kpis/arrival_date=2026-12-18/{name}.csv"
        (tmp_path / key).write_bytes(_csv([r]))
        pg_admin.execute("INSERT INTO ops.file_registry (path, zone, source, arrival_date, size_bytes, etag, format) "
                         "VALUES (%s, %s, 'kpis', '2026-12-18', 1, '', 'csv')", (key, zone))
        drift.check(pg_admin, con, str(tmp_path), parse_key(key))

    yield zone, User("owner", zone, "analyst"), add
    pg_admin.execute("DELETE FROM ops.file_registry WHERE zone = %s", (zone,))
    pg_admin.execute("DELETE FROM ops.schemas WHERE zone = %s", (zone,))
    pg_admin.execute("DELETE FROM ops.column_mappings WHERE zone = %s", (zone,))


@pytest.mark.integration
def test_a_missing_needed_column_asks_its_owner(views_instead):
    zone, owner, add = views_instead
    assert [s for s in matching.suggestions(owner)] == []                       # Views is too unlike to suggest
    missing = matching.unmatched(owner)
    assert [(m["missing"], m["becomes"], m["file"]) for m in missing] == [("Impressions", "impressions", "views.csv")]
    assert [c for c, _ in missing[0]["candidates"]] == ["Views"]                 # Notes is not asked about
    assert matching.unmatched(NIKE) == [] or all(m["zone"] == "nike" for m in matching.unmatched(NIKE))


@pytest.mark.integration
def test_choosing_the_new_column_maps_it(views_instead):
    zone, owner, add = views_instead
    matching.decide(owner, zone, "kpis", "Views", "Impressions", True)
    assert matching.unmatched(owner) == []
    assert (zone, "kpis", "Views", "Impressions") in matching.mappings([zone])


@pytest.mark.integration
def test_none_of_them_is_remembered_and_maps_nothing(views_instead):
    zone, owner, add = views_instead
    matching.dismiss(owner, zone, "kpis", "Impressions")
    assert matching.unmatched(owner) == []
    assert matching.mappings([zone]) == []


@pytest.mark.integration
def test_a_mapped_column_that_disappears_is_asked_about_too(views_instead):
    """After `Views` was accepted as `Impressions`, a file dropping `Views` leaves impressions empty again."""
    zone, owner, add = views_instead
    matching.decide(owner, zone, "kpis", "Views", "Impressions", True)
    add("reach", {"Athlete": "RCS", "Month": "2027-01", "Reach": 7, "Campaign": "C"})
    assert [(m["missing"], m["becomes"], m["file"]) for m in matching.unmatched(owner)] \
        == [("Views", "impressions", "reach.csv")]


# ---------- what a file (or a zone) needs decided: for the upload page and the sidebar ----------

@pytest.mark.integration
def test_a_renamed_file_needs_its_rename_decided_and_the_first_file_nothing(renamed):
    path = f"raw/private/tenant_id=nike/{renamed}/arrival_date=2026-12-18/"
    assert [(d["kind"], d["from_name"], d["to_name"]) for d in matching.to_decide(NIKE, path + "renamed.csv")] \
        == [("rename", "Imps", "Impressions")]
    assert matching.to_decide(NIKE, path + "base.csv") == []


@pytest.mark.integration
def test_a_file_that_drops_a_needed_column_needs_a_choice(views_instead):
    zone, owner, add = views_instead
    path = f"raw/private/tenant_id={zone}/kpis/arrival_date=2026-12-18/views.csv"
    assert [(d["kind"], d["missing"]) for d in matching.to_decide(owner, path)] == [("missing", "Impressions")]
    assert len(matching.to_decide(owner)) == 1                                   # the zone's count, for the sidebar


@pytest.mark.integration
def test_once_decided_nothing_is_left_to_decide(views_instead):
    zone, owner, add = views_instead
    matching.decide(owner, zone, "kpis", "Views", "Impressions", True)
    assert matching.to_decide(owner) == []
