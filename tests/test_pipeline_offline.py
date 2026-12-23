"""Offline tests for the generic pipeline path.

These never touch the Knack API: metadata is a synthetic `Application` and record
fetching goes through `FakeClient`. They exist to prove the pipeline is app-agnostic
- every case here is a shape a fresh Knack app can legally have.
"""
import dlt
import duckdb
import pytest
import requests
from dlt.pipeline.exceptions import PipelineStepFailed
from knack_sleuth.models import KnackAppMetadata

from knack_elt.knack_dlt import (
    MalformedRecord,
    RecordCountShortfall,
    build_knack_resources,
    reconcile_scd2_tables,
)
from knack_elt.mapping import non_text_field_keys


def make_object(key, name, fields, singular=None):
    """`fields` entries are (key, name, type) or (key, name, type, format)."""
    singular = singular or name

    def field(entry):
        key, name, type_, *rest = entry
        spec = {"key": key, "name": name, "type": type_}
        if rest:
            spec["format"] = rest[0]
        return spec

    return {
        "key": key,
        "name": name,
        "inflections": {"singular": singular, "plural": f"{singular}s"},
        "fields": [field(entry) for entry in fields],
    }


def make_app(objects, slug="fresh-app"):
    return KnackAppMetadata.model_validate({"application": {
        "id": "fake_app_id",
        "name": "Fresh App",
        "slug": slug,
        "home_scene": {"key": "scene_1", "slug": "home"},
        "objects": objects,
    }}).application


class FakeClient:
    """Stands in for RESTClient. Objects listed in `unreadable` raise on first page."""

    def __init__(self, pages, unreadable=()):
        self.pages = pages
        self.unreadable = set(unreadable)

    def paginate(self, url, params=None):
        object_key = url.split("/")[2]
        if object_key in self.unreadable:
            # dlt's RESTClient is requests-based and raises requests' HTTPError from
            # its raise_for_status hook. Raising anything else here would let a
            # forbidden-detection bug pass the suite.
            response = requests.Response()
            response.status_code = 403
            response.url = f"https://api.knack.test{url}"
            raise requests.exceptions.HTTPError(
                f"403 Forbidden for {object_key}", response=response
            )
        yield self.pages.get(object_key, [])


class ScriptedClient(FakeClient):
    """Returns a different page on each successive run - for multi-load SCD2 tests."""

    def __init__(self, runs):
        self.runs, self.call = runs, 0

    def paginate(self, url, params=None):
        yield self.runs[min(self.call, len(self.runs) - 1)]

    def advance(self):
        self.call += 1


class PartialFailureClient(FakeClient):
    """Yields a page, then fails - a partial batch, which must never be swallowed."""

    def paginate(self, url, params=None):
        yield [{"id": "1", "field_1": "ok"}]
        raise RuntimeError("500 mid-stream")


class ImmediateFailureClient(FakeClient):
    """A non-permission failure before the first row must never be skipped."""

    def paginate(self, url, params=None):
        raise RuntimeError("network unavailable")
        yield  # pragma: no cover - makes this a generator


@pytest.fixture
def collision_app():
    """Field names that are all legal in Knack and all used to collide."""
    return make_app([make_object("object_1", "Invoices", [
        ("field_1", "Total ($)", "currency"),
        ("field_2", "Total (%)", "number"),
        ("field_3", "%", "number"),
        ("field_4", "商品名", "short_text"),
        ("field_5", "ID", "short_text"),
        ("field_6", "Invoice ID", "short_text"),
        ("field_7", "Table Name", "short_text"),
        ("field_8", "Object ID", "short_text"),
        ("field_9", "Score", "equation"),
    ], singular="Invoice")])


def load(app, client, db_path, **kwargs):
    pipeline = dlt.pipeline(
        pipeline_name=f"test_{app.slug.replace('-', '_')}",
        dataset_name="fresh_app",
        dev_mode=False,
        destination=dlt.destinations.duckdb(str(db_path)),
    )
    status = {}
    pipeline.run(build_knack_resources(app, client, extraction_status=status, **kwargs))
    reconcile_scd2_tables(pipeline, app, status)
    return duckdb.connect(str(db_path))


def test_non_text_fields_are_registered_by_knack_key(collision_app):
    # The behavioural check (empty equation -> NULL) is in the load test.
    assert non_text_field_keys(collision_app) == {"field_1", "field_2", "field_3", "field_9"}


def test_records_survive_cleaning(collision_app, tmp_path):
    rows = [
        {"id": "r1", "field_1": "", "field_2": "10.5", "field_3": "1", "field_4": "x",
         "field_5": "a", "field_6": "b", "field_7": "mine", "field_8": "mine", "field_9": ""},
        {"id": "r2", "field_1": "99.5", "field_2": "20.5", "field_3": "2", "field_4": "y",
         "field_5": "c", "field_6": "d", "field_7": "yours", "field_8": "yours", "field_9": "4.2"},
    ]
    con = load(collision_app, FakeClient({"object_1": rows}), tmp_path / "t.duckdb")
    names = [c[0] for c in con.execute("select * from fresh_app.object_1 limit 0").description]
    by_id = {r[names.index("record_id")]: dict(zip(names, r, strict=True))
             for r in con.execute("select * from fresh_app.object_1").fetchall()}

    # Lineage columns are underscore-prefixed so a user field can never land on them.
    assert "_kn_table_name" in names and "_kn_object_id" in names
    assert by_id["r1"]["field_7"] == "mine"
    assert by_id["r1"]["field_8"] == "mine"

    # Both colliding labels keep their own stable field-key column.
    assert "field_1" in names and "field_2" in names

    # Empty strings in numeric-ish fields land as NULL, not ''.
    assert by_id["r1"]["field_1"] is None
    assert by_id["r1"]["field_9"] is None
    con.close()


def test_duplicate_object_names_do_not_crash():
    """Two objects with the same name must not collide into one dlt resource."""
    app = make_app([
        make_object("object_1", "Products", [("field_1", "SKU", "short_text")]),
        make_object("object_2", "Products", [("field_2", "SKU", "short_text")]),
    ])
    source = build_knack_resources(app, FakeClient({}))
    assert len(list(source.resources)) >= 2


def test_skip_unreadable_object_still_loads_the_rest(tmp_path):
    app = make_app([
        make_object("object_1", "A", [("field_1", "X", "short_text")]),
        make_object("object_2", "B", [("field_2", "Y", "short_text")]),
    ])
    client = FakeClient({"object_1": [{"id": "1", "field_1": "ok"}]}, unreadable=["object_2"])
    con = load(app, client, tmp_path / "t.duckdb", skip_unreadable=True)
    assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == 1
    con.close()


def test_partial_failure_aborts_even_when_skipping(tmp_path):
    """A half-fetched object must not reach the SCD2 merge: the rows it failed to
    yield would be retired as if they had been deleted in Knack."""
    app = make_app([make_object("object_1", "A", [("field_1", "X", "short_text")])])
    with pytest.raises(PipelineStepFailed):
        load(app, PartialFailureClient({}), tmp_path / "t.duckdb", skip_unreadable=True)


def test_non_permission_failure_is_not_skipped(tmp_path):
    app = make_app([make_object("object_1", "A", [("field_1", "X", "short_text")])])
    with pytest.raises(PipelineStepFailed):
        load(app, ImmediateFailureClient({}), tmp_path / "t.duckdb", skip_unreadable=True)


def test_unreadable_object_aborts_by_default(tmp_path):
    app = make_app([make_object("object_1", "A", [("field_1", "X", "short_text")])])
    with pytest.raises(PipelineStepFailed):
        load(app, FakeClient({}, unreadable=["object_1"]), tmp_path / "t.duckdb")


def test_user_field_named_id_cannot_clobber_record_id(tmp_path):
    app = make_app([make_object("object_1", "Invoices", [
        ("field_1", "ID", "auto_increment"),
        ("field_2", "Amount", "currency"),
    ], singular="Invoice")])
    rows = [{"id": "knack_row_1", "field_1": "INV-001", "field_2": "10"}]
    con = load(app, FakeClient({"object_1": rows}), tmp_path / "t.duckdb")
    names = [c[0] for c in con.execute("select * from fresh_app.object_1 limit 0").description]
    row = dict(zip(names, con.execute("select * from fresh_app.object_1").fetchall()[0], strict=True))

    assert row["field_1"] == "INV-001"
    assert row["record_id"] == "knack_row_1", "Knack's row id belongs in record_id"
    con.close()


def test_knack_auto_record_id_field_cannot_clobber_the_merge_key(tmp_path):
    """Knack auto-adds a "Record ID" field holding a copy of the row id. Unreserved it
    would slugify onto record_id and overwrite the merge key."""
    app = make_app([make_object("object_1", "Clients", [
        ("field_1", "Record ID", "short_text"),
        ("field_2", "Title", "short_text"),
    ], singular="Course")])
    rows = [{"id": "knack_row_1", "field_1": "knack_row_1", "field_2": "Acme Corp"}]
    con = load(app, FakeClient({"object_1": rows}), tmp_path / "t.duckdb")
    names = [c[0] for c in con.execute("select * from fresh_app.object_1 limit 0").description]
    row = dict(zip(names, con.execute("select * from fresh_app.object_1").fetchall()[0], strict=True))

    assert row["record_id"] == "knack_row_1"
    assert row["field_1"] == "knack_row_1", "the auto-field keeps its stable field key"
    con.close()


def test_app_without_the_auto_record_id_field_still_keys_correctly(tmp_path):
    """record_id comes from the payload's top-level id, not from Knack's auto-field, so
    an app predating that field keys the same way."""
    app = make_app([make_object("object_1", "Legacy", [("field_1", "Name", "short_text")])])
    con = load(app, FakeClient({"object_1": [{"id": "abc", "field_1": "x"}]}), tmp_path / "t.duckdb")
    assert con.execute("select record_id from fresh_app.object_1").fetchone()[0] == "abc"
    con.close()


def test_scd2_lifecycle_across_two_loads(tmp_path):
    """The merge key change is only really exercised by a second load: an edited record
    must retire its old version, and a record that vanishes must be retired outright."""
    app = make_app([make_object("object_1", "Clients", [("field_1", "Title", "short_text")])])
    client = ScriptedClient([
        [{"id": "r1", "field_1": "Acme Corp"}, {"id": "r2", "field_1": "Globex Inc"}],
        [{"id": "r1", "field_1": "Acme Corp v2"}],   # r1 edited, r2 deleted in Knack
    ])
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_scd2", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    status = {}
    pipeline.run(build_knack_resources(app, client, extraction_status=status))
    reconcile_scd2_tables(pipeline, app, status)
    client.advance()
    status = {}
    pipeline.run(build_knack_resources(app, client, extraction_status=status))
    reconcile_scd2_tables(pipeline, app, status)

    con = duckdb.connect(str(db))
    rows = con.execute("""select record_id, field_1, _dlt_valid_to is null as live
                          from fresh_app.object_1 order by record_id, live""").fetchall()
    live = {(r[0], r[1]) for r in rows if r[2]}
    retired = {(r[0], r[1]) for r in rows if not r[2]}

    assert live == {("r1", "Acme Corp v2")}, f"live rows wrong: {rows}"
    assert ("r1", "Acme Corp") in retired, "the edited record's old version should be retired"
    assert ("r2", "Globex Inc") in retired, "a record deleted in Knack should be retired"
    con.close()


def test_default_db_dir_is_stable_across_working_directories(tmp_path, monkeypatch):
    """The default must not be CWD-relative: the same app has to keep one warehouse
    wherever the command runs, or a record's SCD2 history silently splits in two."""
    from knack_elt.cli import default_db_dir

    monkeypatch.delenv("XDG_DATA_HOME", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    first = default_db_dir()
    (tmp_path / "elsewhere").mkdir()
    monkeypatch.chdir(tmp_path / "elsewhere")
    assert default_db_dir() == first
    assert first.is_absolute()
    assert "tests/data" not in str(first)


def test_default_db_dir_honours_xdg_data_home(tmp_path, monkeypatch):
    from knack_elt.cli import default_db_dir

    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg"))
    assert default_db_dir() == tmp_path / "xdg" / "knack-elt"


def test_object_names_that_normalize_alike_get_separate_tables(tmp_path):
    """Mutable, colliding labels never participate in physical table identity."""
    app = make_app([
        make_object("object_1", "Order Items", [("field_1", "SKU", "short_text")]),
        make_object("object_2", "order-items", [("field_2", "SKU", "short_text")]),
    ])
    client = FakeClient({
        "object_1": [{"id": "a", "field_1": "from-object-1"}],
        "object_2": [{"id": "b", "field_2": "from-object-2"}],
    })
    con = load(app, client, tmp_path / "t.duckdb")
    tables = [r[0] for r in con.execute(
        "select table_name from information_schema.tables where table_schema='fresh_app'"
    ).fetchall()]
    data_tables = [t for t in tables if not t.startswith("_dlt")]
    assert len(data_tables) == 2, f"the two objects shared a table: {data_tables}"
    con.close()


def test_non_latin_object_names_do_not_collide(tmp_path):
    """Non-Latin labels do not matter because immutable object keys name tables."""
    app = make_app([
        make_object("object_1", "顧客", [("field_1", "Name", "short_text")]),
        make_object("object_2", "注文", [("field_2", "Total", "number")]),
    ])
    client = FakeClient({
        "object_1": [{"id": "a", "field_1": "x"}],
        "object_2": [{"id": "b", "field_2": "1"}],
    })
    con = load(app, client, tmp_path / "t.duckdb")
    data_tables = [r[0] for r in con.execute(
        "select table_name from information_schema.tables where table_schema='fresh_app'"
    ).fetchall() if not r[0].startswith("_dlt")]
    assert len(data_tables) == 2, f"non-Latin object names collided: {data_tables}"
    assert not any(t.startswith("_") for t in data_tables), "dlt owns the underscore prefix"
    con.close()


def test_colliding_objects_do_not_retire_each_others_rows(tmp_path):
    """The real cost of a shared table: on the next run, one object's SCD2 merge
    retires the other object's rows, falsely marking them deleted in Knack."""
    app = make_app([
        make_object("object_1", "Order Items", [("field_1", "SKU", "short_text")]),
        make_object("object_2", "order-items", [("field_2", "SKU", "short_text")]),
    ])
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_collide", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    # Fresh dicts per run: the resource renames `id` in place, so a row cannot be
    # replayed - which is fine against a live API, where every page is new JSON.
    pipeline.run(build_knack_resources(app, FakeClient({
        "object_1": [{"id": "a", "field_1": "keep-me"}],
        "object_2": [{"id": "b", "field_2": "keep-me-too"}],
    })))
    # Second run: object_2 returns nothing. It must not retire object_1's record.
    pipeline.run(build_knack_resources(app, FakeClient({
        "object_1": [{"id": "a", "field_1": "keep-me"}],
    })))

    con = duckdb.connect(str(db))
    # dlt stores the normalized name, so ask the catalog rather than guessing.
    tables = [r[0] for r in con.execute(
        "select table_name from information_schema.tables where table_schema='fresh_app'"
    ).fetchall() if not r[0].startswith("_dlt")]
    live = {t: con.execute(
        f'select count(*) from fresh_app."{t}" where _dlt_valid_to is null'
    ).fetchone()[0] for t in tables}

    assert sum(live.values()) == 2, (
        f"a record was retired by an unrelated object's merge: {live}")
    con.close()


def _field_columns(con):
    return [name for (name,) in con.execute(
        "select column_name from information_schema.columns "
        "where table_schema = 'fresh_app' and table_name = 'object_1' "
        "and column_name like 'field%' order by ordinal_position"
    ).fetchall()]


def test_labels_never_name_a_physical_column(tmp_path):
    """Fails the moment anyone reintroduces label-derived column names: a field labelled
    "Record ID" would claim the merge key, and near-identical labels would collide."""
    app = make_app([make_object("object_1", "Invoices", [
        ("field_1", "Record ID", "short_text"),
        ("field_2", "Total ($)", "currency"),
        ("field_3", "Total (%)", "number"),
    ], singular="Invoice")])
    rows = [{"id": "r1", "field_1": "mine", "field_2": 1, "field_3": 2}]
    con = load(app, FakeClient({"object_1": rows}), tmp_path / "t.duckdb")
    assert _field_columns(con) == ["field_1", "field_2", "field_3"]
    assert con.execute("select record_id, field_1 from fresh_app.object_1").fetchall() == [("r1", "mine")]
    con.close()


class CountingClient(FakeClient):
    """Mimics Knack's envelope: pages carry a `total_records` the paginator drops."""

    def __init__(self, pages, totals):
        super().__init__(pages)
        self.totals = totals  # object_key -> total_records reported, or list per page

    def paginate(self, url, params=None):
        object_key = url.split("/")[2]
        reported = self.totals.get(object_key)
        rows = self.pages.get(object_key, [])
        totals = reported if isinstance(reported, list) else [reported]
        for total in totals:
            page = _PageWithResponse(rows, total)
            rows = []  # subsequent pages empty; the count check is what matters
            yield page


class _PageWithResponse(list):
    def __init__(self, rows, total):
        super().__init__(rows)
        self.response = _FakeResponse(total)


class _FakeResponse:
    def __init__(self, total):
        self._total = total

    def json(self):
        if self._total is None:
            raise ValueError("no envelope")
        return {"total_records": self._total}


def _one_object_app():
    return make_app([make_object("object_1", "A", [("field_1", "X", "short_text")])])


def test_record_without_an_id_aborts_even_with_no_reported_total(tmp_path):
    """Knack always assigns an id, so a record without one is a malformed payload.
    Skipping it would silently shrink the batch, and when the envelope carries no
    total_records nothing else would notice."""
    client = CountingClient(
        {"object_1": [{"id": "1", "field_1": "a"}, {"field_1": "orphan"}]},
        {"object_1": None},
    )
    with pytest.raises(PipelineStepFailed) as exc:
        load(_one_object_app(), client, tmp_path / "t.duckdb")
    chain, err = [], exc.value
    while err is not None:
        chain.append(type(err))
        err = err.__cause__ or err.__context__
    assert MalformedRecord in chain, chain


def test_record_without_an_id_is_not_swallowed_by_skip_unreadable(tmp_path):
    """--skip-unreadable covers a 403 before any row is yielded, nothing else."""
    client = CountingClient(
        {"object_1": [{"id": "1", "field_1": "a"}, {"field_1": "orphan"}]},
        {"object_1": None},
    )
    with pytest.raises(PipelineStepFailed):
        load(_one_object_app(), client, tmp_path / "t.duckdb", skip_unreadable=True)


def test_shortfall_against_total_records_aborts(tmp_path):
    """A record that slid across a page boundary must not reach the merge, which
    would retire it as deleted in Knack."""
    client = CountingClient({"object_1": [{"id": "1", "field_1": "a"}]}, {"object_1": 5})
    with pytest.raises(PipelineStepFailed) as exc:
        load(_one_object_app(), client, tmp_path / "t.duckdb")
    # dlt wraps the resource's exception; the cause is what we care about.
    causes = []
    err = exc.value
    while err is not None:
        causes.append(type(err))
        err = err.__cause__ or err.__context__
    assert RecordCountShortfall in causes, f"wrong exception chain: {causes}"


def test_shortfall_is_not_swallowed_by_skip_unreadable(tmp_path):
    """--skip-unreadable covers objects that fail before yielding; a short batch is a
    different animal and must still abort."""
    client = CountingClient({"object_1": []}, {"object_1": 5})
    with pytest.raises(PipelineStepFailed):
        load(_one_object_app(), client, tmp_path / "t.duckdb", skip_unreadable=True)


def test_matching_count_loads_normally(tmp_path):
    client = CountingClient({"object_1": [{"id": "1", "field_1": "a"}]}, {"object_1": 1})
    con = load(_one_object_app(), client, tmp_path / "t.duckdb")
    assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == 1
    con.close()


def test_records_added_mid_run_do_not_trip_the_check(tmp_path):
    """The count rising between the first and last page is a concurrent insert, not a
    miss - the floor is what was there throughout."""
    client = CountingClient({"object_1": [{"id": "1", "field_1": "a"}]}, {"object_1": [1, 9]})
    con = load(_one_object_app(), client, tmp_path / "t.duckdb")
    assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == 1
    con.close()


def test_missing_total_records_skips_the_check(tmp_path):
    """Reconciliation is best-effort: an envelope without the count must not break."""
    client = CountingClient({"object_1": [{"id": "1", "field_1": "a"}]}, {"object_1": None})
    con = load(_one_object_app(), client, tmp_path / "t.duckdb")
    assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == 1
    con.close()


class PagedClient(FakeClient):
    """Several pages for one object, each reporting the same total."""

    def __init__(self, pages, total):
        self.page_rows, self.total = pages, total

    def paginate(self, url, params=None):
        for rows in self.page_rows:
            yield _PageWithResponse(rows, self.total)


def test_a_record_read_twice_becomes_one_live_row(tmp_path):
    """The SCD2 merge does not dedupe within a batch, even on identical rows."""
    client = PagedClient([
        [{"id": "1", "field_1": "a"}, {"id": "2", "field_1": "b"}],
        [{"id": "2", "field_1": "b"}, {"id": "1", "field_1": "edited mid-read"}],
    ], total=2)
    con = load(_one_object_app(), client, tmp_path / "t.duckdb")
    assert con.execute(
        "select record_id, field_1 from fresh_app.object_1 order by record_id"
    ).fetchall() == [("1", "a"), ("2", "b")]
    con.close()


def test_a_repeated_record_does_not_hide_a_missed_one(tmp_path):
    """Three rows arrive and Knack says three, but record 3 never did."""
    client = PagedClient([
        [{"id": "1", "field_1": "a"}, {"id": "2", "field_1": "b"}],
        [{"id": "1", "field_1": "a"}],
    ], total=3)
    with pytest.raises(PipelineStepFailed, match="2 distinct records"):
        load(_one_object_app(), client, tmp_path / "t.duckdb")


def test_log_messages_name_the_object_by_its_label(tmp_path, caplog):
    app = make_app([make_object("object_1", "Customers", [("field_1", "X", "short_text")])])
    with caplog.at_level("INFO"):
        load(app, FakeClient({"object_1": [{"id": "1"}]}), tmp_path / "t.duckdb").close()
    assert any("Customers (object_1)" in r.message for r in caplog.records)


def test_genuinely_empty_object_is_consistent(tmp_path):
    """Zero fetched and zero reported agree, so this is not a shortfall."""
    load(_one_object_app(), CountingClient({"object_1": []}, {"object_1": 0}),
         tmp_path / "t.duckdb")


def test_confirmed_empty_object_retires_previously_live_rows(tmp_path):
    app = _one_object_app()
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_empty", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    status = {}
    pipeline.run(build_knack_resources(
        app, FakeClient({"object_1": [{"id": "1", "field_1": "a"}]}),
        extraction_status=status,
    ))
    reconcile_scd2_tables(pipeline, app, status)

    status = {}
    pipeline.run(build_knack_resources(
        app, CountingClient({"object_1": []}, {"object_1": 0}),
        extraction_status=status,
    ))
    reconcile_scd2_tables(pipeline, app, status)

    con = duckdb.connect(str(db))
    assert con.execute(
        "select _dlt_valid_to is not null from fresh_app.object_1 where record_id='1'"
    ).fetchone()[0]
    con.close()


def test_object_removed_from_metadata_retires_its_live_rows(tmp_path):
    first_app = make_app([
        make_object("object_1", "Old", [("field_1", "X", "short_text")]),
        make_object("object_2", "Keep", [("field_2", "Y", "short_text")]),
    ])
    second_app = make_app([
        make_object("object_2", "Keep", [("field_2", "Y", "short_text")]),
    ])
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_removed", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    status = {}
    pipeline.run(build_knack_resources(first_app, FakeClient({
        "object_1": [{"id": "gone", "field_1": "a"}],
        "object_2": [{"id": "keep", "field_2": "b"}],
    }), extraction_status=status))
    reconcile_scd2_tables(pipeline, first_app, status)

    status = {}
    pipeline.run(build_knack_resources(second_app, FakeClient({
        "object_2": [{"id": "keep", "field_2": "b"}],
    }), extraction_status=status))
    reconcile_scd2_tables(pipeline, second_app, status)

    con = duckdb.connect(str(db))
    assert con.execute(
        "select _dlt_valid_to is not null from fresh_app.object_1 where record_id='gone'"
    ).fetchone()[0]
    assert con.execute(
        "select _dlt_valid_to is null from fresh_app.object_2 where record_id='keep'"
    ).fetchone()[0]
    con.close()


def test_object_and_field_renames_keep_one_physical_identity(tmp_path):
    first_app = make_app([
        make_object("object_1", "Clients", [("field_1", "Title", "short_text")]),
    ])
    renamed_app = make_app([
        make_object("object_1", "Customers", [("field_1", "Name", "short_text")]),
    ], slug="renamed-app")
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_rename", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    status = {}
    pipeline.run(build_knack_resources(first_app, FakeClient({
        "object_1": [{"id": "1", "field_1": "Acme Corp"}],
    }), extraction_status=status))
    reconcile_scd2_tables(pipeline, first_app, status)

    status = {}
    pipeline.run(build_knack_resources(renamed_app, FakeClient({
        "object_1": [{"id": "1", "field_1": "Acme Corp v2"}],
    }), extraction_status=status))
    reconcile_scd2_tables(pipeline, renamed_app, status)

    con = duckdb.connect(str(db))
    data_tables = [row[0] for row in con.execute(
        "select table_name from information_schema.tables "
        "where table_schema='fresh_app' and table_name not like '_dlt%'"
    ).fetchall()]
    assert data_tables == ["object_1"]
    rows = con.execute(
        "select field_1, _dlt_valid_to is null from fresh_app.object_1 "
        "order by _dlt_valid_from"
    ).fetchall()
    assert rows == [("Acme Corp", False), ("Acme Corp v2", True)]
    con.close()


def test_zero_rows_without_a_reported_total_does_not_retire(tmp_path):
    """Reconciliation fails open: an empty page Knack never counted is not proof the
    object is empty, and retiring on it would delete history on a source hiccup."""
    app = _one_object_app()
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_fail_open", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    client = ScriptedClient([
        [{"id": "1", "field_1": "here"}],
        [],  # no envelope, so no total_records - the count is unknown, not zero
    ])
    status = {}
    pipeline.run(build_knack_resources(app, client, extraction_status=status))
    reconcile_scd2_tables(pipeline, app, status)

    client.advance()
    status = {}
    pipeline.run(build_knack_resources(app, client, extraction_status=status))
    assert status["object_1"] == {
        "completed": True, "skipped": False, "yielded": 0, "totals": []
    }
    assert reconcile_scd2_tables(pipeline, app, status) == []

    con = duckdb.connect(str(db))
    assert con.execute(
        "select _dlt_valid_to is null from fresh_app.object_1 where record_id='1'"
    ).fetchone()[0]
    con.close()


def test_skipped_unreadable_object_keeps_its_live_rows(tmp_path):
    """--skip-unreadable must not look like "Knack reported zero" to reconciliation."""
    app = _one_object_app()
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_skip_keeps", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    status = {}
    pipeline.run(build_knack_resources(app, FakeClient({
        "object_1": [{"id": "1", "field_1": "here"}],
    }), extraction_status=status))
    reconcile_scd2_tables(pipeline, app, status)

    status = {}
    pipeline.run(build_knack_resources(
        app, FakeClient({}, unreadable=["object_1"]),
        skip_unreadable=True, extraction_status=status,
    ))
    assert status["object_1"]["skipped"] and not status["object_1"]["completed"]
    assert reconcile_scd2_tables(pipeline, app, status) == []

    con = duckdb.connect(str(db))
    assert con.execute(
        "select _dlt_valid_to is null from fresh_app.object_1 where record_id='1'"
    ).fetchone()[0]
    con.close()


def test_rows_without_lineage_are_left_live(tmp_path):
    """A NULL _kn_object_id cannot be matched by `= %s`; retiring it would log a
    retirement that never happened."""
    app = _one_object_app()
    db = tmp_path / "t.duckdb"
    pipeline = dlt.pipeline(pipeline_name="test_null_lineage", dataset_name="fresh_app",
                            dev_mode=False, destination=dlt.destinations.duckdb(str(db)))
    status = {}
    pipeline.run(build_knack_resources(app, FakeClient({
        "object_1": [{"id": "1", "field_1": "here"}],
    }), extraction_status=status))

    con = duckdb.connect(str(db))
    con.execute("update fresh_app.object_1 set _kn_object_id = NULL where record_id='1'")
    con.close()

    assert reconcile_scd2_tables(pipeline, app, status) == []
    con = duckdb.connect(str(db))
    assert con.execute(
        "select _dlt_valid_to is null from fresh_app.object_1 where record_id='1'"
    ).fetchone()[0]
    con.close()


def _flags_app(default):
    return make_app([make_object("object_1", "Flags", [
        ("field_1", "Active", "boolean", {"default": default, "format": "yes_no"}),
        ("field_2", "Unformatted", "boolean"),
    ])])


def test_a_blank_boolean_loads_as_null(tmp_path):
    """A boolean nobody has set comes back as '' in format=raw. NULL keeps "never set"
    apart from "set to the default", and keeps the column boolean."""
    con = load(_flags_app(True), FakeClient({"object_1": [
        {"id": "1", "field_1": "", "field_2": ""},
        {"id": "2", "field_1": False, "field_2": True},
    ]}), tmp_path / "t.duckdb")
    assert con.execute(
        "select record_id, field_1, field_2 from fresh_app.object_1 order by record_id"
    ).fetchall() == [("1", None, None), ("2", False, True)]
    con.close()


def test_a_boolean_nobody_has_set_still_has_a_column(tmp_path):
    con = load(_flags_app(True), FakeClient({"object_1": [{"id": "1", "field_1": ""}]}),
               tmp_path / "t.duckdb")
    assert con.execute(
        "select typeof(field_1), field_1, field_2 from fresh_app.object_1"
    ).fetchall() == [("BOOLEAN", None, None)]
    con.close()


def test_a_text_field_that_becomes_a_boolean_settles_after_one_version(tmp_path):
    """The boolean hint meets a column that already holds text."""
    before = make_app([make_object("object_1", "Flags", [("field_1", "Active", "short_text")])])
    for app, value, versions in ((before, "yes", 1), (_flags_app(True), True, 2),
                                 (_flags_app(True), True, 2)):
        con = load(app, FakeClient({"object_1": [{"id": "1", "field_1": value}]}),
                   tmp_path / "t.duckdb")
        assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == versions
        con.close()


def test_changing_a_default_in_knack_does_not_rewrite_history(tmp_path):
    rows = [{"id": "1", "field_1": ""}, {"id": "2", "field_1": True}]
    for default in (False, True):
        con = load(_flags_app(default), FakeClient({"object_1": [dict(r) for r in rows]}),
                   tmp_path / "t.duckdb")
        assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == 2
        con.close()


def test_the_field_catalog_records_declared_defaults():
    from knack_elt.cli import schema_catalog_rows

    _, fields = schema_catalog_rows(_flags_app(True), "a")
    assert [f["default_value"] for f in fields] == [True, None]


def test_system_and_user_field_names_do_not_collide(tmp_path):
    app = make_app([make_object("object_1", "Users", [
        ("field_1", "Account Status", "short_text"),
    ])])
    con = load(app, FakeClient({"object_1": [{
        "id": "1", "account_status": "active", "field_1": "custom"
    }]}), tmp_path / "t.duckdb")
    assert con.execute(
        "select account_status, field_1 from fresh_app.object_1"
    ).fetchone() == ("active", "custom")
    con.close()


def test_legacy_slug_named_warehouse_is_flagged_not_reused(tmp_path):
    """The old file must stay a separate, untouched namespace - and be findable."""
    from knack_elt.cli import legacy_db_path, stable_app_identifier

    legacy = legacy_db_path("acme-ops", tmp_path)
    assert legacy == tmp_path / "knack_acme_ops_data.duckdb"
    current = tmp_path / f"knack_{stable_app_identifier('app/id')}_data.duckdb"
    assert legacy != current


def test_stable_app_identifier_depends_on_app_id_not_slug():
    from knack_elt.cli import schema_catalog_rows, stable_app_identifier

    assert stable_app_identifier("app/id") == stable_app_identifier("app/id")
    assert stable_app_identifier("app/id") != stable_app_identifier("app-id")
    assert stable_app_identifier("123").startswith("app_")

    objects, fields = schema_catalog_rows(_one_object_app(), "app/id")
    assert objects == [{
        "app_id": "app/id", "object_id": "object_1", "object_name": "A", "table_name": "object_1",
    }]
    assert fields[0]["column_name"] == "field_1"
    assert fields[0]["field_name"] == "X"


# --- Signed file links ----------------------------------------------------------------
# Knack signs file links afresh on every read. Everything below is invented.

_ASSET = "https://files.example.test/assets/app_0000/file_0001/report.pdf"


def _signed(link, signature, date="20260101T000000Z"):
    return (
        f"{link}?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        f"&X-Amz-Content-Sha256=UNSIGNED-PAYLOAD"
        f"&X-Amz-Credential=EXAMPLEKEY%2F20260101%2Fus-east-1%2Fs3%2Faws4_request"
        f"&X-Amz-Date={date}&X-Amz-Expires=604800"
        f"&X-Amz-Signature={signature}&X-Amz-SignedHeaders=host"
        f"&response-content-disposition=attachment%3B%20filename%3D%22report.pdf%22"
        f"&response-content-type=application%2Fpdf"
        f"&x-amz-checksum-mode=ENABLED&x-id=GetObject"
    )


def _file_value(signature, filename="report.pdf"):
    return {
        "id": "file_0001", "application_id": "app_0000", "type": "file",
        "source": "upload", "filename": filename,
        "url": "https://api.example.test/v1/applications/app_0000/download/asset/file_0001/report.pdf",
        "signed_url": _signed(_ASSET, signature),
        "signed_url_inline": _signed(_ASSET, signature + "1"),
        "thumb_url": "", "size": 1234, "field_key": "field_2", "checksum": "abc123",
    }


def _files_app():
    return make_app([make_object("object_1", "Documents", [
        ("field_1", "Notes", "paragraph_text"),
        ("field_2", "Attachment", "file"),
        ("field_3", "Photo", "image"),
    ])])


def _load_twice(tmp_path, first, second):
    db = tmp_path / "t.duckdb"
    for rows in (first, second):
        load(_files_app(), FakeClient({"object_1": rows}), db).close()
    return duckdb.connect(str(db))


def test_resigned_file_links_do_not_add_a_version(tmp_path):
    con = _load_twice(tmp_path,
                      [{"id": "1", "field_2": _file_value("aaaa"), "field_3": _signed(_ASSET, "aaaa")}],
                      [{"id": "1", "field_2": _file_value("bbbb"), "field_3": _signed(_ASSET, "bbbb")}])
    assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == 1
    con.close()


def test_a_changed_filename_still_adds_a_version(tmp_path):
    con = _load_twice(tmp_path, [{"id": "1", "field_2": _file_value("aaaa")}],
                      [{"id": "1", "field_2": _file_value("bbbb", filename="report-v2.pdf")}])
    assert con.execute("select count(*) from fresh_app.object_1").fetchone()[0] == 2
    con.close()


def test_no_signature_reaches_the_warehouse(tmp_path):
    con = load(_files_app(), FakeClient({"object_1": [{
        "id": "1", "field_2": [_file_value("aaaa")], "field_3": _signed(_ASSET, "aaaa"),
    }]}), tmp_path / "t.duckdb")
    dumped = str(con.execute("select * from fresh_app.object_1").fetchall())
    assert "x-amz-" not in dumped.lower()
    stored = con.execute("select field_2 from fresh_app.object_1").fetchone()[0]
    assert _ASSET in stored and "report.pdf" in stored
    con.close()


def _strip(value):
    from knack_elt.knack_dlt import strip_signed_links
    return strip_signed_links(value)


def test_a_file_dict_keeps_every_key_but_the_signature():
    value = _file_value("aaaa")
    assert _strip(value) == {**value, "signed_url": _ASSET, "signed_url_inline": _ASSET}


def test_a_list_of_file_dicts_is_stripped():
    assert [v["signed_url"] for v in _strip([_file_value("a"), _file_value("b")])] == [_ASSET, _ASSET]


def test_a_json_string_is_stripped_and_otherwise_unchanged():
    import json
    for text in (json.dumps(_file_value("aaaa")), json.dumps([_file_value("aaaa")]),
                 json.dumps(_file_value("aaaa")).replace("/", "\\/"),
                 json.dumps(_file_value("aaaa")).replace("&", "\\u0026")):
        stripped = _strip(text)
        assert "x-amz-" not in stripped.lower()
        expected = text.split("?")[0]
        assert stripped.startswith(expected)
    assert json.loads(_strip(json.dumps(_file_value("aaaa")))) == _strip(_file_value("aaaa"))


def test_a_plain_signed_url_is_stripped():
    assert _strip(_signed(_ASSET, "aaaa")) == _ASSET
    # Parameter names match without regard to case.
    assert _strip(_signed(_ASSET, "aaaa").lower()) == _ASSET.lower()


def test_html_links_are_stripped_with_escaped_ampersands():
    html = (f'<a href="{_signed(_ASSET, "aaaa").replace("&", "&amp;")}">report.pdf</a> '
            f"<img src='{_signed(_ASSET, 'bbbb')}'>")
    assert _strip(html) == f'<a href="{_ASSET}">report.pdf</a> <img src=\'{_ASSET}\'>'


def test_unsigned_links_and_blank_values_are_unchanged():
    for value in ("", None, [], {}, "https://www.example.test/page?id=7&lang=en",
                  "https://www.example.test/report.pdf", {"url": "https://x.example.test/?a=1"}):
        assert _strip(value) == value


def test_blank_file_values_load_as_before(tmp_path):
    con = load(_files_app(), FakeClient({"object_1": [
        {"id": "1", "field_1": "", "field_2": "", "field_3": ""},
    ]}), tmp_path / "t.duckdb")
    assert con.execute("select field_2, field_3 from fresh_app.object_1").fetchone() == ("", "")
    con.close()


def test_a_signed_link_in_a_text_field_is_kept(tmp_path):
    typed = _signed(_ASSET, "aaaa")
    con = load(_files_app(), FakeClient({"object_1": [
        {"id": "1", "field_1": typed, "field_2": _file_value("aaaa")},
    ]}), tmp_path / "t.duckdb")
    assert con.execute("select field_1 from fresh_app.object_1").fetchone()[0] == typed
    con.close()
