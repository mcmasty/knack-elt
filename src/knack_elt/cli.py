import logging
import os
import re
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any, NoReturn

import dlt
import duckdb
import typer
from knack_sleuth import load_app_metadata
from rich.console import Console
from rich.table import Table

from knack_elt import __version__
from knack_elt.config import settings
from knack_elt.knack_dlt import (
    build_knack_resources,
    create_rest_client,
    reconcile_scd2_tables,
)
from knack_elt.labels import (
    FIELD_CATALOG,
    OBJECT_CATALOG,
    LabelNameCollision,
    LabelViewPlan,
    MissingCatalogs,
    apply_label_views,
    labels_schema_name,
    plan_label_views,
)
from knack_elt.mapping import declared_default

# pretty_exceptions_show_locals is already off by default in Typer >= 0.17, but the
# pin is a floor: an unhandled exception must never print the API key or the
# token-bearing MotherDuck connection string, so state it rather than inherit it.
cli = typer.Typer(pretty_exceptions_show_locals=False)
console = Console()

logging.basicConfig(level=logging.INFO)

def default_db_dir() -> Path:
    """Where local DuckDB files go when --db-path is not given.

    A stable per-user directory, not the working directory: the same app must
    keep one warehouse wherever the command is run. A CWD-relative default
    silently splits a record's SCD2 history across directories, which is worse
    than being one `--db-path` away from the location you wanted.
    """
    xdg = os.environ.get("XDG_DATA_HOME")
    base = Path(xdg) if xdg else Path.home() / ".local" / "share"
    return base / "knack-elt"


def stable_app_identifier(app_id: str) -> str:
    """A filesystem/SQL-safe identity derived from the immutable Knack app id."""
    readable = re.sub(r"[^a-z0-9]+", "_", app_id.lower()).strip("_")[:32] or "app"
    digest = sha256(app_id.encode()).hexdigest()[:8]
    return f"app_{readable}_{digest}"


def legacy_db_path(slug: str, directory: Path) -> Path:
    """Where releases before stable identities put this app's local warehouse.

    Naming moved from the editable slug to `stable_app_identifier()`, which starts a
    new physical namespace on purpose - the old file is not migrated, and nothing in
    the new pipeline can see it. Point at it so an upgrade does not look like data
    loss.
    """
    return directory / f"knack_{slug.replace('-', '_')}_data.duckdb"


_WAREHOUSE_NAME = re.compile(r"[a-z][a-z0-9_]{0,39}$")
_DERIVED_SHAPE = re.compile(r"app_.*_[0-9a-f]{8}$")


def resolve_warehouse_name(flag_value: str | None) -> str | None:
    """--name beats KNACK_WAREHOUSE_NAME beats None (derive from the app id).

    An explicitly passed empty --name is returned as-is so validation rejects it;
    silently treating it as "unset" would make a quoting mistake in a wrapper
    script fall back to the derived name and split the warehouse.
    """
    if flag_value is not None:
        return flag_value
    return settings.warehouse_name or None


def validate_warehouse_name(name: str) -> str | None:
    """The reason a name is unusable, or None.

    Validated, never transformed: DuckDB folds identifiers case-insensitively and
    dlt normalizes names, so a name that silently becomes something else is how the
    same app ends up with two warehouses. Requiring the already-folded form up
    front means what you typed is what every layer uses.
    """
    if not _WAREHOUSE_NAME.match(name):
        return (
            f"invalid warehouse name {name!r}: must start with a lowercase letter and "
            f"contain only lowercase letters, digits and underscores (max 40 chars)."
        )
    if _DERIVED_SHAPE.match(name):
        return (
            f"invalid warehouse name {name!r}: it has the shape of a derived "
            f"identifier (app_*_<8 hex>), which risks colliding with a real one."
        )
    return None


def _warehouse_belongs_to(path: Path, name: str, app_id: str) -> bool | None:
    """Whether the warehouse file at `path` was synced from `app_id`; None if unknown.

    Unknown means a warehouse last synced before the catalog recorded an app id, or a
    file that cannot be opened, for example because another process holds it.
    """
    try:
        with duckdb.connect(str(path), read_only=True) as con:
            return con.execute(
                f'SELECT 1 FROM "{path.stem}"."{name}"._kn_object_catalog '
                f"WHERE app_id = ? LIMIT 1",
                [app_id],
            ).fetchone() is not None
    except duckdb.CatalogException:
        return False  # no catalog table, so never a synced warehouse
    except duckdb.Error:
        return None


def warn_on_sibling_warehouse(app_id: str, name: str | None, directory: Path) -> str | None:
    """A warning when this app's *other* naming also has a warehouse on disk.

    --name today and no flag tomorrow silently splits SCD2 history across two
    files - the same failure a CWD-relative default had. Warn, never block: both
    warehouses are legitimate, and which one is stale is the operator's call.
    """
    derived = stable_app_identifier(app_id)
    if name is not None and name != derived:
        sibling, label = derived, "derived from the app id"
    elif name is None:
        # The directory is shared by every app, so a file that is known to be another
        # app's is ignored. An unknown one is still reported: a needless note costs
        # less than a history split nobody was told about.
        unknown = None
        for path in sorted(directory.glob("knack_*_data.duckdb")):
            found = path.name[len("knack_"):-len("_data.duckdb")]
            if not _WAREHOUSE_NAME.match(found) or _DERIVED_SHAPE.match(found):
                continue
            belongs = _warehouse_belongs_to(path, found, app_id)
            if belongs:
                return (
                    f"a named warehouse for this app also exists at {path}. This run uses "
                    f"the derived name {derived!r}; running without --name (or "
                    f"KNACK_WAREHOUSE_NAME) splits SCD2 history across two files."
                )
            if belongs is None and unknown is None:
                unknown = path
        if unknown is None:
            return None
        return (
            f"a named warehouse exists at {unknown}, and it does not say which app it "
            f"belongs to. If it is this app's, pass --name (or set KNACK_WAREHOUSE_NAME): "
            f"this run uses the derived name {derived!r}, which would split SCD2 history "
            f"across two files."
        )
    else:
        return None
    sibling_file = directory / f"knack_{sibling}_data.duckdb"
    if sibling_file.exists():
        return (
            f"a warehouse {label} also exists at {sibling_file}. This run uses "
            f"--name {name!r}; mixing the two naming modes splits SCD2 history "
            f"across two files."
        )
    return None


@dataclass(frozen=True)
class Warehouse:
    """Where one app's data lives. Both commands build it with `resolve_destination`."""

    destination: Any
    identifier: str  # also the dataset name
    pipeline_name: str
    db_path: Path | None  # None for MotherDuck
    label: str

    def pipeline(self):
        return dlt.pipeline(
            pipeline_name=self.pipeline_name,
            dataset_name=self.identifier,
            dev_mode=False,
            destination=self.destination,
        )


def resolve_destination(app_id: str, destination: str, db_path: Path | None,
                        name: str | None = None) -> Warehouse:
    """The warehouse both commands share.

    One function so `refresh-views` cannot drift from `run-pipeline`: two commands
    deriving the same warehouse two different ways is how a rename ends up applied
    to the wrong file. Call `resolve_options` first - the MotherDuck token it checks
    for is embedded in the connection string built here.
    """
    identifier = name or stable_app_identifier(app_id)
    database = f"knack_{identifier}_data"
    if destination == "local":
        local_db_path = (db_path or default_db_dir() / f"{database}.duckdb").resolve()
        dlt_destination = dlt.destinations.duckdb(str(local_db_path))
        label = str(local_db_path)
    else:
        local_db_path = None
        dlt_destination = dlt.destinations.motherduck(
            f"md:///{database}?token={settings.motherduck_api_key}"
        )
        label = f"MotherDuck md:///{database}"
    return Warehouse(
        destination=dlt_destination,
        identifier=identifier,
        pipeline_name=f"knack_{identifier}_pipeline",
        db_path=local_db_path,
        label=label,
    )


def fail(message: str) -> NoReturn:
    console.print(f"[bold red]Error:[/bold red] {message}")
    raise typer.Exit(code=1)


def resolve_options(app_id: str | None, destination: str, db_path: Path | None,
                    name: str | None) -> tuple[str, str | None]:
    """The app id and warehouse name to use, or exit with the reason they are unusable."""
    app_id = app_id or settings.knack_app_id
    name = resolve_warehouse_name(name)
    if not app_id:
        fail("app_id is required. Provide it via --app-id option or set KNACK_APP_ID environment variable.")
    if name is not None and (reason := validate_warehouse_name(name)):
        fail(reason)
    if destination not in ("local", "motherduck"):
        fail(f"unknown destination {destination!r}; expected 'local' or 'motherduck'.")
    if destination == "motherduck" and db_path is not None:
        fail("--db-path only applies to --destination local.")
    if destination == "motherduck" and not settings.motherduck_api_key:
        fail("--destination motherduck requires motherduck_api_key in the environment or .env.")
    return app_id, name


def resolve_excluded_fields(flags: list[str] | None, kn_app) -> frozenset[str]:
    """Field keys to leave out: the flags, or KNACK_EXCLUDE_FIELDS when there are none.

    An unknown key stops the run. Ignoring it would load a field someone asked to
    leave out, and a typo is the likeliest cause.
    """
    raw = flags or settings.exclude_fields.split(",")
    excluded = frozenset(key.strip() for key in raw if key.strip())
    known = {field.key for obj in kn_app.objects for field in obj.fields}
    if unknown := sorted(excluded - known):
        fail(
            f"cannot exclude {', '.join(unknown)}: this app has no such field. Use field "
            f"keys such as field_12, from _kn_field_catalog. If a field was deleted in "
            f"Knack, remove it from --exclude-field or KNACK_EXCLUDE_FIELDS."
        )
    return excluded


def _stdin_is_tty() -> bool:
    """A seam: Typer's CliRunner substitutes its own stdin stream during `invoke`,
    so tests patch this function rather than `sys.stdin.isatty` directly."""
    return sys.stdin.isatty()


def print_plan_changes(plan: LabelViewPlan) -> None:
    for old, new, object_key in plan.renamed:
        console.print(f"  ~ {old!r} -> {new!r}  ({object_key})")
    for name, reason in plan.changed:
        console.print(f"  * {name!r} {reason}")
    for name in plan.created:
        console.print(f"  + {name!r}")
    for name in plan.dropped:
        console.print(f"  - {name!r}")


def _report_label_drift(pipeline) -> None:
    """Read-only, and this must never fail or change `run-pipeline`'s exit code -
    a successful load that cannot be described is still a successful load.

    Silent when there is no drift, and silent when the `_labels` schema does not
    exist at all: a warehouse that has never had `refresh-views` run against it is
    not "drifted", it is simply a user who has not opted into the view layer. Only
    `plan_label_views` (via `refresh-views`) treats "nothing built yet" as a plan to
    create everything; this report must not spam that same warehouse on every sync.
    """
    try:
        labels_schema = labels_schema_name(pipeline.dataset_name)
        with pipeline.sql_client() as sql_client:
            exists = bool(sql_client.execute_sql(
                "SELECT 1 FROM information_schema.schemata "
                "WHERE catalog_name = current_database() AND schema_name = %s",
                labels_schema,
            ))
        if not exists:
            return

        drift = plan_label_views(pipeline)
        if drift.is_empty():
            return

        console.print(f"\n[bold yellow]Label drift[/bold yellow] in {drift.labels_schema}:")
        print_plan_changes(drift)
        console.print("Run `knack-elt refresh-views` to update the view layer.")
    except MissingCatalogs:
        pass
    except Exception as e:
        logging.getLogger(__name__).warning(f"Could not check label drift: {e}")


@contextmanager
def exclusive_run(pipeline):
    """Allow one sync per pipeline at a time on this machine.

    Without it a second run sees the first one's package as a leftover and loads it
    again, or discards it. The operating system drops the lock when the process ends,
    however it ends, so a crash cannot leave the pipeline blocked.
    """
    path = Path(pipeline.pipelines_dir) / f".{pipeline.pipeline_name}.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as handle:
        try:
            if sys.platform == "win32":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            console.print(
                f"[bold red]Error:[/bold red] another sync of {pipeline.pipeline_name} is "
                f"already running. Nothing was changed."
            )
            raise typer.Exit(code=1) from None
        yield


def _warehouse_marker(pipeline) -> Path:
    """The file recording which warehouse this pipeline last loaded into.

    Beside dlt's own state, not in it: dlt resets that state when it is pointed at a new,
    empty destination.
    """
    return Path(pipeline.pipelines_dir) / f".{pipeline.pipeline_name}.warehouse"


def finish_pending_load(pipeline, warehouse: str, discard: bool = False) -> None:
    """Deal with whatever an earlier, failed run left behind.

    dlt's `run(data)` loads leftover packages and then returns without extracting
    `data`, so a single failed load would make the next sync exit 0 having synced
    nothing. They are loaded rather than dropped because they can hold record versions
    Knack no longer has.

    dlt keeps leftovers by pipeline name only, and would load one warehouse's data into
    another after a change of --db-path or --destination. `warehouse` is recorded on
    every run so that is refused instead.
    """
    marker = _warehouse_marker(pipeline)
    if pipeline.has_pending_data:
        if discard:
            pipeline.abort_packages()
            console.print("[bold yellow]Note:[/bold yellow] discarded an unfinished load.")
        else:
            # No marker: the leftovers are from a release that did not write one.
            owner = marker.read_text() if marker.exists() else None
            if owner is not None and owner != warehouse:
                console.print(
                    f"[bold red]Error:[/bold red] an earlier run into {owner} did not finish "
                    f"loading, and this run is for {warehouse}. Sync {owner} first, or "
                    f"re-run with --discard-pending to drop the unfinished load."
                )
                raise typer.Exit(code=1)
            console.print(
                "[bold yellow]Note:[/bold yellow] an earlier run did not finish loading. "
                "Completing it before this sync."
            )
            try:
                pipeline.run()
            except Exception:
                console.print(
                    "[bold red]Error:[/bold red] the unfinished load failed again, so nothing "
                    "new was synced. If it can never succeed, re-run with --discard-pending."
                )
                raise
    marker.write_text(warehouse)


def schema_catalog_rows(kn_app, app_id: str, exclude_fields=frozenset()):
    """Current human-readable labels for the stable physical object/field keys.

    `app_id` is how `warn_on_sibling_warehouse` tells whose warehouse a file is.
    """
    objects = [
        {"app_id": app_id, "object_id": obj.key, "object_name": obj.name, "table_name": obj.key}
        for obj in kn_app.objects
    ]
    fields = [
        {
            "object_id": obj.key,
            "object_name": obj.name,
            "field_key": field.key,
            "field_name": field.name,
            "column_name": field.key,
            "field_type": field.type,
            "default_value": declared_default(field),
        }
        for obj in kn_app.objects
        for field in obj.fields
        if field.key not in exclude_fields
    ]
    return objects, fields


def replace_catalog(pipeline, table_name: str, rows: list[dict], columns=None) -> None:
    """Make a catalog table hold exactly `rows`. dlt creates no load job for an empty
    list, so an app with nothing left in it needs an explicit truncate."""
    if rows:
        pipeline.run(rows, table_name=table_name, write_disposition="replace", columns=columns)
    elif table_name in pipeline.default_schema.tables:
        with pipeline.sql_client() as sql_client:
            sql_client.truncate_tables(table_name)


def version_callback(value: bool):
    """Display version and exit."""
    if value:
        console.print(f"knack-elt version {__version__}")
        raise typer.Exit()


@cli.callback()
def main(
    version: bool = typer.Option(
        False,
        "--version",
        "-v",
        callback=version_callback,
        is_eager=True,
        help="Show version and exit."
    )
):
    pass


@cli.command()
def run_pipeline(
    app_id: str = typer.Option(
        None,
        "--app-id",
        help="Knack application ID to extract data from. Defaults to $KNACK_APP_ID."
    ),
    api_key: str = typer.Option(
        None,
        "--api-key",
        help="Knack REST API key. Defaults to $KNACK_API_KEY.",
    ),
    destination: str = typer.Option(
        "local",
        "--destination",
        "-d",
        help="Where to load: 'local' (a DuckDB file, no account needed) or 'motherduck'.",
    ),
    db_path: Path = typer.Option(
        None,
        "--db-path",
        help="Local DuckDB file. Defaults to $XDG_DATA_HOME (or ~/.local/share)"
             "/knack-elt/knack_{stable_app_id}_data.duckdb.",
    ),
    refresh_metadata: bool = typer.Option(
        False,
        "--refresh-metadata",
        help="Re-fetch app metadata instead of using knack-sleuth's 24h on-disk cache.",
    ),
    name: str = typer.Option(
        None,
        "--name",
        help="Warehouse name override: pins the db file, dataset, pipeline and "
             "labels schema to knack_{name}_data / {name} / {name}_labels instead "
             "of deriving them from the app id. Defaults to $KNACK_WAREHOUSE_NAME. "
             "Once chosen, pass it on every run - mixing named and derived runs "
             "splits SCD2 history across two warehouses.",
    ),
    skip_unreadable: bool = typer.Option(
        False,
        "--skip-unreadable",
        help="Log and skip an object that returns HTTP 403 before yielding any row "
             "(no read permission on the API key) instead of aborting the run. Nothing "
             "else is swallowed: 401, 429, 5xx, timeouts and network errors all abort, "
             "as does a short batch. An object that fails partway "
             "through still aborts: a partial batch would retire live SCD2 rows.",
    ),
    discard_pending: bool = typer.Option(
        False,
        "--discard-pending",
        help="Drop a load that an earlier run could not finish, instead of completing it "
             "first. Record versions only that load captured are lost.",
    ),
    exclude_field: list[str] = typer.Option(
        None,
        "--exclude-field",
        help="Leave a field out of the sync, by key (field_12). Repeatable. Defaults to "
             "$KNACK_EXCLUDE_FIELDS, comma-separated. Use the same list on every run: "
             "a change adds a new version of the records it affects.",
    ),
):
    """Run the ELT pipeline for a Knack application."""
    final_app_id, final_name = resolve_options(app_id, destination, db_path, name)
    final_api_key = api_key or settings.knack_api_key
    if not final_api_key:
        fail("a Knack REST API key is required to read records. Provide it via --api-key or set KNACK_API_KEY.")

    kn_app = load_app_metadata(app_id=final_app_id, refresh=refresh_metadata).application
    excluded = resolve_excluded_fields(exclude_field, kn_app)

    # App slugs are editable display metadata. All physical identities derive from
    # the immutable application id so a URL rename cannot split SCD2 history.
    warehouse = resolve_destination(final_app_id, destination, db_path, name=final_name)

    if warehouse.db_path is not None:
        local_db_path = warehouse.db_path
        local_db_path.parent.mkdir(parents=True, exist_ok=True)
        legacy_path = legacy_db_path(kn_app.slug, local_db_path.parent)
        if legacy_path != local_db_path and legacy_path.exists():
            console.print(
                f"[bold yellow]Note:[/bold yellow] a slug-named warehouse from an earlier "
                f"release is still at {legacy_path}. Physical names now derive from the "
                f"immutable app id, so this run starts a fresh history at {local_db_path} "
                f"and leaves the old file untouched."
            )
        sibling = warn_on_sibling_warehouse(final_app_id, final_name, local_db_path.parent)
        if sibling:
            console.print(f"[bold yellow]Note:[/bold yellow] {sibling}")

    summary = Table(show_header=False, box=None)
    summary.add_column(style="bold")
    summary.add_column(style="cyan bold")
    summary.add_row("App", f"{kn_app.name} ({final_app_id})")
    summary.add_row("Slug", kn_app.slug)
    summary.add_row("Stable ID", warehouse.identifier)
    summary.add_row("Objects", str(len(kn_app.objects)))
    summary.add_row("Destination", warehouse.label)
    summary.add_row("Dataset", warehouse.identifier)
    summary.add_row("dlt pipeline", warehouse.pipeline_name)
    if excluded:
        summary.add_row("Excluded", ", ".join(sorted(excluded)))
    console.print(summary)

    dlt.config["load.workers"] = 3
    dlt.config["truncate_staging_dataset"] = True

    knack_dlt_pipeline = warehouse.pipeline()
    with exclusive_run(knack_dlt_pipeline):
        finish_pending_load(knack_dlt_pipeline, warehouse.label, discard=discard_pending)

        client = create_rest_client(app_id=final_app_id, api_key=final_api_key)
        extraction_status = {}
        load_info = knack_dlt_pipeline.run(
            build_knack_resources(
                kn_app,
                client,
                skip_unreadable=skip_unreadable,
                extraction_status=extraction_status,
                exclude_fields=excluded,
            )
        )
        data_trace = knack_dlt_pipeline.last_trace

        reconcile_scd2_tables(knack_dlt_pipeline, kn_app, extraction_status)

        console.print(load_info)
        console.print(f"Elapsed: {(load_info.finished_at - load_info.started_at).in_words()}")

        # Physical tables/columns use immutable keys. Keep the current labels beside
        # them so analysts can discover the schema without making labels identifiers.
        object_catalog, field_catalog = schema_catalog_rows(kn_app, final_app_id, excluded)
        replace_catalog(knack_dlt_pipeline, OBJECT_CATALOG, object_catalog)
        replace_catalog(
            knack_dlt_pipeline, FIELD_CATALOG, field_catalog,
            # Typed, so the column exists even in an app where no field declares a default.
            columns={"default_value": {"data_type": "bool"}},
        )

        # Keep the data run's own bookkeeping alongside the data. Capture the trace
        # before loading these bookkeeping rows so `_trace` describes the actual sync.
        #
        # Dispositions are stated rather than inherited, because the two differ. A
        # load_info row is one row per sync and is the audit trail you query for when the
        # warehouse last moved, so it appends. A trace normalizes into 19 tables, several
        # of which grow per run - `_trace__steps__step_info__load_packages__tables__columns`
        # is one row per column per table per sync - so keeping every historical trace
        # costs more than it is worth. Only the last run's detail is kept.
        knack_dlt_pipeline.run([load_info], table_name="_load_info", write_disposition="append")
        knack_dlt_pipeline.run([data_trace], table_name="_trace", write_disposition="replace")

        # Detected, not prevented. A label edit in the Knack builder must never move a
        # warehouse name on its own - a dashboard should break when someone chose it to,
        # not because a form was edited on a Tuesday. This can never change the exit
        # code: a successful load that cannot be described is still a successful load.
        _report_label_drift(knack_dlt_pipeline)


@cli.command()
def refresh_views(
    app_id: str = typer.Option(
        None,
        "--app-id",
        help="Knack application ID. Defaults to $KNACK_APP_ID.",
    ),
    destination: str = typer.Option(
        "local",
        "--destination",
        "-d",
        help="Where the warehouse lives: 'local' or 'motherduck'.",
    ),
    db_path: Path = typer.Option(
        None,
        "--db-path",
        help="Local DuckDB file. Same default as run-pipeline.",
    ),
    name: str = typer.Option(
        None,
        "--name",
        help="Warehouse name override: pins the db file, dataset, pipeline and "
             "labels schema to knack_{name}_data / {name} / {name}_labels instead "
             "of deriving them from the app id. Defaults to $KNACK_WAREHOUSE_NAME. "
             "Once chosen, pass it on every run - mixing named and derived runs "
             "splits SCD2 history across two warehouses.",
    ),
    yes: bool = typer.Option(
        False,
        "--yes",
        help="Apply without confirming. Required for non-interactive use.",
    ),
):
    """Rebuild the label views to match the labels from the last sync.

    Reads the catalogs already in the warehouse - no Knack API key, no network. The
    views reflect labels as of the last sync, not as of right now.
    """
    final_app_id, final_name = resolve_options(app_id, destination, db_path, name)
    warehouse = resolve_destination(final_app_id, destination, db_path, name=final_name)

    # Connecting would create the file, leaving an empty warehouse at a mistyped path.
    if warehouse.db_path is not None and not warehouse.db_path.exists():
        fail(
            f"no warehouse at {warehouse.db_path}. Run `knack-elt run-pipeline` first, "
            f"or check --db-path and --name."
        )

    pipeline = warehouse.pipeline()

    try:
        plan = plan_label_views(pipeline)
    except (MissingCatalogs, LabelNameCollision) as e:
        console.print(f"[bold red]Error:[/bold red] {e}")
        raise typer.Exit(code=1) from e

    console.print(f"Plan for {plan.labels_schema} ({warehouse.label}):")
    print_plan_changes(plan)
    for object_key, reason in plan.skipped:
        console.print(f"  ! {object_key} skipped, {reason}")

    if plan.is_empty():
        console.print("Already up to date.")
        return

    if plan.renamed:
        console.print(
            f"\n[bold yellow]{len(plan.renamed)} renames will break queries "
            f"using the old names.[/bold yellow]"
        )

    # A plan that drops every view and creates none needs a human even under --yes:
    # it is what a mistyped --db-path, a never-synced warehouse (caught above by
    # MissingCatalogs), or a genuinely emptied app all look like.
    needs_confirmation = not yes or plan.drops_everything()
    if needs_confirmation:
        if plan.drops_everything():
            console.print(
                "[bold red]This plan drops every view and creates none.[/bold red] "
                "That always requires interactive confirmation, even with --yes."
            )
        if not _stdin_is_tty():
            # "Re-run with --yes" is only true advice when --yes was not already
            # given - a drops-everything plan refuses no matter how many times
            # --yes is passed, and telling the operator to retry it would be a lie
            # in exactly the path this guard exists to catch.
            hint = "" if yes else " Re-run with --yes if this is intended."
            console.print(
                f"[bold red]Refusing to apply without a terminal to confirm at.[/bold red]"
                f"{hint}"
            )
            raise typer.Exit(code=1)
        if not typer.confirm("Apply?"):
            raise typer.Exit(code=1)

    try:
        created = apply_label_views(pipeline, plan)
    except Exception as e:
        console.print(f"[bold red]Error:[/bold red] {e}")
        raise typer.Exit(code=1) from e
    console.print(f"Rebuilt {created} views in {plan.labels_schema}")


if __name__ == "__main__":
    cli()
