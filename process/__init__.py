import asyncio

import click
import msgpack
import uvloop

from db.config import (
    resolve_label_job_timeout_seconds,
    resolve_label_queue_name,
    resolve_ndc_job_timeout_seconds,
    resolve_ndc_queue_name,
)
from db.connection import init_db
from db.models import db
from process.control_lifecycle import control_single_job_start
from process.drug_indications import (
    DRUG_INDICATIONS_TEST_LIMIT,
)
from process.drug_indications import import_drug_indications as import_drug_indications
from process.drug_indications import main as initiate_drug_indications_import
from process.label import (
    download_label_content,
    init_label_file,
    label_shutdown,
    label_startup,
    process_label_results,
    reconcile_label_run,
)
from process.label import main as initiate_label_import
from process.ndc_product import init_file, shutdown, startup
from process.ndc_product import main as initiate_product_import
from process.redis_config import redis_settings

uvloop.install()

NDC_QUEUE_NAME = resolve_ndc_queue_name()
LABEL_QUEUE_NAME = resolve_label_queue_name()
DRUG_INDICATIONS_JOB_TIMEOUT_SECONDS = 86400


class NDC:
    functions = [init_file, control_single_job_start]
    max_jobs = 1
    retry_jobs = False
    job_timeout = resolve_ndc_job_timeout_seconds()
    on_startup = startup
    on_shutdown = shutdown
    queue_name = NDC_QUEUE_NAME
    redis_settings = redis_settings()
    job_serializer = msgpack.packb
    job_deserializer = lambda b: msgpack.unpackb(b, raw=False)


class Labeling:
    functions = [download_label_content, process_label_results, init_label_file, control_single_job_start]
    max_jobs = 1
    retry_jobs = False
    keep_result = 0
    job_timeout = resolve_label_job_timeout_seconds()
    on_startup = label_startup
    on_shutdown = label_shutdown
    queue_name = LABEL_QUEUE_NAME
    queue_read_limit = 10
    redis_settings = redis_settings()
    job_serializer = msgpack.packb
    job_deserializer = lambda b: msgpack.unpackb(b, raw=False)


class DrugIndications:
    functions = [control_single_job_start]
    on_startup = lambda ctx: init_db(db, asyncio.get_event_loop())
    on_shutdown = lambda ctx: db.disconnect()
    queue_name = "arq:queue:drug-api-import-indications"
    job_timeout = DRUG_INDICATIONS_JOB_TIMEOUT_SECONDS
    redis_settings = redis_settings()
    job_serializer = msgpack.packb
    job_deserializer = lambda b: msgpack.unpackb(b, raw=False)


@click.group()
def process_group():
    """
    Initiate run of importers
    """


@click.command(help="Run NDC Import")
@click.option("--test", is_flag=True, help="Process a bounded sample of the first NDC partition without publishing.")
@click.option(
    "--max-records", type=click.IntRange(min=1), default=None, help="Maximum source records to parse in test mode."
)
def ndc(test=False, max_records=None):
    """Run the NDC product/package importer."""
    if test or max_records is not None:
        asyncio.run(initiate_product_import(test_mode=test, max_records=max_records))
        return
    asyncio.run(initiate_product_import())


@click.command(help="Run Labeling Data Import")
@click.option("--reconcile-run", help="Reconcile one managed Label attempt and report its retained stage.")
@click.option("--test", is_flag=True, help="Process a bounded sample of the first label partition without publishing.")
@click.option(
    "--max-records", type=click.IntRange(min=1), default=None, help="Maximum source records to parse in test mode."
)
def label(reconcile_run=None, test=False, max_records=None):
    """Run the SPL labeling importer."""
    if reconcile_run is None:
        if test or max_records is not None:
            asyncio.run(initiate_label_import(test_mode=test, max_records=max_records))
            return
        asyncio.run(initiate_label_import())
        return
    if not reconcile_run.strip():
        raise click.BadParameter("must be a nonblank managed run ID", param_hint="--reconcile-run")
    asyncio.run(reconcile_label_run(reconcile_run))


@click.command(help="Run drug-condition indication mapping import")
@click.option("--test", is_flag=True, help="Process a small label sample for a quick smoke run.")
@click.option("--import-id", help="Override import id/date suffix for table names.")
@click.option(
    "--test-limit",
    type=int,
    default=DRUG_INDICATIONS_TEST_LIMIT,
    show_default=True,
    help="Maximum labels to scan in test mode.",
)
@click.option(
    "--allow-empty",
    is_flag=True,
    default=False,
    help="Allow an empty staged evidence table without failing minimum row validation.",
)
def drug_indications(test, import_id, test_limit, allow_empty):
    """Run the drug-condition indication mapping importer."""
    asyncio.run(
        initiate_drug_indications_import(
            test_mode=test,
            import_id=import_id,
            test_limit=test_limit,
            allow_empty=allow_empty,
        )
    )


process_group.add_command(ndc)
process_group.add_command(label)
process_group.add_command(drug_indications, name="drug-indications")
