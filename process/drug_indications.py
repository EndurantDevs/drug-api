import asyncio
import datetime
import hashlib
import re
from collections import defaultdict

import asyncpg

from db.config import load_clinical_database_settings, resolve_db_schema
from db.connection import init_db
from db.models import DrugConditionEvidence, Label, Product, db
from process.control_lifecycle import mark_control_run
from process.ext.utils import make_class, print_time_info, push_objects
from process.live_progress import enqueue_live_progress
from process.result_publication_authority import (
    DEPENDENCY_RELATIONS,
    dependency_entry,
    indication_dependencies,
    local_indication_dependencies,
    publish_local_result_generation,
    schema_name,
)

NLM_ATTRIBUTION = (
    "This product uses publicly available data from the U.S. National Library of Medicine (NLM), "
    "National Institutes of Health, Department of Health and Human Services; NLM is not responsible "
    "for the product and does not endorse or recommend this or any other product."
)


DRUG_INDICATIONS_BATCH_SIZE = 1000
DRUG_INDICATIONS_MIN_ROWS = 100
DRUG_INDICATIONS_TEST_LIMIT = 5000


def _schema():
    return resolve_db_schema()


def _import_date(raw=None):
    if raw:
        cleaned = "".join(ch for ch in str(raw) if ch.isalnum())
        if cleaned:
            return cleaned[:32]
    return datetime.datetime.utcnow().strftime("%Y%m%d")


def _clinical_schema():
    return load_clinical_database_settings().schema


def _clinical_connection_kwargs():
    return load_clinical_database_settings().connection_kwargs()


def _text_excerpt(text, needle):
    clean = re.sub(r"\s+", " ", str(text or "")).strip()
    if not clean:
        return ""
    idx = clean.lower().find(needle.lower())
    if idx < 0:
        return clean[:500]
    start = max(0, idx - 180)
    end = min(len(clean), idx + len(needle) + 320)
    return clean[start:end]


def _hash_id(*parts):
    payload = "|".join(str(part or "") for part in parts)
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def _label_ndcs(label):
    product_ndcs = list(getattr(label, "product_ndc", None) or [])
    package_ndcs = list(getattr(label, "package_ndc", None) or [])
    return product_ndcs, package_ndcs


def _rxnorm_ids_for_label(product_ndc, rxnorm_by_product):
    rxnorm_ids = set()
    for ndc in product_ndc:
        rxnorm_ids.update(rxnorm_by_product.get(ndc) or [])
    return sorted(rxnorm_ids)


def _normalize_term(term):
    return re.sub(r"\s+", " ", str(term or "").strip().lower())


def _is_term_match(text_lower, term):
    normalized = _normalize_term(term)
    if len(normalized) < 4:
        return False
    return re.search(rf"(?<![a-z0-9]){re.escape(normalized)}(?![a-z0-9])", text_lower) is not None


async def _read_clinical_rows(connection, schema):
    """Read one stable snapshot; the role needs UPDATE, DELETE, or TRUNCATE lock privilege."""

    async with connection.transaction():
        relation_names = DEPENDENCY_RELATIONS["clinical-reference"]
        quoted_relations = ", ".join(f'"{schema}"."{name}"' for name in relation_names)
        await connection.execute(f"LOCK TABLE {quoted_relations} IN SHARE MODE")
        identity_rows = await connection.fetch(
            "SELECT relation_name, "
            "to_regclass(format('%I.%I', CAST($1 AS text), relation_name))::oid::bigint AS oid "
            "FROM unnest($2::text[]) WITH ORDINALITY AS relations(relation_name, ordinal) ORDER BY ordinal",
            schema,
            list(relation_names),
        )
        clinical_dependency = dependency_entry(
            "clinical-reference",
            tuple((identity_row["relation_name"], identity_row["oid"]) for identity_row in identity_rows),
        )
        relationship_rows = await connection.fetch(
            f"""
            SELECT r.from_code AS rxcui, r.to_system AS condition_system, r.to_code AS condition_code,
                   r.relationship AS relationship,
                   COALESCE(r.source_attribution, c.source_attribution) AS source_attribution
              FROM "{schema}"."code_relationship" r
              JOIN "{schema}"."code_catalog" c ON c.code_system = r.to_system
               AND c.code = r.to_code AND c.code_type = 'condition'
             WHERE r.from_system = 'RXNORM' AND r.relationship IN ('may_treat', 'may_prevent')
            """
        )
        term_rows = await connection.fetch(
            f"""
            SELECT code_system AS condition_system, code AS condition_code,
                   display_name AS term, 'preferred' AS term_type
              FROM "{schema}"."code_catalog"
             WHERE code_type = 'condition' AND COALESCE(display_name, '') <> ''
            UNION ALL
            SELECT code_system AS condition_system, code AS condition_code, synonym AS term, term_type
              FROM "{schema}"."code_synonym" WHERE COALESCE(synonym, '') <> ''
            """
        )
    return relationship_rows, term_rows, clinical_dependency


async def _fetch_clinical_rows(test_mode=False, *, allow_empty=False):
    schema = schema_name(_clinical_schema())
    try:
        connection = await asyncpg.connect(**_clinical_connection_kwargs())
        try:
            return await _read_clinical_rows(connection, schema)
        finally:
            await connection.close()
    except Exception as exc:
        if test_mode or allow_empty:
            print(f"Clinical terminology lookup skipped: {exc}")
            return [], [], None
        raise RuntimeError(f"Clinical terminology lookup failed: {exc}") from exc


async def _load_official_condition_context(test_mode=False, *, allow_empty=False):
    if allow_empty:
        relationship_rows, term_rows, clinical_dependency = await _fetch_clinical_rows(
            test_mode=test_mode, allow_empty=True
        )
    else:
        relationship_rows, term_rows, clinical_dependency = await _fetch_clinical_rows(test_mode=test_mode)
    terms_by_condition = defaultdict(list)
    for row in term_rows:
        term = _normalize_term(row["term"])
        if term:
            terms_by_condition[(row["condition_system"], row["condition_code"])].append(
                {"term": term, "term_type": row["term_type"]}
            )

    relationships_by_rxnorm = defaultdict(list)
    for row in relationship_rows:
        key = (row["condition_system"], row["condition_code"])
        relationships_by_rxnorm[str(row["rxcui"])].append(
            {
                "condition_system": row["condition_system"],
                "condition_code": row["condition_code"],
                "relationship": row["relationship"],
                "source_attribution": row["source_attribution"] or NLM_ATTRIBUTION,
                "terms": terms_by_condition.get(key, []),
            }
        )
    return relationships_by_rxnorm, clinical_dependency


def _official_matches(label, rxnorm_by_product, relationships_by_rxnorm):
    text = getattr(label, "indications_and_usage", None) or ""
    text_lower = re.sub(r"\s+", " ", text.lower())
    product_ndc, package_ndc = _label_ndcs(label)
    rxnorm_ids = _rxnorm_ids_for_label(product_ndc, rxnorm_by_product)
    now = datetime.datetime.utcnow()
    emitted_keys_set = set()
    for rxcui in rxnorm_ids:
        for condition_context in relationships_by_rxnorm.get(str(rxcui), []):
            base_key = (rxcui, condition_context["condition_system"], condition_context["condition_code"])
            if base_key not in emitted_keys_set:
                emitted_keys_set.add(base_key)
                evidence_id = _hash_id(getattr(label, "set_id", None), getattr(label, "id", None), *base_key)
                yield {
                    "evidence_id": evidence_id,
                    "set_id": getattr(label, "set_id", None),
                    "label_id": getattr(label, "id", None),
                    "product_ndc": product_ndc,
                    "package_ndc": package_ndc,
                    "rxnorm_ids": rxnorm_ids,
                    "condition_system": condition_context["condition_system"],
                    "condition_code": condition_context["condition_code"],
                    "evidence_text": f"RxNorm {rxcui} {condition_context['relationship']} {condition_context['condition_system']}:{condition_context['condition_code']} via clinical terminology relationship.",
                    "evidence_source": "clinical_rxnorm_relationship",
                    "confidence": 0.85,
                    "source_attribution": condition_context["source_attribution"],
                    "imported_at": now,
                }
            for term in condition_context["terms"]:
                matched_term = term["term"]
                if not _is_term_match(text_lower, matched_term):
                    continue
                term_key = (*base_key, matched_term)
                if term_key in emitted_keys_set:
                    continue
                emitted_keys_set.add(term_key)
                evidence_id = _hash_id(getattr(label, "set_id", None), getattr(label, "id", None), *term_key)
                yield {
                    "evidence_id": evidence_id,
                    "set_id": getattr(label, "set_id", None),
                    "label_id": getattr(label, "id", None),
                    "product_ndc": product_ndc,
                    "package_ndc": package_ndc,
                    "rxnorm_ids": rxnorm_ids,
                    "condition_system": condition_context["condition_system"],
                    "condition_code": condition_context["condition_code"],
                    "evidence_text": _text_excerpt(text, matched_term),
                    "evidence_source": "clinical_synonym_label_match",
                    "confidence": 0.9 if term["term_type"] == "preferred" else 0.8,
                    "source_attribution": condition_context["source_attribution"],
                    "imported_at": now,
                }


async def _create_indexes(schema, evidence_cls, import_date):
    await db.status(
        f"CREATE UNIQUE INDEX idx_drug_condition_evidence_id_{import_date} "
        f"ON {schema}.{evidence_cls.__tablename__} (evidence_id);"
    )
    await db.status(
        f"CREATE INDEX idx_drug_condition_evidence_set_id_{import_date} "
        f"ON {schema}.{evidence_cls.__tablename__} (set_id);"
    )
    await db.status(
        f"CREATE INDEX idx_drug_condition_evidence_condition_{import_date} "
        f"ON {schema}.{evidence_cls.__tablename__} (condition_system, condition_code);"
    )
    await db.status(
        f"CREATE INDEX idx_drug_condition_evidence_product_ndc_{import_date} "
        f"ON {schema}.{evidence_cls.__tablename__} USING GIN(product_ndc);"
    )
    await db.status(
        f"CREATE INDEX idx_drug_condition_evidence_rxnorm_{import_date} "
        f"ON {schema}.{evidence_cls.__tablename__} USING GIN(rxnorm_ids);"
    )


async def _publish(schema, import_date, consumed_dependencies):
    await db.status(f"DROP TABLE IF EXISTS {schema}.drug_condition_evidence;")
    await db.status(
        f"ALTER TABLE IF EXISTS {schema}.drug_condition_evidence_{import_date} RENAME TO drug_condition_evidence;"
    )

    for prefix in [
        "idx_drug_condition_evidence_id",
        "idx_drug_condition_evidence_set_id",
        "idx_drug_condition_evidence_condition",
        "idx_drug_condition_evidence_product_ndc",
        "idx_drug_condition_evidence_rxnorm",
    ]:
        await db.status(f"ALTER INDEX IF EXISTS {schema}.{prefix}_{import_date} RENAME TO {prefix};")
    await publish_local_result_generation(
        db,
        importer_id="drug-indications",
        schema=schema,
        consumed_dependencies=consumed_dependencies,
    )


async def _build_evidence_stage(
    evidence_cls, schema, import_date, batch_size, test_limit, test_mode, run_id, *, allow_empty=False
):
    async with db.transaction():
        label_dependency, ndc_dependency = await local_indication_dependencies(db, schema)
        if allow_empty:
            relationships_by_rxnorm, clinical_dependency = await _load_official_condition_context(
                test_mode=test_mode, allow_empty=True
            )
        else:
            relationships_by_rxnorm, clinical_dependency = await _load_official_condition_context(test_mode=test_mode)
        consumed_dependencies = (
            indication_dependencies(label_dependency, ndc_dependency, clinical_dependency)
            if clinical_dependency is not None
            else None
        )
        should_publish_stage = _should_publish_stage(test_mode)
        if should_publish_stage and consumed_dependencies is None:
            raise RuntimeError("Clinical reference identity is unavailable for publication")
        rxnorm_ids_by_product = await _rxnorm_ids_by_product()
        scanned, matched = await _scan_condition_evidence(
            evidence_cls,
            rxnorm_ids_by_product,
            relationships_by_rxnorm,
            batch_size,
            test_limit,
            test_mode,
            run_id,
        )
        await _create_indexes(schema, evidence_cls, import_date)
        evidence_count = await db.select(db.func.count(evidence_cls.evidence_id)).scalar()
        min_rows = 0 if test_mode else DRUG_INDICATIONS_MIN_ROWS
        if evidence_count < min_rows and not allow_empty:
            raise RuntimeError(f"Drug indication stage has {evidence_count} rows, below minimum {min_rows}.")
        if should_publish_stage:
            await _publish(schema, import_date, consumed_dependencies)
    return scanned, matched, evidence_count, consumed_dependencies, should_publish_stage


async def import_drug_indications(
    test_mode=False,
    import_id=None,
    run_id=None,
    *,
    batch_size=DRUG_INDICATIONS_BATCH_SIZE,
    test_limit=DRUG_INDICATIONS_TEST_LIMIT,
    allow_empty=False,
    publish_test_mode=False,
):
    """Build and optionally publish drug-condition evidence from labels."""
    if batch_size <= 0 or test_limit <= 0:
        raise ValueError("Drug indications batch size and test limit must be positive")
    _should_publish_stage(bool(test_mode), publish_test_mode=bool(publish_test_mode))
    start = datetime.datetime.now()
    import_date = _import_date(import_id)
    schema = _schema()
    await mark_control_run(
        run_id,
        status="running",
        phase_detail="drug indications scanning labels",
        progress_message="scanning labels",
        progress={
            "unit": "labels",
            "done": 0,
            "total": test_limit if test_mode else None,
            "pct": 0,
            "message": "scanning labels",
        },
    )

    await db.status(f"CREATE SCHEMA IF NOT EXISTS {schema};")
    evidence_cls = make_class(DrugConditionEvidence, import_date)
    await db.status(f"DROP TABLE IF EXISTS {schema}.{evidence_cls.__tablename__};")
    await db.create_table(evidence_cls.__table__)
    scanned, matched, evidence_count, consumed_dependencies, should_publish_stage = await _build_evidence_stage(
        evidence_cls, schema, import_date, batch_size, test_limit, test_mode, run_id, allow_empty=bool(allow_empty)
    )

    result_dict = {
        "import_id": import_date,
        "stage_table": evidence_cls.__tablename__,
        "published": should_publish_stage,
        "labels_scanned": scanned,
        "condition_evidence_rows": evidence_count,
        "matched_labels": matched,
        "test_mode": bool(test_mode),
    }
    print(f"Drug indications import done: {result_dict}")
    print_time_info(start)
    return result_dict


async def _rxnorm_ids_by_product() -> dict[str, list[str]]:
    rxnorm_ids_by_product: dict[str, list[str]] = {}
    async with db.transaction():
        async for product in Product.query.iterate():
            if getattr(product, "product_ndc", None):
                rxnorm_ids_by_product[product.product_ndc] = list(getattr(product, "rxnorm_ids", None) or [])
    return rxnorm_ids_by_product


async def _scan_condition_evidence(
    evidence_cls,
    rxnorm_ids_by_product: dict[str, list[str]],
    relationships_by_rxnorm,
    batch_size: int,
    test_limit: int,
    test_mode: bool,
    run_id,
) -> tuple[int, int]:
    evidence_rows = []
    scanned = 0
    matched = 0
    async with db.transaction():
        async for label in Label.query.iterate():
            scanned += 1
            for evidence_row in _official_matches(label, rxnorm_ids_by_product, relationships_by_rxnorm):
                evidence_rows.append(evidence_row)
                matched += 1
            if len(evidence_rows) >= batch_size:
                await push_objects(evidence_rows, evidence_cls)
                evidence_rows = []
                _enqueue_scan_progress(run_id, scanned, matched, test_limit, test_mode)
            if test_mode and scanned >= test_limit:
                break

    await push_objects(evidence_rows, evidence_cls)
    return scanned, matched


def _enqueue_scan_progress(run_id, scanned: int, matched: int, test_limit: int, test_mode: bool) -> None:
    enqueue_live_progress(
        run_id=run_id,
        importer="drug-indications",
        status="running",
        phase="drug indications scanning labels",
        unit="labels",
        done=scanned,
        total=test_limit if test_mode else None,
        message=f"scanned {scanned} labels; matched {matched}",
    )


def _should_publish_stage(test_mode: bool, *, publish_test_mode: bool = False) -> bool:
    if test_mode and publish_test_mode:
        raise ValueError("Truncated drug-indications test runs cannot publish to live tables")
    return not test_mode


async def main(
    test_mode=False,
    import_id=None,
    *,
    batch_size=DRUG_INDICATIONS_BATCH_SIZE,
    test_limit=DRUG_INDICATIONS_TEST_LIMIT,
    allow_empty=False,
):
    """Run the drug-indications importer as a standalone async entrypoint."""
    loop = asyncio.get_event_loop()
    await init_db(db, loop)
    try:
        return await import_drug_indications(
            test_mode=test_mode,
            import_id=import_id,
            batch_size=batch_size,
            test_limit=test_limit,
            allow_empty=allow_empty,
        )
    finally:
        await db.disconnect()
