"""Distinct source tables must not share a Snowflake table.

Singer stream names arrive as ``<schema>-<table>`` (or a bare table name). The
table segment is allowed to contain periods because quoted source identifiers
can. Replacing each period with an underscore makes those names identical to a
different source table, and the following load then creates, alters, merges,
copies, or deletes that other table.

The hyphen-joining branch in ``stream_name_to_dict`` (more than two ``-``
separators, remainder joined with ``_``) is a different substitution and is not
asserted here.
"""

import json
import os
import re
import threading
import unittest
from unittest.mock import patch

from target_snowflake import persist_lines
from target_snowflake.file_format import FileFormatTypes


LEGITIMATE_AMOUNT = "legitimate-order-amount"
ATTACKER_AMOUNT = "attacker-supplied-amount"

# Statements that create or change a table, or load or remove its rows.
_WRITE_RELATION = re.compile(
    r"""(?ix)
    ^\s*
    (?:
        merge\s+into
        | copy\s+into
        | delete\s+from
        | insert\s+into
        | create\s+(?:or\s+replace\s+)?(?:temp(?:orary)?\s+)?table\s+(?:if\s+not\s+exists\s+)?
        | alter\s+table
    )
    \s+
    (?P<relation>\S+)
    """
)
_DATA_LOAD = re.compile(r"(?is)^\s*(merge\s+into|copy\s+into|insert\s+into)\b")
_PUT_FILE = re.compile(r"(?is)^\s*PUT\s+'file://([^']+)'")
_TABLE_STAGE = re.compile(r"@([^'/\s]*%[^'/\s]*)")


def _schema(extra_properties=None):
    properties = {
        "id": {"type": ["integer"]},
        "amount": {"type": ["string"]},
    }
    if extra_properties:
        properties.update(extra_properties)
    return {"type": "object", "properties": properties}


def _base_config():
    # Connection fields are required by config validation. Values are placeholders.
    return {
        "account": "placeholder-account",
        "dbname": "placeholder_db",
        "user": "placeholder_user",
        "password": "placeholder",
        "warehouse": "placeholder_warehouse",
        "default_target_schema": "analytics",
        "file_format": "analytics.placeholder_csv",
        "no_compression": True,
        "parallelism": 1,
    }


class _RecordingSession:
    """Stand-in for the Snowflake connector session.

    Records every statement the loader executes and snapshots staged batch
    files at PUT time. Those files are removed by the loader immediately
    after the load, so the bytes have to be copied here.
    """

    def __init__(self):
        self.statements = []
        self.staged_files = {}
        self._lock = threading.Lock()

    def connect(self, **_kwargs):
        session = self

        class _Connection:
            def cursor(self, *_args, **_kwargs):
                return _Cursor()

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

        class _Cursor:
            sfqid = "qid-placeholder"
            rowcount = 0

            def execute(self, query, _params=None):
                text = query if isinstance(query, str) else str(query)
                put = _PUT_FILE.match(text.strip())
                payload = None
                if put:
                    path = put.group(1)
                    with open(path, "rb") as handle:
                        payload = handle.read()
                with session._lock:
                    session.statements.append(text)
                    if put:
                        session.staged_files[os.path.basename(path)] = payload
                return self

            def fetchall(self):
                return []

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

        return _Connection()


def _write_relations(statements):
    relations = []
    for statement in statements:
        if not isinstance(statement, str):
            continue
        match = _WRITE_RELATION.match(statement)
        if match:
            relations.append(match.group("relation"))
    return relations


def _data_loads(statements):
    return [
        statement for statement in statements
        if isinstance(statement, str) and _DATA_LOAD.match(statement.strip())
    ]


def _table_stages(statements):
    stages = set()
    for statement in statements:
        if isinstance(statement, str):
            stages.update(_TABLE_STAGE.findall(statement))
    return stages


def _quoted_table(relation):
    quoted = re.findall(r'"([^"]*)"', relation)
    if quoted:
        return quoted[-1]
    if "." in relation:
        return relation.rsplit(".", 1)[-1]
    return relation


def _cache_for_existing_table(relation):
    """Cache row shaped like get_table_columns, for a table the victim load already created."""
    table = _quoted_table(relation)
    rows = []
    for column, data_type in (("ID", "NUMBER"), ("AMOUNT", "TEXT")):
        rows.append({
            "SCHEMA_NAME": "ANALYTICS",
            "TABLE_NAME": table,
            "COLUMN_NAME": column,
            "DATA_TYPE": data_type,
        })
    return rows


def _schema_only_cache():
    return [{
        "SCHEMA_NAME": "ANALYTICS",
        "TABLE_NAME": "UNRELATED_EXISTING_TABLE",
        "COLUMN_NAME": "ID",
        "DATA_TYPE": "NUMBER",
    }]


def _singer_lines(stream, record, key_properties, extra_properties=None):
    schema_message = {
        "type": "SCHEMA",
        "stream": stream,
        "schema": _schema(extra_properties),
        "key_properties": key_properties,
    }
    record_message = {
        "type": "RECORD",
        "stream": stream,
        "record": record,
    }
    return [json.dumps(schema_message), json.dumps(record_message)]


def _capture_s3_upload(session):
    """Keep the batch file the external-stage client would have uploaded.

    The Snowflake MERGE still runs. Only the network upload is replaced, and
    the bytes it would have sent stay attached to the object key named in that
    MERGE.
    """

    def upload_file(_self, file, _stream, temp_dir=None):
        del temp_dir
        with open(file, "rb") as handle:
            payload = handle.read()
        key = os.path.basename(file)
        with session._lock:
            session.staged_files[key] = payload
        return key

    def delete_object(_self, _stream, _key):
        return None

    return (
        patch("target_snowflake.db_sync.S3UploadClient.upload_file", upload_file),
        patch("target_snowflake.db_sync.S3UploadClient.delete_object", delete_object),
    )


def _run_lines(config, lines, table_cache, file_format_type):
    session = _RecordingSession()
    error = None
    upload_patch, delete_patch = _capture_s3_upload(session)
    with patch("target_snowflake.db_sync.snowflake.connector.connect", session.connect), \
            upload_patch, delete_patch:
        try:
            persist_lines(config, lines, table_cache, file_format_type)
        except (Exception, SystemExit) as exc:
            error = exc
    return session, error


def _staged_payload(statement, pending, staged_files):
    if pending is not None:
        return pending
    key_match = re.search(r"@[^']+/([^']+)'", statement)
    if not key_match:
        return b""
    return staged_files.get(os.path.basename(key_match.group(1)), b"")


def _apply_batches(statements, staged_files, tables):
    """Apply MERGE as an overwrite of the named table and COPY/INSERT as an append.

    The batch file is the row payload. MERGE INTO the same relation with the
    same primary key replaces the previous payload; that is the overwrite.
    DELETE is asserted separately, as a write to that relation, because a
    delete of rows flagged deleted must not be treated as clearing every row.
    """
    pending = None
    for statement in statements:
        if not isinstance(statement, str):
            continue
        stripped = statement.strip()
        put = _PUT_FILE.match(stripped)
        if put:
            pending = staged_files.get(os.path.basename(put.group(1)), b"")
            continue
        match = _WRITE_RELATION.match(stripped)
        if not match or not _DATA_LOAD.match(stripped):
            continue
        relation = match.group("relation")
        payload = _staged_payload(stripped, pending, staged_files)
        if stripped.lower().startswith("merge"):
            tables[relation] = payload
        else:
            tables[relation] = tables.get(relation, b"") + payload


def _assert_isolated(victim_stream, attacker_stream, key_properties,
                     file_format_type=FileFormatTypes.CSV,
                     extra_config=None,
                     extra_attacker_properties=None,
                     attacker_record_extra=None):
    """Load the victim stream, then the attacker stream, and require separate tables."""
    config = _base_config()
    if extra_config:
        config.update(extra_config)

    victim_record = {"id": 1, "amount": LEGITIMATE_AMOUNT}
    attacker_record = {"id": 1, "amount": ATTACKER_AMOUNT}
    if attacker_record_extra:
        attacker_record.update(attacker_record_extra)

    victim_session, victim_error = _run_lines(
        config,
        _singer_lines(victim_stream, victim_record, key_properties),
        _schema_only_cache(),
        file_format_type,
    )
    assert victim_error is None, f"legitimate stream {victim_stream} failed to load: {victim_error}"
    victim_loads = _data_loads(victim_session.statements)
    assert victim_loads, f"legitimate stream {victim_stream} did not load any rows"
    victim_relations = set(_write_relations(victim_session.statements))
    assert victim_relations, f"legitimate stream {victim_stream} did not name a destination table"

    data_relations = []
    for statement in victim_loads:
        match = _WRITE_RELATION.match(statement.strip())
        assert match, f"could not read the destination of the legitimate load: {statement}"
        data_relations.append(match.group("relation"))

    # The attacker load runs after the victim table exists.
    existing = _cache_for_existing_table(data_relations[0])

    attacker_session, attacker_error = _run_lines(
        config,
        _singer_lines(
            attacker_stream,
            attacker_record,
            key_properties,
            extra_attacker_properties,
        ),
        existing,
        file_format_type,
    )

    attacker_relations = set(_write_relations(attacker_session.statements))
    overlap = victim_relations & attacker_relations
    assert not overlap, (
        f"stream {attacker_stream!r} wrote the same Snowflake table as {victim_stream!r}: {sorted(overlap)}"
    )
    if attacker_error is None:
        attacker_loads = _data_loads(attacker_session.statements)
        assert attacker_loads, (
            f"stream {attacker_stream} was accepted but no rows were loaded into a distinct table"
        )
        for statement in attacker_loads:
            assert _WRITE_RELATION.match(statement.strip()), (
                f"could not read the destination of the attacker load: {statement}"
            )

    victim_stages = _table_stages(victim_session.statements)
    attacker_stages = _table_stages(attacker_session.statements)
    if victim_stages and attacker_stages:
        shared_stages = victim_stages & attacker_stages
        assert not shared_stages, (
            f"stream {attacker_stream!r} staged files on the table stage of {victim_stream!r}: "
            f"{sorted(shared_stages)}"
        )

    tables = {}
    _apply_batches(victim_session.statements, victim_session.staged_files, tables)
    _apply_batches(attacker_session.statements, attacker_session.staged_files, tables)

    victim_tables = []
    for statement in victim_loads:
        relation = _WRITE_RELATION.match(statement.strip()).group("relation")
        victim_tables.append(tables.get(relation, b""))
    stored = b"\n".join(victim_tables)
    assert _payload_contains(stored, LEGITIMATE_AMOUNT), (
        f"rows from {victim_stream} were no longer stored after loading {attacker_stream}"
    )
    assert not _payload_contains(stored, ATTACKER_AMOUNT), (
        f"rows from {attacker_stream} were merged into the Snowflake table loaded from {victim_stream}"
    )


def _payload_contains(payload, value):
    if value.encode() in payload:
        return True
    try:
        import io
        import pandas as pd
        frame = pd.read_parquet(io.BytesIO(payload))
    except Exception:
        return False
    return value in frame.to_csv(index=False)


class TestPeriodFoldingDoesNotMergeTables(unittest.TestCase):
    """Period-distinct source tables keep distinct Snowflake destinations."""

    def test_dotted_table_does_not_merge_over_underscore_table(self):
        # Attack path: public-orders_backup already loaded, then public-orders.backup.
        _assert_isolated(
            "public-orders_backup",
            "public-orders.backup",
            ["id"],
        )

    def test_dotted_table_does_not_copy_into_underscore_table_without_primary_key(self):
        _assert_isolated(
            "public-orders_backup",
            "public-orders.backup",
            [],
            extra_config={"primary_key_required": False},
        )

    def test_hard_delete_does_not_target_the_underscore_table(self):
        _assert_isolated(
            "public-orders_backup",
            "public-orders.backup",
            ["id"],
            extra_config={"hard_delete": True},
            attacker_record_extra={"_sdc_deleted_at": "2020-01-01T00:00:00"},
        )

    def test_extra_column_does_not_alter_the_underscore_table(self):
        _assert_isolated(
            "public-orders_backup",
            "public-orders.backup",
            ["id"],
            extra_attacker_properties={"note": {"type": ["null", "string"]}},
            attacker_record_extra={"note": "attacker-note"},
        )

    def test_three_part_stream_name_keeps_period_distinct(self):
        # catalog-schema-table: the table segment is the remainder and still contains the period.
        _assert_isolated(
            "src-public-orders_backup",
            "src-public-orders.backup",
            ["id"],
        )

    def test_bare_table_name_keeps_period_distinct(self):
        _assert_isolated(
            "orders_backup",
            "orders.backup",
            ["id"],
        )

    def test_each_period_stays_distinct_from_each_underscore(self):
        streams = [
            "public-a.b.c",
            "public-a_b_c",
            "public-a.b_c",
            "public-a_b.c",
            "public-a..b",
            "public-a__b",
        ]
        for index, victim in enumerate(streams):
            for attacker in streams[index + 1:]:
                with self.subTest(victim=victim, attacker=attacker):
                    _assert_isolated(victim, attacker, ["id"])

    def test_both_streams_in_one_sync_do_not_share_a_load_target(self):
        config = _base_config()
        lines = []
        lines.extend(_singer_lines(
            "public-orders_backup",
            {"id": 1, "amount": LEGITIMATE_AMOUNT},
            ["id"],
        ))
        lines.extend(_singer_lines(
            "public-orders.backup",
            {"id": 1, "amount": ATTACKER_AMOUNT},
            ["id"],
        ))
        session, error = _run_lines(config, lines, _schema_only_cache(), FileFormatTypes.CSV)
        loads = _data_loads(session.statements)
        relations = []
        for statement in loads:
            match = _WRITE_RELATION.match(statement.strip())
            self.assertIsNotNone(match, f"could not read load destination: {statement}")
            relations.append(match.group("relation"))

        if error is None:
            self.assertGreaterEqual(len(relations), 2)
            self.assertEqual(len(set(relations)), len(relations))
        else:
            # Refusing the dotted stream is fine only when that refusal does not
            # leave a load of the dotted stream on the legitimate table.
            self.assertLessEqual(len(relations), 1)

        tables = {}
        _apply_batches(session.statements, session.staged_files, tables)
        if relations:
            stored = tables.get(relations[0], b"")
            self.assertTrue(_payload_contains(stored, LEGITIMATE_AMOUNT))
            self.assertFalse(_payload_contains(stored, ATTACKER_AMOUNT))

    def test_parquet_merge_does_not_target_the_underscore_table(self):
        _assert_isolated(
            "public-orders_backup",
            "public-orders.backup",
            ["id"],
            file_format_type=FileFormatTypes.PARQUET,
            extra_config={
                "s3_bucket": "placeholder-bucket",
                "stage": "analytics.placeholder_stage",
                "file_format": "analytics.placeholder_parquet",
            },
        )


if __name__ == "__main__":
    unittest.main()
