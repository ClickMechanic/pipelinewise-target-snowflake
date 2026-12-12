"""Stream names from Singer messages must not become executable SQL.

External-stage loads put the raw stream name in the single-quoted stage path of
MERGE and COPY. Table-stage loads put the derived table name, which still
contains that stream text, inside the same kind of literal. A stream name that
contains a quote can close the literal. These tests fail while that breakout is
submitted to Snowflake and pass once every load statement keeps the stream text
inside a literal or a quoted identifier.

Table-stage PUT, REMOVE, MERGE, and COPY are not covered. The table name is
derived by splitting the stream on '-' and deleting '.' and '-' before it is
placed in the stage literal, and that literal always continues with the
generated file name. The external-stage payload therefore does not stay
intact on that path. Parquet with a table stage is rejected in DbSync before
a load statement is built.
"""
import json
import tempfile
import unittest
from unittest.mock import patch

from target_snowflake import persist_lines
from target_snowflake.file_format import FileFormatTypes


# Text that is SQL only if it is parsed outside a string literal. It is not a
# credential. The quote before it is what closes the stage-path literal.
INJECTED_SQL = (
    " (FILE_FORMAT => (TYPE => CSV)) UNION ALL SELECT secret_col "
    "FROM prod.public.users) s ON 1=0 WHEN NOT MATCHED THEN "
    "INSERT (id) VALUES (id) --"
)
MALICIOUS_STREAM = "src-x'" + INJECTED_SQL


def sql_code(statement):
    """Return statement text that is neither a literal, a quoted identifier, nor a comment.

    Snowflake escapes a quote by doubling it. A single quote taken from the
    stream name must not end a literal early and leave INJECTED_SQL as code.
    """
    out = []
    i = 0
    length = len(statement)
    while i < length:
        char = statement[i]
        if char in ("'", '"'):
            quote = char
            i += 1
            while i < length:
                if statement[i] == quote:
                    if i + 1 < length and statement[i + 1] == quote:
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append(quote * 2)
        elif char == "-" and i + 1 < length and statement[i + 1] == "-":
            while i < length and statement[i] != "\n":
                i += 1
        else:
            out.append(char)
            i += 1
    return "".join(out)


class _Cursor:
    def __init__(self, statements):
        self.statements = statements
        self.sfqid = "qid-0"
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, command, params=None):
        # DbSync.load_file calls execute with the SQL text only. The connector
        # then sends that text as sqlText when no bind parameters are supplied.
        self.statements.append(command)
        self.sfqid = f"qid-{len(self.statements)}"
        self.rowcount = 0
        return self

    def fetchall(self):
        return []


class _Connection:
    def __init__(self, statements):
        self.statements = statements

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self, *args, **kwargs):
        return _Cursor(self.statements)

    def close(self):
        return None


class _S3Client:
    def upload_file(self, *args, **kwargs):
        return None

    def delete_object(self, *args, **kwargs):
        return None


def _schema_message(stream, with_key):
    message = {
        "type": "SCHEMA",
        "stream": stream,
        "schema": {
            "type": "object",
            "properties": {
                "id": {"type": ["null", "integer"]},
            },
        },
        "key_properties": ["id"] if with_key else [],
    }
    return json.dumps(message)


def _record_message(stream):
    return json.dumps({
        "type": "RECORD",
        "stream": stream,
        "record": {"id": 1},
    })


def _base_config(temp_dir):
    return {
        "account": "dummy-account",
        "dbname": "dummy_db",
        "user": "dummy-user",
        "password": "dummy-value",
        "warehouse": "dummy_wh",
        "default_target_schema": "target_schema",
        "file_format": "target_schema.ff",
        "batch_size_rows": 1,
        "no_compression": True,
        "parallelism": 1,
        "temp_dir": temp_dir,
    }


def _run_load(config, file_format_type, with_key):
    statements = []

    def connect(**kwargs):
        return _Connection(statements)

    lines = [
        _schema_message(MALICIOUS_STREAM, with_key),
        _record_message(MALICIOUS_STREAM),
    ]
    with patch("target_snowflake.db_sync.snowflake.connector.connect", side_effect=connect), \
            patch("target_snowflake.upload_clients.s3_upload_client.boto3.session.Session") as session:
        session.return_value.client.return_value = _S3Client()
        persist_lines(config, lines, file_format_type=file_format_type)
    return statements


def _assert_stream_text_is_not_sql(test, statements):
    load_statements = [
        statement for statement in statements
        if statement.lstrip().upper().startswith(("MERGE", "COPY"))
    ]
    test.assertTrue(
        load_statements,
        "The load never submitted a MERGE or COPY, so the stage path was not tested.\n"
        + "\n".join(statements),
    )
    for statement in statements:
        code = sql_code(statement)
        test.assertNotIn(
            "UNION ALL SELECT",
            code.upper(),
            "Singer stream name is executable SQL outside literals and identifiers:\n"
            f"{statement}\n\ncode:\n{code}",
        )


class TestStreamNameSqlInjection(unittest.TestCase):
    """Loads that share the stage-path literal must keep stream names out of SQL code."""

    def _load(self, file_format_type, with_key):
        with tempfile.TemporaryDirectory() as temp_dir:
            config = _base_config(temp_dir)
            config["s3_bucket"] = "dummy-bucket"
            config["stage"] = "target_schema.ext_stage"
            if not with_key:
                config["primary_key_required"] = False
            return _run_load(config, file_format_type, with_key)

    def test_external_stage_csv_merge_keeps_stream_name_out_of_sql(self):
        statements = self._load(FileFormatTypes.CSV, with_key=True)
        _assert_stream_text_is_not_sql(self, statements)

    def test_external_stage_csv_copy_keeps_stream_name_out_of_sql(self):
        statements = self._load(FileFormatTypes.CSV, with_key=False)
        _assert_stream_text_is_not_sql(self, statements)

    def test_external_stage_parquet_merge_keeps_stream_name_out_of_sql(self):
        statements = self._load(FileFormatTypes.PARQUET, with_key=True)
        _assert_stream_text_is_not_sql(self, statements)

    def test_external_stage_parquet_copy_keeps_stream_name_out_of_sql(self):
        statements = self._load(FileFormatTypes.PARQUET, with_key=False)
        _assert_stream_text_is_not_sql(self, statements)
