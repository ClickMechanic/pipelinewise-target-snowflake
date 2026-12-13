"""Field names from Singer SCHEMA messages must stay inside Snowflake identifiers.

A property name is attacker-controlled input: taps copy it from the source
system onto stdin, and this target interpolates it into SQL that the loader
role executes. These tests drive that path and require the name to remain
data. They fail while a double quote in the name can close an identifier and
append SQL.
"""

import json

import pytest

from target_snowflake import persist_lines
from target_snowflake.file_format import FileFormatTypes


# Alias plus a catalog read. TABLE_NAME is a real INFORMATION_SCHEMA column,
# so the SELECT is a statement Snowflake can run, not only a syntax error.
# The whole token is uppercase because safe_column_name uppercases identifiers.
MARKER = 'INJECTED_MARKER'
FIELD_NAME = (
    'A" VARCHAR) AS SELECT TABLE_NAME AS ' + MARKER +
    ' FROM INFORMATION_SCHEMA.TABLES --'
)


def executable_sql(sql: str) -> str:
    """SQL with quoted identifiers, string literals, and line comments removed.

    Snowflake escapes a double quote inside an identifier by doubling it, and
    a single quote inside a string the same way. Text that a fix keeps inside
    those quotes disappears here. Text that breaks out of them stays.
    """
    kept = []
    index = 0
    length = len(sql)
    while index < length:
        char = sql[index]
        if char == '"':
            index += 1
            while index < length:
                if sql[index] == '"':
                    if index + 1 < length and sql[index + 1] == '"':
                        index += 2
                        continue
                    index += 1
                    break
                index += 1
            kept.append(' ')
        elif char == "'":
            index += 1
            while index < length:
                if sql[index] == "'":
                    if index + 1 < length and sql[index + 1] == "'":
                        index += 2
                        continue
                    index += 1
                    break
                index += 1
            kept.append(' ')
        elif char == '-' and index + 1 < length and sql[index + 1] == '-':
            index += 2
            while index < length and sql[index] not in '\r\n':
                index += 1
        else:
            kept.append(char)
            index += 1
    return ''.join(kept)


class _Cursor:
    def __init__(self, executed):
        self.executed = executed
        self.rowcount = 0
        # DbSync.query reads this after every execute. The connector sets it
        # from the query response; the value is not part of the SQL text.
        self.sfqid = 'placeholder-qid'

    def execute(self, command, params=None, **_kwargs):
        # snowflake-connector-python 3.10.1 cursor.execute sends this string as
        # sqlText. With the default pyformat style, a params dict is applied
        # with `%` only when the statement has placeholders. These load
        # statements do not, so the command is the statement Snowflake receives.
        query = command
        if params:
            query = command % params
        self.executed.append(query)
        self.sfqid = 'placeholder-qid'

    def fetchall(self):
        return []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class _Connection:
    def __init__(self, executed):
        self.executed = executed

    def cursor(self, *_args, **_kwargs):
        return _Cursor(self.executed)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class _S3Client:
    def upload_file(self, *_args, **_kwargs):
        return None

    def delete_object(self, *_args, **_kwargs):
        return None


class _Session:
    def __init__(self, *_args, **_kwargs):
        pass

    def client(self, *_args, **_kwargs):
        return _S3Client()


@pytest.fixture
def executed_sql(monkeypatch):
    executed = []

    def connect(**_kwargs):
        return _Connection(executed)

    monkeypatch.setattr(
        'target_snowflake.db_sync.snowflake.connector.connect',
        connect,
    )
    monkeypatch.setattr(
        'target_snowflake.upload_clients.s3_upload_client.boto3.session.Session',
        _Session,
    )
    return executed


def _config(file_format):
    return {
        'account': 'placeholder-account',
        'dbname': 'LOAD_DB',
        'user': 'loader',
        'password': 'placeholder',
        'warehouse': 'LOAD_WH',
        's3_bucket': 'load-bucket',
        'stage': 'load_schema.load_stage',
        'file_format': file_format,
        'default_target_schema': 'load_schema',
        'primary_key_required': False,
    }


def _lines(field_name, record_value, key_properties):
    schema = {
        'type': 'SCHEMA',
        'stream': 'events',
        'schema': {
            'type': 'object',
            'properties': {
                field_name: {'type': ['null', 'string']},
            },
        },
        'key_properties': key_properties,
    }
    record = {
        'type': 'RECORD',
        'stream': 'events',
        'record': {field_name: record_value},
    }
    return [json.dumps(schema), json.dumps(record)]


def _assert_field_name_stays_data(executed, raised):
    exposed = [sql for sql in executed if MARKER in executable_sql(sql)]
    assert not exposed, (
        'Field name broke out of its Snowflake identifier and was submitted '
        'as SQL: ' + ' || '.join(executable_sql(sql)[:240] for sql in exposed)
    )
    if raised is None:
        verbs = ('CREATE', 'ALTER', 'COPY', 'MERGE')
        assert any(sql.lstrip().upper().startswith(verbs) for sql in executed), (
            'The load path did not submit a DDL or load statement'
        )


def _run_load(config, lines, file_format_type, table_cache=None):
    raised = None
    try:
        persist_lines(
            config,
            lines,
            table_cache=table_cache,
            file_format_type=file_format_type,
        )
    except (ImportError, ModuleNotFoundError):
        raise
    except Exception as exc:  # noqa: BLE001 - rejecting the field name is a valid fix
        raised = exc
    return raised


def test_parquet_copy_field_name_cannot_inject_sql(executed_sql, tmp_path):
    config = _config('load_schema.parquet_fmt')
    config['temp_dir'] = str(tmp_path)
    raised = _run_load(
        config,
        _lines(FIELD_NAME, 'value', []),
        FileFormatTypes.PARQUET,
    )
    _assert_field_name_stays_data(executed_sql, raised)
    if raised is None:
        assert any(sql.lstrip().upper().startswith('COPY') for sql in executed_sql)


def test_parquet_merge_field_name_cannot_inject_sql(executed_sql, tmp_path):
    config = _config('load_schema.parquet_fmt')
    config['temp_dir'] = str(tmp_path)
    config['primary_key_required'] = True
    raised = _run_load(
        config,
        _lines(FIELD_NAME, 'value', [FIELD_NAME]),
        FileFormatTypes.PARQUET,
    )
    _assert_field_name_stays_data(executed_sql, raised)
    if raised is None:
        assert any(sql.lstrip().upper().startswith('MERGE') for sql in executed_sql)


def test_parquet_alter_column_field_name_cannot_inject_sql(executed_sql, tmp_path):
    """A new property on a table that already exists takes the ALTER path."""
    config = _config('load_schema.parquet_fmt')
    config['temp_dir'] = str(tmp_path)
    table_cache = [{
        'SCHEMA_NAME': 'LOAD_SCHEMA',
        'TABLE_NAME': 'EVENTS',
        'COLUMN_NAME': 'ID',
        'DATA_TYPE': 'TEXT',
    }]
    raised = _run_load(
        config,
        _lines(FIELD_NAME, 'value', []),
        FileFormatTypes.PARQUET,
        table_cache=table_cache,
    )
    _assert_field_name_stays_data(executed_sql, raised)
    if raised is None:
        assert any(sql.lstrip().upper().startswith('ALTER') for sql in executed_sql)


def test_csv_copy_field_name_cannot_inject_sql(executed_sql, tmp_path):
    config = _config('load_schema.csv_fmt')
    config['temp_dir'] = str(tmp_path)
    raised = _run_load(
        config,
        _lines(FIELD_NAME, 'value', []),
        FileFormatTypes.CSV,
    )
    _assert_field_name_stays_data(executed_sql, raised)
    if raised is None:
        assert any(sql.lstrip().upper().startswith('COPY') for sql in executed_sql)


def test_csv_merge_field_name_cannot_inject_sql(executed_sql, tmp_path):
    config = _config('load_schema.csv_fmt')
    config['temp_dir'] = str(tmp_path)
    config['primary_key_required'] = True
    raised = _run_load(
        config,
        _lines(FIELD_NAME, 'value', [FIELD_NAME]),
        FileFormatTypes.CSV,
    )
    _assert_field_name_stays_data(executed_sql, raised)
    if raised is None:
        assert any(sql.lstrip().upper().startswith('MERGE') for sql in executed_sql)
