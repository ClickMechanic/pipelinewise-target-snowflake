"""Percent signs in source identifiers must not abort a sync.

Snowflake connector 3.10.1 (the version pinned in setup.py) defaults to
pyformat and interpolates a non-empty parameter dictionary with the Python
``%`` operator inside ``SnowflakeCursor._preprocess_pyformat_query``.
``DbSync.query`` always supplies that dictionary so it can bind ``LAST_QID``.

These tests drive the singer entry point with table, column, and key names
that contain a percent sign, and they record only statements that the real
connector formatter accepted. They fail while a stray percent sign raises
before the statement is submitted.
"""

import json
import os
import tempfile
import unittest

import snowflake.connector
from snowflake.connector.connection import SnowflakeConnection
from snowflake.connector.converter import SnowflakeConverter
from snowflake.connector.cursor import SnowflakeCursor
from unittest.mock import patch

from target_snowflake import persist_lines
from target_snowflake.file_format import FileFormatTypes


class _PyformatConnection:
    """Stand-in session that formats SQL with the shipped connector.

    Network IO is not performed. Parameter binding uses the connector's own
    ``_preprocess_pyformat_query`` and ``_process_params_pyformat``, which is
    the step that raises when an identifier contains a bare percent sign.
    """

    def __init__(self):
        self.statements = []
        sf_conn = SnowflakeConnection.__new__(SnowflakeConnection)
        sf_conn._interpolate_empty_sequences = False
        sf_conn._paramstyle = snowflake.connector.paramstyle
        sf_conn.converter = SnowflakeConverter()
        self._sf_conn = sf_conn
        proto = SnowflakeCursor.__new__(SnowflakeCursor)
        proto._connection = sf_conn
        self._proto = proto
        self._next_qid = 0

    def cursor(self, cursor_class=None):
        return _PyformatCursor(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _PyformatCursor:
    def __init__(self, connection):
        self._connection = connection
        self.sfqid = None
        self.rowcount = 0

    def execute(self, command, params=None, **kwargs):
        if self._connection._sf_conn.is_pyformat:
            formatted = self._connection._proto._preprocess_pyformat_query(command, params)
        else:
            formatted = command
        self._connection._next_qid += 1
        self.sfqid = f'qid-{self._connection._next_qid}'
        self.rowcount = 0
        self._connection.statements.append((formatted, self.sfqid))
        return self

    def fetchall(self):
        return []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def _config(**overrides):
    config = {
        'account': 'placeholder-account',
        'dbname': 'DB',
        'user': 'loader',
        'password': 'placeholder',
        'warehouse': 'WH',
        'default_target_schema': 'analytics',
        'file_format': 'analytics.my_csv_format',
    }
    config.update(overrides)
    return config


def _schema_message(stream, properties, key_properties):
    return json.dumps({
        'type': 'SCHEMA',
        'stream': stream,
        'schema': {'type': 'object', 'properties': properties},
        'key_properties': key_properties,
    })


def _record_message(stream, record):
    return json.dumps({
        'type': 'RECORD',
        'stream': stream,
        'record': record,
    })


def _cache_column(table, column, data_type):
    return {
        'SCHEMA_NAME': 'ANALYTICS',
        'TABLE_NAME': table,
        'COLUMN_NAME': column,
        'DATA_TYPE': data_type,
    }


def _run(lines, table_cache=None, **config_overrides):
    connection = _PyformatConnection()

    def connect(**kwargs):
        return connection

    with patch('target_snowflake.db_sync.snowflake.connector.connect', side_effect=connect):
        persist_lines(_config(**config_overrides), lines, table_cache, FileFormatTypes.CSV)
    return connection.statements


def _sql_containing(statements, fragment):
    return [sql for sql, _qid in statements if fragment in sql]


class PercentIdentifierSyncTest(unittest.TestCase):
    """A percent sign in a singer identifier must survive catalog execution."""

    def test_percent_table_column_and_key_do_not_abort_the_following_stream(self):
        """Create a table whose names contain percent signs, then another stream.

        The following stream is in the same process. An uncaught format error
        on the first schema stops it from being catalogued.
        """
        malicious = _schema_message(
            'src-orders%2024',
            {
                'id%x': {'type': ['integer']},
                'fee%bar': {'type': ['null', 'string']},
                'pct%': {'type': ['null', 'string']},
            },
            ['id%x'],
        )
        following = _schema_message(
            'src-plain_orders',
            {'id': {'type': ['integer']}},
            ['id'],
        )

        statements = _run([malicious, following])
        submitted = [sql for sql, _qid in statements]

        for identifier in ('ORDERS%2024', 'ID%X', 'FEE%BAR', 'PCT%'):
            self.assertTrue(
                any(identifier in sql for sql in submitted),
                f'{identifier} was not in a statement the connector accepted',
            )
        self.assertTrue(
            any('PLAIN_ORDERS' in sql and 'CREATE' in sql.upper() for sql in submitted),
            'the following stream was not catalogued',
        )

        for index, (sql, _qid) in enumerate(statements):
            if 'RESULT_SCAN' not in sql:
                continue
            previous_qid = statements[index - 1][1]
            self.assertIn(previous_qid, sql)
            self.assertNotIn('LAST_QID', sql)

    def test_adding_percent_column_submits_executable_alter(self):
        stream = 'src-plain_orders'
        statements = _run(
            [_schema_message(
                stream,
                {
                    'id': {'type': ['integer']},
                    'fee%bar': {'type': ['null', 'string']},
                },
                ['id'],
            )],
            table_cache=[_cache_column('PLAIN_ORDERS', 'ID', 'NUMBER')],
        )
        alters = _sql_containing(statements, 'FEE%BAR')
        self.assertTrue(alters, 'column with a percent sign was not submitted')
        self.assertTrue(any('ADD' in sql.upper() for sql in alters))

    def test_retyping_percent_column_submits_executable_rename(self):
        statements = _run(
            [_schema_message(
                'src-plain_orders',
                {
                    'id': {'type': ['integer']},
                    'fee%bar': {'type': ['null', 'string']},
                },
                ['id'],
            )],
            table_cache=[
                _cache_column('PLAIN_ORDERS', 'ID', 'NUMBER'),
                _cache_column('PLAIN_ORDERS', 'FEE%BAR', 'NUMBER'),
            ],
        )
        renames = [sql for sql in _sql_containing(statements, 'FEE%BAR') if 'RENAME' in sql.upper()]
        self.assertTrue(renames, 'type change did not submit a rename of the percent column')

    def test_percent_primary_key_submits_executable_alter(self):
        statements = _run(
            [_schema_message(
                'src-plain_orders',
                {'id%x': {'type': ['integer']}},
                ['id%x'],
            )],
            table_cache=[_cache_column('PLAIN_ORDERS', 'ID%X', 'NUMBER')],
        )
        key_sql = _sql_containing(statements, 'ID%X')
        self.assertTrue(key_sql, 'primary key with a percent sign was not submitted')
        self.assertTrue(any('PRIMARY KEY' in sql.upper() for sql in key_sql))

    def test_hard_delete_percent_table_submits_executable_delete(self):
        stream = 'src-orders%2024'
        with tempfile.TemporaryDirectory() as temp_dir:
            statements = _run(
                [
                    _schema_message(
                        stream,
                        {'id': {'type': ['integer']}},
                        ['id'],
                    ),
                    _record_message(stream, {'id': 1}),
                ],
                table_cache=[
                    _cache_column('ORDERS%2024', 'ID', 'NUMBER'),
                    _cache_column('ORDERS%2024', '_SDC_EXTRACTED_AT', 'TIMESTAMP_NTZ'),
                    _cache_column('ORDERS%2024', '_SDC_BATCHED_AT', 'TIMESTAMP_NTZ'),
                    _cache_column('ORDERS%2024', '_SDC_DELETED_AT', 'TEXT'),
                ],
                hard_delete=True,
                batch_size_rows=1,
                no_compression=True,
                temp_dir=temp_dir,
            )
            self.assertEqual([], os.listdir(temp_dir))
        deletes = [sql for sql in _sql_containing(statements, 'ORDERS%2024') if 'DELETE' in sql.upper()]
        self.assertTrue(deletes, 'hard delete did not submit a statement for the percent table')
