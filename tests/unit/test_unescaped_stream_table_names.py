"""Stream table names must not be able to change Snowflake SQL or stop the load.

Singer SCHEMA messages are the loader's input. The table part of the stream
name is copied into CREATE, ALTER, DELETE, MERGE, COPY, PUT, and REMOVE.
Snowflake treats a double quote as the end of a delimited identifier unless it
is doubled, and a single quote as the end of a string literal unless it is
doubled or backslash-escaped. The connector sends that text as one sqlText and
does not set MULTI_STATEMENT_COUNT, so the server expects one statement.

These tests fail while a quote in the table part can close an identifier or a
string, add another statement, or abort loading of a later stream.
"""

import json
import os
import tempfile
import unittest
from unittest.mock import patch

from snowflake.connector.errors import ProgrammingError

from target_snowflake import persist_lines
from target_snowflake.db_sync import DbSync
from target_snowflake.file_format import FileFormatTypes


BENIGN_STREAM = 'src-orders'
# Hyphens would be consumed by stream-name splitting, so the payload stays in
# the table part. The semicolon is what turns one command into two.
DOUBLE_QUOTE_STREAM = 'src-orders"; drop table keep;'
SINGLE_QUOTE_STREAM = "src-orders'; remove @keep;"

PROPERTIES = {
    'id': {'type': ['integer']},
    'name': {'type': ['null', 'string']},
}


class SqlLexicalError(Exception):
    """The SQL text is not one finished Snowflake statement."""


def _lex_statements(sql):
    """Split SQL the way Snowflake's literal and identifier rules do.

    Double-quoted identifiers escape a quote by doubling it. Single-quoted
    strings escape a quote by doubling it or with a backslash. Dollar-quoted
    strings copy bytes until the next $$. Semicolons inside those regions are
    part of the value. A semicolon outside them starts another statement.
    """
    statements = []
    buf = []
    i = 0
    n = len(sql)

    def take_quoted(quote, escape_backslash):
        buf.append(quote)
        i_local = i + 1
        while i_local < n:
            ch = sql[i_local]
            if escape_backslash and ch == '\\':
                buf.append(ch)
                i_local += 1
                if i_local >= n:
                    raise SqlLexicalError('backslash ends the statement')
                buf.append(sql[i_local])
                i_local += 1
                continue
            if ch == quote:
                buf.append(quote)
                i_local += 1
                if i_local < n and sql[i_local] == quote:
                    buf.append(quote)
                    i_local += 1
                    continue
                return i_local
            buf.append(ch)
            i_local += 1
        raise SqlLexicalError(f'unclosed {quote} quote')

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ''
        if ch == '-' and nxt == '-':
            while i < n and sql[i] != '\n':
                buf.append(sql[i])
                i += 1
            continue
        if ch == '/' and nxt == '*':
            end = sql.find('*/', i + 2)
            if end < 0:
                raise SqlLexicalError('unclosed block comment')
            buf.append(sql[i:end + 2])
            i = end + 2
            continue
        if ch == "'":
            i = take_quoted("'", True)
            continue
        if ch == '"':
            i = take_quoted('"', False)
            continue
        if ch == '$' and nxt == '$':
            end = sql.find('$$', i + 2)
            if end < 0:
                raise SqlLexicalError('unclosed dollar-quoted string')
            buf.append(sql[i:end + 2])
            i = end + 2
            continue
        if ch == ';':
            text = ''.join(buf).strip()
            if text:
                statements.append(text)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1

    text = ''.join(buf).strip()
    if text:
        statements.append(text)
    return statements


def _quoted_identifier_values(sql):
    """Return the decoded text of every delimited identifier in one statement."""
    values = []
    i = 0
    n = len(sql)
    while i < n:
        if sql[i] != '"':
            i += 1
            continue
        i += 1
        chars = []
        while i < n:
            if sql[i] == '"':
                if i + 1 < n and sql[i + 1] == '"':
                    chars.append('"')
                    i += 2
                    continue
                i += 1
                values.append(''.join(chars))
                break
            chars.append(sql[i])
            i += 1
        else:
            break
    return values


def _assert_single_statement(sql):
    try:
        parts = _lex_statements(sql)
    except SqlLexicalError as exc:
        raise AssertionError(f'{exc}: {sql}') from exc
    if len(parts) != 1:
        raise AssertionError(
            f'expected one statement, found {len(parts)}: {sql}')
    return parts[0]


def _first_keyword(sql):
    stripped = sql.lstrip()
    if not stripped:
        return ''
    return stripped.split(None, 1)[0].upper()


def _statements_touching(sqls, identifier):
    matched = []
    for sql in sqls:
        statement = _assert_single_statement(sql)
        if identifier in _quoted_identifier_values(statement):
            matched.append(statement)
    return matched


class _Cursor:
    """Records sqlText the way snowflake-connector-python 3.10.1 cursor.execute does.

    The connector strips the command, interpolates pyformat parameters when a
    non-empty mapping is passed, and posts the result as sqlText. It sets
    MULTI_STATEMENT_COUNT only when the caller passes num_statements. This
    loader never does that, and Snowflake's default desired count is 1, so a
    second statement or an unclosed quote is a ProgrammingError.
    """

    def __init__(self, session):
        self.session = session
        self._rows = []
        self.rowcount = 0
        self.sfqid = None

    def execute(self, command, params=None, **_kwargs):
        query = command.strip(' \t\n\r') if command else ''
        if params:
            try:
                query = query % params
            except (TypeError, ValueError) as exc:
                raise ProgrammingError(
                    msg=f'Failed processing pyformat-parameters; {exc}') from exc
        self.session.executed.append(query)
        try:
            parts = _lex_statements(query)
        except SqlLexicalError as exc:
            raise ProgrammingError(msg=f'SQL compilation error: {exc}') from exc
        if len(parts) != 1:
            raise ProgrammingError(
                msg=(f'Actual statement count {len(parts)} did not match '
                     'the desired statement count 1.'))
        self.sfqid = f'qid-{len(self.session.executed)}'
        self._rows = self.session.rows_for(parts[0])
        self.rowcount = len(self._rows)
        return self

    def fetchall(self):
        return self._rows

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


class _Connection:
    def __init__(self, session):
        self.session = session

    def cursor(self, _cursor_class=None):
        return _Cursor(self.session)

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


class _Session:
    def __init__(self):
        self.executed = []

    def connect(self, **_kwargs):
        return _Connection(self)

    @staticmethod
    def rows_for(statement):
        keyword = _first_keyword(statement)
        if keyword == 'MERGE':
            return [{'number of rows inserted': 1, 'number of rows updated': 0}]
        if keyword == 'COPY':
            return [{'rows_loaded': 1}]
        return []


class _S3:
    def upload_file(self, *_args, **_kwargs):
        return None

    def delete_object(self, **_kwargs):
        return None


def _schema(stream, properties=None, keys=None):
    return json.dumps({
        'type': 'SCHEMA',
        'stream': stream,
        'schema': {'type': 'object', 'properties': properties or PROPERTIES},
        'key_properties': ['id'] if keys is None else keys,
    })


def _record(stream, record=None):
    return json.dumps({
        'type': 'RECORD',
        'stream': stream,
        'record': record or {'id': 1, 'name': 'ok'},
    })


def _base_config(**overrides):
    config = {
        'account': 'account',
        'dbname': 'WAREHOUSE',
        'user': 'loader',
        'password': 'placeholder',
        'warehouse': 'WH',
        'default_target_schema': 'analytics',
        'file_format': 'csv_format',
        'batch_size_rows': 1,
        'parallelism': 1,
        'hard_delete': True,
    }
    config.update(overrides)
    return config


def _cache_for_schema():
    """A non-empty cache so the target schema already exists."""
    return [{
        'SCHEMA_NAME': 'ANALYTICS',
        'TABLE_NAME': 'UNRELATED',
        'COLUMN_NAME': 'ID',
        'DATA_TYPE': 'NUMBER',
    }]


class StreamTableNameInjectionTests(unittest.TestCase):
    """Quoted stream table names must stay data and must not stop later streams."""

    def test_lexer_matches_snowflake_quoting_rules(self):
        """The stand-in rejects the same shapes Snowflake's literal rules reject."""
        one = _assert_single_statement('CREATE TABLE analytics."ORDERS" (id number)')
        self.assertIn('ORDERS', _quoted_identifier_values(one))

        escaped = _assert_single_statement(
            'CREATE TABLE analytics."ORDERS""; DROP TABLE ANALYTICS.KEEP" (id number)')
        self.assertIn('ORDERS"; DROP TABLE ANALYTICS.KEEP',
                      _quoted_identifier_values(escaped))

        with self.assertRaises(AssertionError):
            _assert_single_statement(
                'CREATE TABLE analytics."ORDERS"; DROP TABLE ANALYTICS.KEEP')

        _assert_single_statement("PUT 'file://tmp/a' '@analytics.%\"ORDERS\"'")
        with self.assertRaises(AssertionError):
            _assert_single_statement(
                "PUT 'file://tmp/a' '@analytics.%\"ORDERS'; REMOVE @ANALYTICS.KEEP;'")

        _assert_single_statement("SELECT 'it''s'")
        _assert_single_statement("SELECT 'it\\'s'")
        with self.assertRaises(AssertionError):
            _assert_single_statement("SELECT 'it")

    def test_benign_streams_load(self):
        """Two ordinary streams both load. This is the path the attack must not break."""
        lines = [
            _schema('src-customers'),
            _record('src-customers'),
            _schema(BENIGN_STREAM),
            _record(BENIGN_STREAM),
        ]
        sqls, error, leftovers = self._run(lines, _base_config(), _cache_for_schema(),
                                            FileFormatTypes.CSV)
        self._assert_run_completed(sqls, error, leftovers)
        self._assert_table_loaded(sqls, 'CUSTOMERS', delete=True)
        self._assert_table_loaded(sqls, 'ORDERS', delete=True)

    def test_double_quote_cannot_add_a_statement_or_stop_later_stream(self):
        """A table part containing a double quote is submitted as its own statement today."""
        lines = [
            _schema(DOUBLE_QUOTE_STREAM),
            _record(DOUBLE_QUOTE_STREAM),
            _schema(BENIGN_STREAM),
            _record(BENIGN_STREAM),
        ]
        sqls, error, leftovers = self._run(lines, _base_config(), _cache_for_schema(),
                                            FileFormatTypes.CSV)
        self._assert_run_completed(sqls, error, leftovers)
        self._assert_table_loaded(sqls, 'ORDERS', delete=True)

    def test_single_quote_cannot_close_internal_stage_path_or_stop_later_stream(self):
        """A single quote is legal inside a delimited identifier and closes the stage string."""
        lines = [
            _schema(SINGLE_QUOTE_STREAM),
            _record(SINGLE_QUOTE_STREAM),
            _schema(BENIGN_STREAM),
            _record(BENIGN_STREAM),
        ]
        sqls, error, leftovers = self._run(lines, _base_config(), _cache_for_schema(),
                                            FileFormatTypes.CSV)
        self._assert_run_completed(sqls, error, leftovers)
        self._assert_table_loaded(sqls, 'ORDERS', delete=True)

    def test_external_stage_merge_keeps_double_quote_inside_identifier(self):
        """External-stage MERGE still copies the table part into the statement."""
        lines = [
            _schema(DOUBLE_QUOTE_STREAM),
            _record(DOUBLE_QUOTE_STREAM),
            _schema(BENIGN_STREAM),
            _record(BENIGN_STREAM),
        ]
        sqls, error, leftovers = self._run(
            lines, self._external_config(), _cache_for_schema(), FileFormatTypes.CSV,
            external=True)
        self._assert_run_completed(sqls, error, leftovers)
        self._assert_table_loaded(sqls, 'ORDERS', keyword='MERGE')

    def test_external_stage_copy_keeps_single_quote_inside_string(self):
        """The S3 key contains the stream name and is placed in the COPY string."""
        lines = [
            _schema(SINGLE_QUOTE_STREAM, keys=[]),
            _record(SINGLE_QUOTE_STREAM),
            _schema(BENIGN_STREAM, keys=[]),
            _record(BENIGN_STREAM),
        ]
        sqls, error, leftovers = self._run(
            lines,
            self._external_config(primary_key_required=False, hard_delete=False),
            _cache_for_schema(),
            FileFormatTypes.CSV,
            external=True)
        self._assert_run_completed(sqls, error, leftovers)
        self._assert_table_loaded(sqls, 'ORDERS', keyword='COPY', delete=False)

    def test_parquet_merge_and_copy_use_the_same_table_name(self):
        """Parquet MERGE and COPY interpolate the table part the same way CSV does."""
        for file_name, stream, keys, keyword, hard_delete in (
                ('merge', DOUBLE_QUOTE_STREAM, ['id'], 'MERGE', True),
                ('copy', SINGLE_QUOTE_STREAM, [], 'COPY', False),
        ):
            with self.subTest(file_name=file_name):
                lines = [
                    _schema(stream, keys=keys),
                    _record(stream),
                    _schema(BENIGN_STREAM, keys=keys),
                    _record(BENIGN_STREAM),
                ]
                config = self._external_config(
                    file_format='parquet_format',
                    primary_key_required=bool(keys),
                    hard_delete=hard_delete,
                )
                sqls, error, leftovers = self._run(
                    lines, config, _cache_for_schema(), FileFormatTypes.PARQUET,
                    external=True)
                self._assert_run_completed(sqls, error, leftovers)
                self._assert_table_loaded(
                    sqls, 'ORDERS', keyword=keyword, delete=hard_delete)

    def test_schema_change_statements_stay_single_statements(self):
        """ALTER ADD and RENAME use the same unescaped table identifier."""
        # table_name() uppercases the table part before it is compared to the cache.
        existing_name = 'ORDERS"; DROP TABLE KEEP;'
        cache = _cache_for_schema() + [{
            'SCHEMA_NAME': 'ANALYTICS',
            'TABLE_NAME': existing_name,
            'COLUMN_NAME': 'ID',
            'DATA_TYPE': 'TEXT',
        }]
        changed = {
            'id': {'type': ['integer']},
            'extra': {'type': ['null', 'string']},
        }
        lines = [
            _schema(DOUBLE_QUOTE_STREAM, properties=changed),
            _schema(BENIGN_STREAM),
            _record(BENIGN_STREAM),
        ]
        sqls, error, leftovers = self._run(lines, _base_config(), cache, FileFormatTypes.CSV)
        self._assert_run_completed(sqls, error, leftovers)
        self._assert_table_loaded(sqls, 'ORDERS', delete=True)

    def test_each_load_statement_rejects_a_quote_breakout(self):
        """CREATE, ALTER, DELETE, MERGE, COPY, PUT, and REMOVE each receive the name.

        drop_column is included even though the load loop does not call it; the
        call in update_columns is commented out, and the method still interpolates
        the table name.
        """
        cases = (
            ('create', DOUBLE_QUOTE_STREAM, ['id'], 'sync_table', {}),
            ('alter-add', DOUBLE_QUOTE_STREAM, ['id'], 'add_column',
             {'column': '"EXTRA" text'}),
            ('alter-rename', DOUBLE_QUOTE_STREAM, ['id'], 'version_column',
             {'column_name': '"ID"'}),
            ('alter-drop', DOUBLE_QUOTE_STREAM, ['id'], 'drop_column',
             {'column_name': '"ID"'}),
            ('delete', DOUBLE_QUOTE_STREAM, ['id'], 'delete_rows', {}),
            ('merge', DOUBLE_QUOTE_STREAM, ['id'], 'load_file',
             {'s3_key': 'batch.csv', 'count': 1, 'size_bytes': 4}),
            ('copy', DOUBLE_QUOTE_STREAM, [], 'load_file',
             {'s3_key': 'batch.csv', 'count': 1, 'size_bytes': 4}),
            ('put', SINGLE_QUOTE_STREAM, ['id'], 'upload', {}),
            ('remove', SINGLE_QUOTE_STREAM, ['id'], 'remove', {}),
        )
        for name, stream, keys, action, kwargs in cases:
            with self.subTest(statement=name):
                sqls = self._run_operation(stream, keys, action, **kwargs)
                for sql in sqls:
                    _assert_single_statement(sql)

    def _external_config(self, **overrides):
        config = _base_config(
            s3_bucket='load-bucket',
            stage='analytics.stage_name',
        )
        config.update(overrides)
        return config

    def _run(self, lines, config, table_cache, file_format_type, external=False):
        session = _Session()
        with tempfile.TemporaryDirectory() as temp_dir:
            config = dict(config)
            config['temp_dir'] = temp_dir
            patches = [
                patch('target_snowflake.db_sync.snowflake.connector.connect',
                      session.connect)
            ]
            if external:
                patches.append(patch(
                    'target_snowflake.upload_clients.s3_upload_client.'
                    'S3UploadClient._create_s3_client',
                    return_value=_S3()))
            started = [patcher.start() for patcher in patches]
            error = None
            try:
                persist_lines(config, lines, table_cache, file_format_type)
            except Exception as exc:  # noqa: BLE001 - the vulnerability raises here
                error = exc
            finally:
                for patcher in patches:
                    patcher.stop()
                del started
            leftovers = [name for name in os.listdir(temp_dir)
                         if name.startswith('batch_')]
        return session.executed, error, leftovers

    def _run_operation(self, stream, keys, action, **kwargs):
        session = _Session()
        config = _base_config(primary_key_required=bool(keys), hard_delete=False)
        message = {
            'type': 'SCHEMA',
            'stream': stream,
            'schema': {'type': 'object', 'properties': PROPERTIES},
            'key_properties': keys,
        }
        with patch('target_snowflake.db_sync.snowflake.connector.connect', session.connect):
            db_sync = DbSync(config, message, _cache_for_schema(), FileFormatTypes.CSV)
            try:
                if action == 'sync_table':
                    db_sync.sync_table()
                elif action == 'add_column':
                    db_sync.add_column(kwargs['column'], stream)
                elif action == 'version_column':
                    db_sync.version_column(kwargs['column_name'], stream)
                elif action == 'drop_column':
                    db_sync.drop_column(kwargs['column_name'], stream)
                elif action == 'delete_rows':
                    db_sync.delete_rows(stream)
                elif action == 'load_file':
                    db_sync.load_file(kwargs['s3_key'], kwargs['count'], kwargs['size_bytes'])
                elif action == 'upload':
                    with tempfile.NamedTemporaryFile(prefix='batch_', delete=False) as handle:
                        handle.write(b'id,name\n1,ok\n')
                        path = handle.name
                    try:
                        db_sync.upload_client.upload_file(path, stream, temp_dir=None)
                    finally:
                        if os.path.exists(path):
                            os.remove(path)
                elif action == 'remove':
                    db_sync.upload_client.delete_object(stream, 'batch.csv')
                else:
                    raise AssertionError(action)
            except ProgrammingError:
                # A quote that reaches execute is reported through the captured SQL.
                pass
        return session.executed

    def _assert_run_completed(self, sqls, error, leftovers):
        problems = []
        if error is not None:
            problems.append(f'load aborted: {error!r}')
        if leftovers:
            problems.append(f'batch files left behind: {leftovers}')
        for sql in sqls:
            try:
                _assert_single_statement(sql)
            except AssertionError as exc:
                problems.append(str(exc))
        if problems:
            rendered = '\n'.join(problems)
            self.fail(f'{rendered}\nstatements:\n' + '\n'.join(sqls))

    def _assert_table_loaded(self, sqls, identifier, keyword=None, delete=False):
        statements = []
        for sql in sqls:
            statement = _assert_single_statement(sql)
            if identifier in _quoted_identifier_values(statement):
                statements.append(statement)
        keywords = {_first_keyword(statement) for statement in statements}
        if keyword is None:
            self.assertTrue(
                keywords.intersection({'MERGE', 'COPY'}),
                f'{identifier} was not loaded; keywords={sorted(keywords)}')
        else:
            self.assertIn(keyword, keywords,
                          f'{identifier} has no {keyword}; keywords={sorted(keywords)}')
        if delete:
            self.assertIn('DELETE', keywords,
                          f'{identifier} hard-delete did not run; keywords={sorted(keywords)}')


if __name__ == '__main__':
    unittest.main()
