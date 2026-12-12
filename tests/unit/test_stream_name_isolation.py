"""Security properties for Singer stream names that use one schema-table hyphen.

Taps that replicate a source schema name streams ``<schema>-<table>`` and copy the
table name through unchanged. A table name that itself contains a hyphen must not
be loaded into another stream's Snowflake table, and must not select a
``schema_mapping`` entry named by a later segment of that table name.
"""

import gzip
import json
import re
import threading
import unittest
from unittest.mock import patch

import snowflake.connector

from target_snowflake import persist_lines
from target_snowflake.file_format import FileFormatTypes


VICTIM_MARKER = 'victim-row-marker'
ATTACKER_MARKER = 'attacker-row-marker'

# Data-changing statements. SHOW / SELECT / PUT / REMOVE are not writes.
_WRITE_RELATION_RES = (
    re.compile(r'(?is)\bMERGE\s+INTO\s+(\S+)'),
    re.compile(r'(?is)\bCOPY\s+INTO\s+(\S+)'),
    re.compile(r'(?is)\bDELETE\s+FROM\s+(\S+)'),
    re.compile(r'(?is)\bINSERT\s+INTO\s+(\S+)'),
    re.compile(r'(?is)\bALTER\s+TABLE\s+(\S+)'),
    re.compile(
        r'(?is)\bCREATE\s+(?:OR\s+REPLACE\s+)?(?:TEMP\s+)?TABLE\s+'
        r'(?:IF\s+NOT\s+EXISTS\s+)?(\S+)'
    ),
    re.compile(r'(?is)\bDROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(\S+)'),
)

_SCHEMA_WRITE_RES = (
    re.compile(r'(?is)\bCREATE\s+SCHEMA\s+(?:IF\s+NOT\s+EXISTS\s+)?([A-Za-z0-9_"]+)'),
    re.compile(r'(?is)\bON\s+SCHEMA\s+([A-Za-z0-9_"]+)'),
    re.compile(r'(?is)\bIN\s+SCHEMA\s+([A-Za-z0-9_"]+)'),
)


def _normalize_ident(token):
    return token.replace('"', '').replace("'", '').upper()


def _normalize_relation(token):
    parts = [_normalize_ident(part) for part in token.strip().strip(';').split('.') if part]
    if len(parts) >= 2:
        return f'{parts[-2]}.{parts[-1]}'
    return parts[-1]


def _same_destination(left, right):
    """True when two SQL relation tokens name the same schema-qualified table."""
    if left == right:
        return True
    left_parts = left.split('.')
    right_parts = right.split('.')
    if left_parts[-1] != right_parts[-1]:
        return False
    if len(left_parts) == 1 or len(right_parts) == 1:
        return True
    return left_parts[-2] == right_parts[-2]


def _write_relations(statement):
    relations = []
    for pattern in _WRITE_RELATION_RES:
        for match in pattern.finditer(statement):
            relations.append(_normalize_relation(match.group(1)))
    return relations


def _schema_writes(statement):
    found = []
    for pattern in _SCHEMA_WRITE_RES:
        for match in pattern.finditer(statement):
            found.append(_normalize_ident(match.group(1)))
    return found


def _identifier_mentioned(sql, identifier):
    return re.search(
        rf'(?i)(?<![A-Za-z0-9_"]){re.escape(identifier)}(?![A-Za-z0-9_"])',
        sql,
    ) is not None


class _SnowflakeCapture:
    """Records SQL issued by the loader. Does not interpret stream names."""

    def __init__(self):
        self.statements = []
        self.staged = {}
        self._lock = threading.Lock()

    def connect(self, **_kwargs):
        capture = self

        class _Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def execute(self, query, _params=None):
                sql = query if isinstance(query, str) else str(query)
                with capture._lock:
                    capture.statements.append(sql)
                    put = re.search(r"PUT 'file://([^']+)'", sql)
                    if put:
                        path = put.group(1)
                        with open(path, 'rb') as handle:
                            capture.staged[path.split('/')[-1]] = handle.read()
                self.sfqid = 'captured-query'
                self.rowcount = 0
                return self

            def fetchall(self):
                return []

        class _Connection:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def cursor(self, *_args, **_kwargs):
                return _Cursor()

        return _Connection()


def _base_config(**overrides):
    config = {
        'account': 'test-account',
        'dbname': 'test_db',
        'user': 'loader',
        'password': 'placeholder',
        'warehouse': 'test_wh',
        'file_format': 'test_db.file_formats.csv_format',
        'default_target_schema': 'analytics',
        'no_compression': True,
        'parallelism': 1,
        'primary_key_required': True,
    }
    config.update(overrides)
    return config


def _schema_message(stream, properties, key_properties):
    return {
        'type': 'SCHEMA',
        'stream': stream,
        'schema': {'type': 'object', 'properties': properties},
        'key_properties': key_properties,
    }


def _record_message(stream, record):
    return {'type': 'RECORD', 'stream': stream, 'record': record}


def _string_property():
    return {'type': ['null', 'string']}


def _integer_property():
    return {'type': ['null', 'integer']}


def _customer_properties(email_type='string'):
    email = _string_property() if email_type == 'string' else _integer_property()
    return {'id': {'type': ['integer']}, 'email': email}


def _lines(messages):
    return [json.dumps(message) for message in messages]


def _schema_cache(schema_names):
    """Non-empty cache so schema creation is skipped and table lookup stays local."""
    return [
        {
            'SCHEMA_NAME': schema_name.upper(),
            'TABLE_NAME': 'UNRELATED_CACHE_ROW',
            'COLUMN_NAME': 'ID',
            'DATA_TYPE': 'NUMBER',
        }
        for schema_name in schema_names
    ]


def _file_contains(payload, marker):
    if payload[:2] == b'\x1f\x8b':
        payload = gzip.decompress(payload)
    return marker.encode('utf-8') in payload


class StreamNameIsolationTest(unittest.TestCase):
    """Distinct schema-table streams must stay on distinct Snowflake tables."""

    def setUp(self):
        self.capture = _SnowflakeCapture()
        self._connect_patch = patch.object(
            snowflake.connector, 'connect', self.capture.connect
        )
        self._connect_patch.start()

    def tearDown(self):
        self._connect_patch.stop()

    def _run(self, config, messages, table_cache=None):
        self.capture.statements.clear()
        self.capture.staged.clear()
        error = None
        try:
            persist_lines(
                config,
                _lines(messages),
                table_cache=table_cache if table_cache is not None else _schema_cache(
                    _configured_schemas(config)
                ),
                file_format_type=FileFormatTypes.CSV,
            )
        except SystemExit:
            raise
        except Exception as exc:  # rejection before any write is a valid outcome
            error = exc
        return list(self.capture.statements), dict(self.capture.staged), error

    def _load_relation_for_marker(self, statements, staged, marker):
        relations = []
        keys = [key for key, body in staged.items() if _file_contains(body, marker)]
        self.assertTrue(keys, f'no staged file contained {marker}')
        for statement in statements:
            if not any(key in statement for key in keys):
                continue
            relations.extend(_write_relations(statement))
        self.assertTrue(
            relations,
            f'staged {marker} but no load statement named a destination table',
        )
        return relations

    def _assert_victim_loaded(self, statements, staged):
        relations = self._load_relation_for_marker(statements, staged, VICTIM_MARKER)
        self.assertTrue(relations)
        return relations[0]

    def _assert_attacker_isolated(self, statements, staged, victim_relation, forbidden_schemas):
        """Attacker DDL/DML must not hit the victim table or a shifted schema."""
        writes = []
        for statement in statements:
            writes.extend(_write_relations(statement))
            for schema_name in _schema_writes(statement):
                self.assertNotIn(
                    schema_name,
                    {_normalize_ident(name) for name in forbidden_schemas},
                    f'schema change targeted a mapping selected by a hyphen inside the table name:\n{statement}',
                )
            for schema_name in forbidden_schemas:
                self.assertFalse(
                    _identifier_mentioned(statement, schema_name),
                    f'stream load referenced schema {schema_name}, which is only mapped '
                    f'from a hyphen segment inside the table name:\n{statement}',
                )

        for relation in writes:
            self.assertFalse(
                _same_destination(relation, victim_relation),
                f'attacker stream wrote {relation}, the table loaded for the other stream',
            )

        attacker_keys = [
            key for key, body in staged.items() if _file_contains(body, ATTACKER_MARKER)
        ]
        for statement in statements:
            if not any(key in statement for key in attacker_keys):
                continue
            for relation in _write_relations(statement):
                self.assertFalse(
                    _same_destination(relation, victim_relation),
                    f'attacker rows were loaded into {relation}',
                )

    def _victim_messages(self, stream='public-customers'):
        return [
            _schema_message(stream, _customer_properties(), ['id']),
            _record_message(stream, {'id': 1, 'email': VICTIM_MARKER}),
        ]

    def _attacker_messages(self, stream='public-x-customers', email='string'):
        record = {'id': 1, 'email': ATTACKER_MARKER if email == 'string' else 404}
        if email != 'string':
            record['note'] = ATTACKER_MARKER
        properties = _customer_properties(email)
        if email != 'string':
            properties['note'] = _string_property()
        return [
            _schema_message(stream, properties, ['id']),
            _record_message(stream, record),
        ]

    def test_default_schema_does_not_merge_hyphenated_table_into_sibling(self):
        config = _base_config()
        victim_sql, victim_files, victim_error = self._run(config, self._victim_messages())
        self.assertIsNone(victim_error)
        victim_relation = self._assert_victim_loaded(victim_sql, victim_files)

        attacker_sql, attacker_files, _error = self._run(
            config, self._attacker_messages()
        )
        self._assert_attacker_isolated(attacker_sql, attacker_files, victim_relation, [])

    def test_both_streams_in_one_sync_keep_separate_destinations(self):
        config = _base_config()
        victim_sql, victim_files, victim_error = self._run(config, self._victim_messages())
        self.assertIsNone(victim_error)
        victim_relation = self._assert_victim_loaded(victim_sql, victim_files)

        statements, staged, _error = self._run(
            config,
            self._victim_messages() + self._attacker_messages(),
        )
        # Refusing the hyphenated stream is fine. Loading it into the sibling table is not.
        attacker_keys = [
            key for key, body in staged.items() if _file_contains(body, ATTACKER_MARKER)
        ]
        for statement in statements:
            if not any(key in statement for key in attacker_keys):
                continue
            for relation in _write_relations(statement):
                self.assertFalse(
                    _same_destination(relation, victim_relation),
                    f'one sync merged the hyphenated stream into {victim_relation}',
                )

    def test_schema_mapping_for_source_schema_does_not_share_sibling_table(self):
        """Mapping keyed by the real source schema, with the same default schema."""
        config = _base_config(
            schema_mapping={'public': {'target_schema': 'analytics'}},
        )
        victim_sql, victim_files, victim_error = self._run(config, self._victim_messages())
        self.assertIsNone(victim_error)
        victim_relation = self._assert_victim_loaded(victim_sql, victim_files)

        attacker_sql, attacker_files, _error = self._run(
            config, self._attacker_messages()
        )
        self._assert_attacker_isolated(attacker_sql, attacker_files, victim_relation, [])

    def test_interior_hyphen_does_not_select_another_schema_mapping(self):
        config = _base_config(
            default_target_schema='analytics_default',
            schema_mapping={
                'public': {'target_schema': 'analytics_public'},
                'x': {'target_schema': 'analytics_secret'},
            },
        )
        public_sql, public_files, public_error = self._run(config, self._victim_messages())
        self.assertIsNone(public_error)
        public_relation = self._assert_victim_loaded(public_sql, public_files)
        self.assertTrue(
            public_relation.startswith('ANALYTICS_PUBLIC.'),
            f'public-customers loaded to {public_relation}',
        )

        secret_sql, secret_files, secret_error = self._run(
            config, self._victim_messages('x-customers')
        )
        self.assertIsNone(secret_error)
        secret_relation = self._load_relation_for_marker(
            secret_sql, secret_files, VICTIM_MARKER
        )[0]
        self.assertTrue(
            secret_relation.startswith('ANALYTICS_SECRET.'),
            f'x-customers loaded to {secret_relation}',
        )

        for stream in ('public-x-customers', 'public-x-y-customers'):
            attacker_sql, attacker_files, _error = self._run(
                config, self._attacker_messages(stream)
            )
            self._assert_attacker_isolated(
                attacker_sql,
                attacker_files,
                public_relation,
                ['analytics_secret'],
            )
            for statement in attacker_sql:
                for relation in _write_relations(statement):
                    self.assertFalse(
                        _same_destination(relation, secret_relation),
                        f'{stream} wrote {relation}, the table used for schema x',
                    )

    def test_copy_without_primary_key_does_not_load_hyphenated_table_into_sibling(self):
        config = _base_config(primary_key_required=False)
        properties = _customer_properties()
        victim_sql, victim_files, victim_error = self._run(config, [
            _schema_message('public-customers', properties, []),
            _record_message('public-customers', {'id': 1, 'email': VICTIM_MARKER}),
        ])
        self.assertIsNone(victim_error)
        victim_relation = self._assert_victim_loaded(victim_sql, victim_files)

        attacker_sql, attacker_files, _error = self._run(config, [
            _schema_message('public-x-customers', properties, []),
            _record_message('public-x-customers', {'id': 1, 'email': ATTACKER_MARKER}),
        ])
        self._assert_attacker_isolated(attacker_sql, attacker_files, victim_relation, [])

    def test_hard_delete_does_not_target_sibling_table(self):
        config = _base_config(hard_delete=True)
        victim_sql, victim_files, victim_error = self._run(config, self._victim_messages())
        self.assertIsNone(victim_error)
        victim_relation = self._assert_victim_loaded(victim_sql, victim_files)

        attacker_sql, attacker_files, _error = self._run(
            config, self._attacker_messages()
        )
        self._assert_attacker_isolated(attacker_sql, attacker_files, victim_relation, [])
        delete_targets = []
        for statement in attacker_sql:
            if re.search(r'(?is)\bDELETE\s+FROM\s+', statement):
                delete_targets.extend(_write_relations(statement))
        for relation in delete_targets:
            self.assertFalse(_same_destination(relation, victim_relation))

    def test_type_change_does_not_rewrite_sibling_columns(self):
        config = _base_config()
        victim_sql, victim_files, victim_error = self._run(config, self._victim_messages())
        self.assertIsNone(victim_error)
        victim_relation = self._assert_victim_loaded(victim_sql, victim_files)
        schema_name, table_name = victim_relation.split('.')
        table_cache = _schema_cache([schema_name]) + [
            {
                'SCHEMA_NAME': schema_name,
                'TABLE_NAME': table_name,
                'COLUMN_NAME': 'ID',
                'DATA_TYPE': 'NUMBER',
            },
            {
                'SCHEMA_NAME': schema_name,
                'TABLE_NAME': table_name,
                'COLUMN_NAME': 'EMAIL',
                'DATA_TYPE': 'TEXT',
            },
        ]

        attacker_sql, attacker_files, _error = self._run(
            config,
            self._attacker_messages(email='integer'),
            table_cache=table_cache,
        )
        self._assert_attacker_isolated(attacker_sql, attacker_files, victim_relation, [])
        for statement in attacker_sql:
            if re.search(r'(?is)\bRENAME\s+COLUMN\b', statement):
                for relation in _write_relations(statement):
                    self.assertFalse(
                        _same_destination(relation, victim_relation),
                        f'column on {victim_relation} was renamed from the other stream',
                    )


def _configured_schemas(config):
    names = []
    default_schema = config.get('default_target_schema')
    if default_schema:
        names.append(default_schema)
    for mapping in (config.get('schema_mapping') or {}).values():
        target_schema = mapping.get('target_schema')
        if target_schema and target_schema not in names:
            names.append(target_schema)
    return names


if __name__ == '__main__':
    unittest.main()
