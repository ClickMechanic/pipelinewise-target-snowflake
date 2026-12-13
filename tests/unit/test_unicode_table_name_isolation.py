"""Distinct source stream names must not load into one existing Snowflake table.

Python case mapping expands characters such as ß, ﬁ, and ς, so lowercasing and
then uppercasing those table segments yields the same quoted identifier as a
different ASCII name. These tests drive the Singer stdin path through schema
sync and the COPY, MERGE, and hard-delete loaders. They fail while a lookalike
stream can create, alter, stage, or load the table that already holds the
original stream's rows.
"""

import copy
import gzip
import json
import os
import re
import shutil
import tempfile
import unittest
from unittest.mock import patch

import snowflake.connector

import target_snowflake
from target_snowflake.file_format import FileFormatTypes


VICTIM_MARKER = 'victim-marker'
ATTACK_MARKER = 'attacker-marker'

_MUTATION = re.compile(
    r'(?is)^(merge\s+into|copy\s+into|delete\s+from|insert\s+into|'
    r'update|alter\s+table|drop\s+table|truncate\s+table|'
    r'create\s+(?:temp\s+)?table(?:\s+if\s+not\s+exists)?)\s+(\S+)'
)
_PUT = re.compile(r"(?is)^PUT\s+'file://([^']+)'\s+'@([^']+)'")
_STAGE_REF = re.compile(r"@([^\s'()]+)")
_MERGE_COL = re.compile(r'\(\$(\d+)\)\s+("[^"]+")')
_COPY_COLS = re.compile(r'(?is)^copy\s+into\s+\S+\s*\(([^)]*)\)')
_PK_EQ = re.compile(r's\.("[^"]+")\s*=\s*t\.("[^"]+")')
_CREATE_COLS = re.compile(r'"([^"]+)"\s+([A-Za-z0-9_]+)')
_CREATE_PK = re.compile(r'(?is)primary\s+key\s*\(([^)]*)\)')


def _schema(properties, key_properties):
    return {
        'type': 'SCHEMA',
        'schema': {'type': 'object', 'properties': properties},
        'key_properties': key_properties,
    }


def _record(stream, record):
    return {'type': 'RECORD', 'stream': stream, 'record': record}


def _lines(messages):
    return [json.dumps(message) + '\n' for message in messages]


def _decode_csv(path):
    """Read the loader's CSV. Each cell is a JSON value, and missing cells are empty."""
    opener = gzip.open if path.endswith('.gz') else open
    rows = []
    decoder = json.JSONDecoder()
    with opener(path, 'rt', encoding='utf-8') as handle:
        for line in handle:
            line = line.rstrip('\n')
            if line == '':
                continue
            row = []
            index = 0
            while index < len(line):
                if line[index] == ',':
                    row.append(None)
                    index += 1
                    if index == len(line):
                        row.append(None)
                    continue
                value, end = decoder.raw_decode(line, index)
                row.append(value)
                index = end
                if index < len(line) and line[index] == ',':
                    index += 1
                    if index == len(line):
                        row.append(None)
            rows.append(row)
    return rows


class _Cursor:
    def __init__(self, warehouse):
        self.warehouse = warehouse
        self.last_result = []
        self.sfqid = None
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.last_result = self.warehouse.execute(sql)
        self.sfqid = f'qid-{len(self.warehouse.executed)}'
        self.rowcount = len(self.last_result)
        return self

    def fetchall(self):
        return self.last_result


class _Connection:
    def __init__(self, warehouse):
        self.warehouse = warehouse

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self, cursor_class=None):
        return _Cursor(self.warehouse)


class _Warehouse:
    """Applies the loader's own COPY, MERGE, and DELETE statements.

    Metadata queries answer from tables this harness has seen created. The
    statements themselves are the ones DbSync executes; row changes follow the
    MATCHED update / NOT MATCHED insert / delete-where-not-null shape of that SQL.
    """

    def __init__(self):
        self.tables = {}
        self.stages = {}
        self.phase = None
        self.victim_ident = None
        self.victim_stage = None
        self.violations = []
        self.executed = []

    def connect(self, **kwargs):
        return _Connection(self)

    def execute(self, sql):
        text = sql.strip().rstrip(';')
        self.executed.append(text)
        self._note_violation(text)
        folded = text.lower()

        if folded.startswith('start transaction') or folded.startswith('grant '):
            return []
        if folded.startswith('show schemas'):
            return [{'NAME': 'ANALYTICS'}]
        if folded.startswith('show columns') or folded.startswith('show terse tables'):
            return []
        if 'result_scan' in folded and 'column_name' in folded:
            return self._column_rows()
        if 'result_scan' in folded:
            return self._table_rows()
        if folded.startswith('show primary keys'):
            return self._primary_key_rows(text)
        if folded.startswith('create table') or folded.startswith('create temp table'):
            self._create_table(text)
            return []
        if folded.startswith('put '):
            self._put(text)
            return []
        if folded.startswith('remove '):
            self._remove(text)
            return []
        if folded.startswith('merge into'):
            inserted, updated = self._merge(text)
            return [{
                'number of rows inserted': inserted,
                'number of rows updated': updated,
            }]
        if folded.startswith('copy into'):
            inserted = self._copy(text)
            return [{'rows_loaded': inserted}]
        if folded.startswith('delete from'):
            deleted = self._delete(text)
            return [{} for _ in range(deleted)]
        if folded.startswith('alter table'):
            return []
        raise AssertionError(f'Loader SQL was not applied by the test harness: {text}')

    def _note_violation(self, text):
        if self.phase != 'attack' or not self.victim_ident:
            return
        match = _MUTATION.match(text)
        if match and match.group(2) == self.victim_ident:
            self.violations.append(text)
            return
        if self.victim_stage:
            for stage in _STAGE_REF.findall(text):
                stage_name = stage.split('/')[0]
                if stage_name == self.victim_stage:
                    self.violations.append(text)
                    return

    def _create_table(self, text):
        match = _MUTATION.match(text)
        ident = match.group(2)
        columns = {}
        for name, col_type in _CREATE_COLS.findall(text):
            if name.lower() == 'primary':
                continue
            columns[name] = col_type
        pk_match = _CREATE_PK.search(text)
        pks = []
        if pk_match:
            pks = [name.upper() for name in re.findall(r'"([^"]+)"', pk_match.group(1))]
        self.tables[ident] = {
            'columns': columns,
            'pks': pks,
            'rows': [],
        }

    def _column_rows(self):
        rows = []
        for ident, table in self.tables.items():
            schema, table_name = ident.split('.', 1)
            bare = table_name.strip('"')
            for name, col_type in table['columns'].items():
                rows.append({
                    'SCHEMA_NAME': schema.upper(),
                    'TABLE_NAME': bare,
                    'COLUMN_NAME': name,
                    'DATA_TYPE': col_type.upper(),
                })
        return rows

    def _table_rows(self):
        rows = []
        for ident in self.tables:
            schema, table_name = ident.split('.', 1)
            rows.append({
                'SCHEMA_NAME': schema.upper(),
                'TABLE_NAME': table_name.strip('"'),
            })
        return rows

    def _primary_key_rows(self, text):
        ident = self._ident_from_sql(text)
        pks = self.tables.get(ident, {}).get('pks', [])
        return [{'column_name': pk} for pk in pks]

    def _ident_from_sql(self, text):
        match = re.search(r'([A-Za-z_][\w$]*\."[^"]+")', text)
        if not match:
            raise AssertionError(f'No table identifier in SQL: {text}')
        return match.group(1)

    def _put(self, text):
        match = _PUT.match(text.strip())
        if not match:
            raise AssertionError(f'Unrecognized PUT: {text}')
        path, stage = match.group(1), match.group(2)
        key = os.path.basename(path)
        self.stages.setdefault(stage, {})[key] = _decode_csv(path)
        if self.phase == 'victim' and self._rows_have_marker(self.stages[stage][key], VICTIM_MARKER):
            self.victim_stage = stage

    def _remove(self, text):
        match = re.search(r"@([^/\s']+)/(\S+)", text)
        if not match:
            return
        stage, key = match.group(1), match.group(2)
        self.stages.get(stage, {}).pop(key, None)

    def _stage_rows(self, text):
        match = re.search(r"@([^/\s']+)/([^'\s)]+)", text)
        if not match:
            raise AssertionError(f'Staged file not referenced by SQL: {text}')
        stage, key = match.group(1), match.group(2)
        try:
            return self.stages[stage][key]
        except KeyError as exc:
            raise AssertionError(f'Staged file {key} missing from {stage}') from exc

    def _merge(self, text):
        ident = _MUTATION.match(text).group(2)
        table = self.tables[ident]
        columns = [name for _, name in sorted((int(idx), name) for idx, name in _MERGE_COL.findall(text))]
        pk_pairs = _PK_EQ.findall(text)
        inserted = 0
        updated = 0
        for raw in self._stage_rows(text):
            row = {col: raw[pos] if pos < len(raw) else None for pos, col in enumerate(columns)}
            match_at = None
            for index, existing in enumerate(table['rows']):
                if all(existing.get(src) == row.get(dst) for src, dst in pk_pairs):
                    match_at = index
                    break
            if match_at is None:
                table['rows'].append(row)
                inserted += 1
            else:
                table['rows'][match_at].update(row)
                updated += 1
        self._remember_victim(ident, table['rows'])
        return inserted, updated

    def _copy(self, text):
        ident = _MUTATION.match(text).group(2)
        table = self.tables[ident]
        col_match = _COPY_COLS.match(text)
        columns = re.findall(r'"[^"]+"', col_match.group(1))
        for raw in self._stage_rows(text):
            row = {col: raw[pos] if pos < len(raw) else None for pos, col in enumerate(columns)}
            table['rows'].append(row)
        self._remember_victim(ident, table['rows'])
        return len(table['rows'])

    def _delete(self, text):
        ident = _MUTATION.match(text).group(2)
        table = self.tables[ident]
        kept = []
        deleted = 0
        for row in table['rows']:
            deleted_at = None
            for key, value in row.items():
                if key.replace('"', '').upper() == '_SDC_DELETED_AT':
                    deleted_at = value
            if deleted_at is not None:
                deleted += 1
            else:
                kept.append(row)
        table['rows'] = kept
        return deleted

    def _remember_victim(self, ident, rows):
        if self.phase == 'victim' and self._rows_have_marker(rows, VICTIM_MARKER):
            self.victim_ident = ident

    @staticmethod
    def _rows_have_marker(rows, marker):
        for row in rows:
            values = row.values() if isinstance(row, dict) else row
            if marker in values:
                return True
        return False


class UnicodeTableNameIsolationTest(unittest.TestCase):
    """Lookalike stream names must not write the table loaded for the original name."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix='sf-unicode-')
        self.config = {
            'account': 'test-account',
            'dbname': 'test_db',
            'user': 'test_user',
            'password': 'test-password-placeholder',
            'warehouse': 'test_wh',
            'file_format': 'analytics.ff',
            'default_target_schema': 'analytics',
            'temp_dir': self.temp_dir,
        }

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_eszett_merge_does_not_replace_or_insert_into_existing_table(self):
        self._assert_isolated(
            'public-strasse',
            'public-straße',
            key_properties=['id'],
        )

    def test_eszett_in_another_source_schema_does_not_merge_into_existing_table(self):
        self._assert_isolated(
            'public-strasse',
            'other-straße',
            key_properties=['id'],
        )

    def test_three_part_stream_eszett_does_not_merge_into_existing_table(self):
        self._assert_isolated(
            'src-public-strasse',
            'src-public-straße',
            key_properties=['id'],
        )

    def test_multipart_table_segment_eszett_does_not_merge_into_existing_table(self):
        self._assert_isolated(
            'src-public-sales-strasse',
            'src-public-sales-straße',
            key_properties=['id'],
        )

    def test_dot_in_table_segment_eszett_does_not_merge_into_existing_table(self):
        self._assert_isolated(
            'public-stra.sse',
            'public-stra.ße',
            key_properties=['id'],
        )

    def test_ligature_merge_does_not_write_existing_table(self):
        self._assert_isolated(
            'public-file',
            'public-\uFB01le',
            key_properties=['id'],
        )

    def test_final_sigma_merge_does_not_write_existing_table(self):
        self._assert_isolated(
            'public-\u03C3',
            'public-\u03C2',
            key_properties=['id'],
        )

    def test_copy_without_primary_key_does_not_insert_lookalike_rows(self):
        self.config['primary_key_required'] = False
        self._assert_isolated(
            'public-strasse',
            'public-straße',
            key_properties=[],
        )

    def test_hard_delete_does_not_delete_rows_in_existing_table(self):
        self.config['hard_delete'] = True
        self._assert_isolated(
            'public-strasse',
            'public-straße',
            key_properties=['id'],
            attack_deleted=True,
        )

    def test_lookalike_schema_does_not_alter_existing_table_columns(self):
        self._assert_isolated(
            'public-strasse',
            'public-straße',
            key_properties=['id'],
            attack_id_type='string',
        )

    def _assert_isolated(self, victim_stream, attack_stream, key_properties,
                         attack_deleted=False, attack_id_type='integer'):
        warehouse = _Warehouse()
        id_type = {'type': ['integer']}
        city_type = {'type': ['string']}
        victim_properties = {'id': id_type, 'city': city_type}
        attack_properties = {'id': {'type': [attack_id_type]}, 'city': city_type}

        victim_record = {'id': 1, 'city': VICTIM_MARKER}
        attack_records = [
            {'id': 1, 'city': ATTACK_MARKER},
            {'id': 2, 'city': 'attacker-extra'},
        ]
        if attack_deleted:
            attack_records[0]['_sdc_deleted_at'] = '2020-01-01T00:00:00.000000Z'

        self._load(warehouse, 'victim', [
            _schema(victim_properties, key_properties),
            _record(victim_stream, victim_record),
        ], victim_stream)
        self.assertIsNotNone(
            warehouse.victim_ident,
            'Original stream did not load a row. Executed SQL:\n' + '\n'.join(warehouse.executed),
        )
        snapshot = copy.deepcopy(warehouse.tables[warehouse.victim_ident]['rows'])
        stage_snapshot = copy.deepcopy(warehouse.stages.get(warehouse.victim_stage, {}))
        files_before = self._temp_files()

        attack_messages = [
            _schema(attack_properties, key_properties),
            *[_record(attack_stream, record) for record in attack_records],
        ]
        attack_error = None
        try:
            self._load(warehouse, 'attack', attack_messages, attack_stream)
        except Exception as exc:  # noqa: BLE001 - refusal is an acceptable fix
            attack_error = exc

        self.assertEqual(
            warehouse.violations,
            [],
            'Lookalike stream wrote the existing table or its stage '
            f'({warehouse.victim_ident}):\n' + '\n'.join(warehouse.violations),
        )
        self.assertEqual(
            warehouse.tables[warehouse.victim_ident]['rows'],
            snapshot,
            'Rows loaded for the original stream changed after the lookalike stream. '
            f'Refusal was: {attack_error!r}',
        )
        self.assertEqual(
            warehouse.stages.get(warehouse.victim_stage, {}),
            stage_snapshot,
            'Lookalike data remained staged on the existing table.',
        )
        self.assertEqual(
            self._temp_files(),
            files_before,
            'Lookalike load left files behind.',
        )

    def _load(self, warehouse, phase, messages, stream):
        warehouse.phase = phase
        messages[0]['stream'] = stream
        config = dict(self.config)
        with patch.object(snowflake.connector, 'connect', warehouse.connect):
            target_snowflake.persist_lines(
                config,
                _lines(messages),
                table_cache=None,
                file_format_type=FileFormatTypes.CSV,
            )

    def _temp_files(self):
        found = []
        for root, _dirs, files in os.walk(self.temp_dir):
            for name in files:
                found.append(os.path.relpath(os.path.join(root, name), self.temp_dir))
        return sorted(found)
