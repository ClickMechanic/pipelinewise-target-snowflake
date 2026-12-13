"""Archival bookmark tracking must not abort a load.

When archive_load_files is on, persist_lines tracks min/max of the stream
bookmark with ordinary comparisons. A null or a differently typed bookmark
value is attacker-controlled column data on a RECORD message. Those values
must not raise out of the load, and every row already accepted into the
batch — including rows from other streams — must still be handed to the
file writer that feeds the warehouse load.
"""

import copy
import json
import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from target_snowflake.db_sync import DbSync
from target_snowflake.file_formats import csv as csv_format
import target_snowflake


def _schema_message(stream, bookmark, bookmark_schema):
    return {
        'type': 'SCHEMA',
        'stream': stream,
        'schema': {
            'type': 'object',
            'properties': {
                'id': {'type': ['integer']},
                bookmark: bookmark_schema,
            },
        },
        'key_properties': ['id'],
        'bookmark_properties': [bookmark],
    }


def _record_message(stream, record):
    return {
        'type': 'RECORD',
        'stream': stream,
        'record': record,
        'version': 1,
        'time_extracted': '2020-01-02T00:00:00.000000Z',
    }


def _lines(*messages):
    return [json.dumps(message) for message in messages]


class TestArchiveBookmarkComparisonDoesNotAbortLoad(unittest.TestCase):
    """Null and mixed-type bookmarks must not stop the warehouse load."""

    def setUp(self):
        self.config = {
            'tap_id': 'test_tap',
            'archive_load_files': True,
            's3_bucket': 'dummy_bucket',
            'default_target_schema': 'analytics',
        }
        self._temp_files = []

    def tearDown(self):
        for path in self._temp_files:
            if os.path.exists(path):
                os.remove(path)

    def _load_rows(self, lines, flatten_schema):
        """Run persist_lines and return the record dicts passed to the file writer.

        DbSync is replaced only at the Snowflake/S3 boundary. Bookmark tracking,
        batching, and flush_streams stay on the real loader path. The file writer
        is the real CSV writer so the rows that would be uploaded are the rows
        the loader actually flushed.
        """
        captured = []
        holder = SimpleNamespace(
            stream_schema_message={'key_properties': ['id']},
            flatten_schema=flatten_schema,
            data_flattening_max_level=0,
        )

        def records_to_file(records, schema, **kwargs):
            captured.append(copy.deepcopy(records))
            path = csv_format.records_to_file(records, schema, **kwargs)
            self._temp_files.append(path)
            return path

        with patch('target_snowflake.os.remove'), patch('target_snowflake.DbSync') as db_sync_mock:
            instance = db_sync_mock.return_value
            instance.create_schema_if_not_exists.return_value = None
            instance.sync_table.return_value = None
            instance.data_flattening_max_level = 0
            instance.flatten_schema = flatten_schema
            instance.record_primary_key_string.side_effect = (
                lambda record: DbSync.record_primary_key_string(holder, record)
            )
            instance.put_to_stage.return_value = 'stage/batch.csv.gz'
            instance.file_format.formatter.records_to_file.side_effect = records_to_file

            target_snowflake.persist_lines(self.config, lines)

            self.assertGreaterEqual(
                instance.load_file.call_count,
                1,
                'buffered rows must be loaded into the warehouse',
            )

        rows = []
        for batch in captured:
            rows.extend(batch.values())
        return rows

    def _assert_rows_loaded(self, rows, expected):
        actual = {(row.get('id'), row.get('marker')) for row in rows}
        missing = set(expected) - actual
        self.assertFalse(
            missing,
            f'records were not loaded after bookmark tracking: missing {missing}, loaded {actual}',
        )

    def test_null_datetime_bookmark_after_value_still_loads_every_buffered_stream(self):
        """A null bookmark after a real one must not discard this stream or any other."""
        bookmark_schema = {'type': ['null', 'string'], 'format': 'date-time'}
        orders = 'src-orders'
        customers = 'src-customers'
        lines = _lines(
            _schema_message(orders, 'updated_at', bookmark_schema),
            _schema_message(customers, 'updated_at', bookmark_schema),
            _record_message(customers, {
                'id': 101,
                'updated_at': '2020-01-03T00:00:00.000000Z',
                'marker': 'customers-before',
            }),
            _record_message(orders, {
                'id': 1,
                'updated_at': '2020-01-01T00:00:00.000000Z',
                'marker': 'orders-value',
            }),
            _record_message(orders, {
                'id': 2,
                'updated_at': None,
                'marker': 'orders-null',
            }),
            _record_message(customers, {
                'id': 102,
                'updated_at': '2020-01-04T00:00:00.000000Z',
                'marker': 'customers-after',
            }),
        )
        flatten_schema = {
            'id': {'type': ['integer']},
            'updated_at': bookmark_schema,
            'marker': {'type': ['null', 'string']},
        }

        rows = self._load_rows(lines, flatten_schema)

        self._assert_rows_loaded(rows, {
            (1, 'orders-value'),
            (2, 'orders-null'),
            (101, 'customers-before'),
            (102, 'customers-after'),
        })

    def test_null_integer_bookmark_after_value_still_loads_the_batch(self):
        """A nullable numeric replication key follows the same min/max updates."""
        bookmark_schema = {'type': ['null', 'integer']}
        stream = 'src-events'
        lines = _lines(
            _schema_message(stream, 'seq', bookmark_schema),
            _record_message(stream, {'id': 1, 'seq': 10, 'marker': 'seq-value'}),
            _record_message(stream, {'id': 2, 'seq': None, 'marker': 'seq-null'}),
        )
        flatten_schema = {
            'id': {'type': ['integer']},
            'seq': bookmark_schema,
            'marker': {'type': ['null', 'string']},
        }

        rows = self._load_rows(lines, flatten_schema)

        self._assert_rows_loaded(rows, {
            (1, 'seq-value'),
            (2, 'seq-null'),
        })

    def test_string_bookmark_then_integer_still_loads_the_batch(self):
        """Mixed JSON types on the bookmark column must not abort the load."""
        bookmark_schema = {'type': ['null', 'string', 'integer']}
        stream = 'src-events'
        lines = _lines(
            _schema_message(stream, 'seq', bookmark_schema),
            _record_message(stream, {'id': 1, 'seq': '2020-01-01T00:00:00Z', 'marker': 'seq-string'}),
            _record_message(stream, {'id': 2, 'seq': 15, 'marker': 'seq-integer'}),
        )
        flatten_schema = {
            'id': {'type': ['integer']},
            'seq': bookmark_schema,
            'marker': {'type': ['null', 'string']},
        }

        rows = self._load_rows(lines, flatten_schema)

        self._assert_rows_loaded(rows, {
            (1, 'seq-string'),
            (2, 'seq-integer'),
        })

    def test_integer_bookmark_then_string_still_loads_the_batch(self):
        """The opposite mixed-type order hits the same comparisons."""
        bookmark_schema = {'type': ['null', 'string', 'integer']}
        stream = 'src-events'
        lines = _lines(
            _schema_message(stream, 'seq', bookmark_schema),
            _record_message(stream, {'id': 1, 'seq': 15, 'marker': 'seq-integer'}),
            _record_message(stream, {'id': 2, 'seq': '2020-01-01T00:00:00Z', 'marker': 'seq-string'}),
        )
        flatten_schema = {
            'id': {'type': ['integer']},
            'seq': bookmark_schema,
            'marker': {'type': ['null', 'string']},
        }

        rows = self._load_rows(lines, flatten_schema)

        self._assert_rows_loaded(rows, {
            (1, 'seq-integer'),
            (2, 'seq-string'),
        })

    def test_null_bookmark_before_value_still_loads_the_batch(self):
        """A null that arrives before any tracked value is still part of the batch."""
        bookmark_schema = {'type': ['null', 'string'], 'format': 'date-time'}
        stream = 'src-orders'
        lines = _lines(
            _schema_message(stream, 'updated_at', bookmark_schema),
            _record_message(stream, {'id': 1, 'updated_at': None, 'marker': 'orders-null'}),
            _record_message(stream, {
                'id': 2,
                'updated_at': '2020-01-01T00:00:00.000000Z',
                'marker': 'orders-value',
            }),
        )
        flatten_schema = {
            'id': {'type': ['integer']},
            'updated_at': bookmark_schema,
            'marker': {'type': ['null', 'string']},
        }

        rows = self._load_rows(lines, flatten_schema)

        self._assert_rows_loaded(rows, {
            (1, 'orders-null'),
            (2, 'orders-value'),
        })
