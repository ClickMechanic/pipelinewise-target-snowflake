"""Batch loading must not treat different JSON key types as one primary key.

A numeric primary key and the same digits stored as a string are different
source rows when the stream schema allows both. The loader may emit a bookmark
past those rows only when every one of them was included in the file that the
merge reads. Failing the batch without emitting that bookmark is also safe.
"""

import gzip
import io
import json
import re
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import pyarrow.parquet as pq

from target_snowflake import persist_lines
from target_snowflake.file_format import FileFormatTypes


VICTIM_PAYLOAD = 'victim-row-payload'
ATTACKER_PAYLOAD = 'attacker-row-payload'
OTHER_PAYLOAD = 'other-row-payload'
PAST_BOOKMARK = 'bookmark-past-colliding-rows'

# Placeholders only. These values are never sent to a real account.
CONNECTION_CONFIG = {
    'account': 'placeholder-account',
    'dbname': 'placeholder-db',
    'user': 'placeholder-user',
    'password': 'placeholder-password',
    'warehouse': 'placeholder-warehouse',
    'file_format': 'placeholder_schema.placeholder_format',
    'default_target_schema': 'placeholder_schema',
}


class _Cursor:
    """Stand-in for the Snowflake cursor. Records stage files at PUT time."""

    def __init__(self, staged_files, statements):
        self.sfqid = 'stub-qid'
        self.rowcount = 0
        self._staged_files = staged_files
        self._statements = statements

    def execute(self, query, params=None):
        text = query if isinstance(query, str) else ''
        self._statements.append(text)
        match = re.search(r"file://([^']+)", text)
        if match and text.lstrip().upper().startswith('PUT '):
            path = match.group(1)
            with open(path, 'rb') as handle:
                self._staged_files.append((path, handle.read()))
        return self

    def fetchall(self):
        if self._statements and 'SHOW FILE FORMATS' in self._statements[-1].upper():
            return [{'type': 'CSV'}]
        return []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _Connection:
    def __init__(self, staged_files, statements):
        self._staged_files = staged_files
        self._statements = statements

    def cursor(self, *args, **kwargs):
        return _Cursor(self._staged_files, self._statements)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def _schema_message(stream, key_properties, key_types):
    properties = {
        'payload': {'type': ['null', 'string']},
    }
    for name, types in key_types.items():
        properties[name] = {'type': types}
    return {
        'type': 'SCHEMA',
        'stream': stream,
        'schema': {'type': 'object', 'properties': properties},
        'key_properties': key_properties,
    }


def _record(stream, record):
    return {
        'type': 'RECORD',
        'stream': stream,
        'record': record,
        'time_extracted': '2020-01-01T00:00:00.000000Z',
    }


def _state(stream):
    return {
        'type': 'STATE',
        'value': {'bookmarks': {stream: {'position': PAST_BOOKMARK}}},
    }


def _lines(messages):
    return [json.dumps(message) + '\n' for message in messages]


def _staged_text(staged_files):
    """Decode the files the loader staged for merge, without assuming a key encoding."""
    chunks = []
    for path, data in staged_files:
        payload = gzip.decompress(data) if data[:2] == b'\x1f\x8b' else data
        if payload[:4] == b'PAR1' or '.parquet' in path:
            frame = pq.read_table(io.BytesIO(payload)).to_pandas()
            chunks.append(frame.to_csv(index=False))
        else:
            chunks.append(payload.decode('utf-8'))
    return '\n'.join(chunks)


class _S3Client:
    """Stand-in for the boto3 client. Copies the local merge file instead of uploading it."""

    def __init__(self, staged_files):
        self._staged_files = staged_files

    def upload_file(self, file, bucket, key, ExtraArgs=None):
        with open(file, 'rb') as handle:
            self._staged_files.append((file, handle.read()))

    def delete_object(self, **kwargs):
        return None


def _load(config, messages, file_format_type=None):
    staged_files = []
    statements = []

    def connect(**kwargs):
        return _Connection(staged_files, statements)

    class _Session:
        def __init__(self, *args, **kwargs):
            pass

        def client(self, *args, **kwargs):
            return _S3Client(staged_files)

    stdout = io.StringIO()
    with patch('target_snowflake.db_sync.snowflake.connector.connect', side_effect=connect), \
            patch('target_snowflake.upload_clients.s3_upload_client.boto3.session.Session', _Session):
        with redirect_stdout(stdout):
            persist_lines(config, _lines(messages), file_format_type=file_format_type)
    return _staged_text(staged_files), stdout.getvalue(), statements


class TypeCoercedBatchKeyTests(unittest.TestCase):
    """Integer and string forms of one key must not overwrite each other in a batch."""

    def setUp(self):
        self.config = dict(CONNECTION_CONFIG)

    def assert_bookmark_requires_every_colliding_row(self, staged_text, stdout):
        """The bookmark past the batch is emitted only when every colliding row was staged."""
        bookmark_advanced = PAST_BOOKMARK in stdout
        if not bookmark_advanced:
            return
        self.assertIn(
            VICTIM_PAYLOAD,
            staged_text,
            'bookmark advanced but the earlier primary-key value was not in the merge file',
        )
        self.assertIn(
            ATTACKER_PAYLOAD,
            staged_text,
            'bookmark advanced but the later primary-key value was not in the merge file',
        )
        self.assertIn(
            OTHER_PAYLOAD,
            staged_text,
            'bookmark advanced but an unrelated row from the same batch was not in the merge file',
        )

    def test_integer_and_string_keys_survive_same_batch(self):
        stream = 'src-events'
        messages = [
            _schema_message(
                stream,
                ['id'],
                {'id': ['null', 'integer', 'string']},
            ),
            _record(stream, {'id': 10, 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10', 'payload': ATTACKER_PAYLOAD}),
            _record(stream, {'id': 11, 'payload': OTHER_PAYLOAD}),
            _state(stream),
        ]

        staged_text, stdout, _statements = _load(self.config, messages)
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)

    def test_number_and_string_keys_survive_same_batch(self):
        stream = 'src-events'
        messages = [
            _schema_message(
                stream,
                ['id'],
                {'id': ['null', 'number', 'string']},
            ),
            _record(stream, {'id': 10.5, 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10.5', 'payload': ATTACKER_PAYLOAD}),
            _record(stream, {'id': 11.5, 'payload': OTHER_PAYLOAD}),
            _state(stream),
        ]

        staged_text, stdout, _statements = _load(self.config, messages)
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)

    def test_composite_integer_and_string_keys_survive_same_batch(self):
        stream = 'src-events'
        messages = [
            _schema_message(
                stream,
                ['id', 'region'],
                {
                    'id': ['null', 'integer', 'string'],
                    'region': ['null', 'string'],
                },
            ),
            _record(stream, {'id': 10, 'region': 'east', 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10', 'region': 'east', 'payload': ATTACKER_PAYLOAD}),
            _record(stream, {'id': 10, 'region': 'west', 'payload': OTHER_PAYLOAD}),
            _state(stream),
        ]

        staged_text, stdout, _statements = _load(self.config, messages)
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)

    def test_metadata_column_path_keeps_both_typed_keys(self):
        stream = 'src-events'
        self.config['add_metadata_columns'] = True
        messages = [
            _schema_message(
                stream,
                ['id'],
                {'id': ['null', 'integer', 'string']},
            ),
            _record(stream, {'id': 10, 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10', 'payload': ATTACKER_PAYLOAD}),
            _record(stream, {'id': 11, 'payload': OTHER_PAYLOAD}),
            _state(stream),
        ]

        staged_text, stdout, _statements = _load(self.config, messages)
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)

    def test_hard_delete_path_keeps_both_typed_keys(self):
        stream = 'src-events'
        self.config['hard_delete'] = True
        messages = [
            _schema_message(
                stream,
                ['id'],
                {'id': ['null', 'integer', 'string']},
            ),
            _record(stream, {'id': 10, 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10', 'payload': ATTACKER_PAYLOAD}),
            _record(stream, {'id': 11, 'payload': OTHER_PAYLOAD}),
            _state(stream),
        ]

        staged_text, stdout, _statements = _load(self.config, messages)
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)

    def test_mid_batch_flush_keeps_both_typed_keys(self):
        """Flush triggered by batch size, after the bookmark is already known."""
        stream = 'src-events'
        self.config['batch_size_rows'] = 2
        messages = [
            _schema_message(
                stream,
                ['id'],
                {'id': ['null', 'integer', 'string']},
            ),
            _record(stream, {'id': 10, 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10', 'payload': ATTACKER_PAYLOAD}),
            _state(stream),
            _record(stream, {'id': 11, 'payload': OTHER_PAYLOAD}),
        ]

        staged_text, stdout, _statements = _load(self.config, messages)
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)

    def test_validated_records_keep_both_typed_keys(self):
        stream = 'src-events'
        self.config['validate_records'] = True
        messages = [
            _schema_message(
                stream,
                ['id'],
                {'id': ['null', 'integer', 'string']},
            ),
            _record(stream, {'id': 10, 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10', 'payload': ATTACKER_PAYLOAD}),
            _record(stream, {'id': 11, 'payload': OTHER_PAYLOAD}),
            _state(stream),
        ]

        staged_text, stdout, _statements = _load(self.config, messages)
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)

    def test_parquet_merge_file_keeps_both_typed_keys(self):
        stream = 'src-events'
        # Parquet loads only through a named external stage, which requires a bucket.
        # The unrelated key stays a string so a collapsed batch can still be written.
        self.config['s3_bucket'] = 'placeholder-bucket'
        self.config['stage'] = 'ANALYTICS.LOAD_STAGE'
        self.config['aws_access_key_id'] = 'placeholder-access-key'
        self.config['aws_secret_access_key'] = 'placeholder-secret-key'
        messages = [
            _schema_message(
                stream,
                ['id'],
                {'id': ['null', 'integer', 'string']},
            ),
            _record(stream, {'id': 10, 'payload': VICTIM_PAYLOAD}),
            _record(stream, {'id': '10', 'payload': ATTACKER_PAYLOAD}),
            _record(stream, {'id': '11', 'payload': OTHER_PAYLOAD}),
            _state(stream),
        ]

        try:
            staged_text, stdout, _statements = _load(
                self.config,
                messages,
                file_format_type=FileFormatTypes.PARQUET,
            )
        except (OSError, ValueError, TypeError):
            # A mixed-type column can be rejected while the file is written.
            # That is safe when the bookmark past the batch is not emitted.
            staged_text, stdout = '', ''
        self.assert_bookmark_requires_every_colliding_row(staged_text, stdout)
