"""Archive metadata must not abort a sync when names or key values are not ASCII.

Load-file archival copies stream schema names, table names, incremental-key
names, and incremental-key values into S3 user metadata. The S3 client rejects
metadata that is not US-ASCII. These tests drive persist_lines, the function
the CLI uses for singer input, through the real archive copy. Snowflake SQL and
the stage upload are not part of that copy, so those two calls are recorded and
not sent to a warehouse. The S3 client's parameter check still runs; only the
HTTP transport is answered locally, after that check.
"""

import io
import json
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone

from botocore.awsrequest import AWSResponse

from target_snowflake import persist_lines
from target_snowflake.db_sync import DbSync
from target_snowflake.file_format import FileFormatTypes
from target_snowflake.upload_clients.s3_upload_client import S3UploadClient


LATER_STREAM = 'public-later_table'
STAGE_KEY = 'stage-prefix/batch.csv.gz'


def _config(archive):
    return {
        'account': 'placeholder-account',
        'dbname': 'placeholder-db',
        'user': 'placeholder-user',
        'password': 'placeholder',
        'warehouse': 'placeholder-warehouse',
        's3_bucket': 'placeholder-bucket',
        'stage': 'placeholder_schema.placeholder_stage',
        'file_format': 'placeholder_schema.placeholder_format',
        'default_target_schema': 'placeholder_schema',
        'aws_access_key_id': 'placeholder-access-key',
        'aws_secret_access_key': 'placeholder-secret-key',
        'archive_load_files': archive,
        'tap_id': 'placeholder-tap',
        'batch_size_rows': 1,
        'parallelism': 1,
    }


def _schema(stream, properties, key_properties, bookmark_properties):
    body = {
        'type': 'SCHEMA',
        'stream': stream,
        'schema': {'type': 'object', 'properties': properties},
        'key_properties': key_properties,
    }
    if bookmark_properties is not None:
        body['bookmark_properties'] = bookmark_properties
    return body


def _lines(stream, properties, key_properties, bookmark_properties, record):
    """One stream that flushes immediately, then a second ASCII stream."""
    later_properties = {
        'id': {'type': ['integer']},
        'note': {'type': ['null', 'string']},
    }
    state_after_first = {
        'type': 'STATE',
        'value': {'bookmarks': {stream: {'version': 1}}},
    }
    state_after_second = {
        'type': 'STATE',
        'value': {'bookmarks': {
            stream: {'version': 1},
            LATER_STREAM: {'version': 1},
        }},
    }
    messages = [
        _schema(stream, properties, key_properties, bookmark_properties),
        state_after_first,
        {'type': 'RECORD', 'stream': stream, 'record': record},
        _schema(LATER_STREAM, later_properties, ['id'], ['id']),
        state_after_second,
        {'type': 'RECORD', 'stream': LATER_STREAM, 'record': {'id': 1, 'note': 'ok'}},
    ]
    return [json.dumps(message) for message in messages]


def _bookmarks(stdout):
    found = {}
    for line in stdout.splitlines():
        text = line.strip()
        if not text.startswith('{'):
            continue
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            found.update(payload.get('bookmarks') or {})
    return found


class TestArchiveMetadataSurvivesNonAscii(unittest.TestCase):
    """A non-ASCII archive field must not drop later streams or their bookmarks."""

    def setUp(self):
        self.loaded = []
        self.s3_operations = []
        self._original_create = S3UploadClient._create_s3_client
        self._original_load = DbSync.load_file
        self._original_put = DbSync.put_to_stage
        self._original_schema = DbSync.create_schema_if_not_exists
        self._original_sync = DbSync.sync_table
        original_create = self._original_create
        operations = self.s3_operations

        def load_file(db_sync, s3_key, count, size_bytes):
            self.loaded.append(db_sync.stream_schema_message['stream'])

        def put_to_stage(db_sync, file, stream, count, temp_dir=None):
            return STAGE_KEY

        def create_stubbed_client(upload_client, config=None):
            # Parameter validation still runs. This only answers the HTTP call.
            client = original_create(upload_client, config)

            def respond(model, **kwargs):
                operations.append(model.name)
                if model.name == 'HeadObject':
                    body = {'Metadata': {}}
                elif model.name == 'CopyObject':
                    body = {
                        'CopyObjectResult': {
                            'ETag': '"archive"',
                            'LastModified': datetime.now(timezone.utc),
                        }
                    }
                else:
                    body = {}
                return AWSResponse(None, 200, {}, None), body

            client.meta.events.register('before-call.s3', respond)
            return client

        S3UploadClient._create_s3_client = create_stubbed_client
        DbSync.load_file = load_file
        DbSync.put_to_stage = put_to_stage
        DbSync.create_schema_if_not_exists = lambda db_sync: None
        DbSync.sync_table = lambda db_sync: None

    def tearDown(self):
        S3UploadClient._create_s3_client = self._original_create
        DbSync.load_file = self._original_load
        DbSync.put_to_stage = self._original_put
        DbSync.create_schema_if_not_exists = self._original_schema
        DbSync.sync_table = self._original_sync

    def _run(self, lines, archive):
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            persist_lines(
                _config(archive),
                lines,
                table_cache=[],
                file_format_type=FileFormatTypes.CSV,
            )
        return _bookmarks(stdout.getvalue())

    def _assert_following_stream_committed(self, bookmarks):
        self.assertIn(LATER_STREAM, self.loaded)
        self.assertIn(LATER_STREAM, bookmarks)

    def test_ascii_stream_archives_and_following_stream_is_committed(self):
        lines = _lines(
            'public-orders',
            {
                'id': {'type': ['integer']},
                'label': {'type': ['null', 'string']},
            },
            ['id'],
            ['id'],
            {'id': 1, 'label': 'alpha'},
        )
        bookmarks = self._run(lines, archive=True)
        self._assert_following_stream_committed(bookmarks)
        self.assertIn('public-orders', self.loaded)
        self.assertIn('CopyObject', self.s3_operations)

    def test_non_ascii_table_name_does_not_abort_following_stream(self):
        lines = _lines(
            'public-caf\u00e9_orders',
            {'id': {'type': ['integer']}},
            ['id'],
            None,
            {'id': 1},
        )
        bookmarks = self._run(lines, archive=True)
        self._assert_following_stream_committed(bookmarks)

    def test_non_ascii_schema_name_does_not_abort_following_stream(self):
        lines = _lines(
            'sch\u00e9ma-orders',
            {'id': {'type': ['integer']}},
            ['id'],
            None,
            {'id': 1},
        )
        bookmarks = self._run(lines, archive=True)
        self._assert_following_stream_committed(bookmarks)

    def test_non_ascii_incremental_key_name_does_not_abort_following_stream(self):
        lines = _lines(
            'public-orders',
            {
                'id': {'type': ['integer']},
                'libell\u00e9': {'type': ['null', 'string']},
            },
            ['id'],
            ['libell\u00e9'],
            {'id': 1, 'libell\u00e9': 'alpha'},
        )
        bookmarks = self._run(lines, archive=True)
        self._assert_following_stream_committed(bookmarks)

    def test_non_ascii_incremental_key_value_does_not_abort_following_stream(self):
        lines = _lines(
            'public-orders',
            {
                'id': {'type': ['integer']},
                'label': {'type': ['null', 'string']},
            },
            ['id'],
            ['label'],
            {'id': 1, 'label': 'caf\u00e9'},
        )
        bookmarks = self._run(lines, archive=True)
        self._assert_following_stream_committed(bookmarks)

    def test_non_ascii_table_without_archival_still_commits_following_stream(self):
        lines = _lines(
            'public-caf\u00e9_orders',
            {'id': {'type': ['integer']}},
            ['id'],
            None,
            {'id': 1},
        )
        bookmarks = self._run(lines, archive=False)
        self._assert_following_stream_committed(bookmarks)
        self.assertNotIn('CopyObject', self.s3_operations)
