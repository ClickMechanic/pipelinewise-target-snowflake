"""A single Singer line must not abort the loader.

Messages arrive on standard input from upstream taps. Record bodies are data
from the systems being replicated. Nesting that the JSON parser rejects, or
that exhausts the interpreter while a message is being parsed, has to stay
inside that line: streams later in the same invocation must still be loaded.
"""

import io
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

import snowflake.connector

import target_snowflake
from target_snowflake.db_sync import DbSync
from target_snowflake.file_format import FileFormatTypes


def _depth_exceeding_parser(opener, closer):
    """Smallest exponential depth at which the stdlib parser raises RecursionError.

    The loader is fed a document at least this deep. A fix that still calls the
    recursive parser has to survive that error; a fix that can parse the
    document has to finish the rest of the batch anyway.
    """
    depth = 1
    while depth < 1_000_000:
        document = opener * depth + '1' + closer * depth
        try:
            json.loads(document)
        except RecursionError:
            return depth
        depth *= 2
    raise AssertionError('stdlib JSON parser accepted an extremely nested document')


def _schema_line(stream, properties):
    return json.dumps({
        'type': 'SCHEMA',
        'stream': stream,
        'schema': {'type': 'object', 'properties': properties},
        'key_properties': ['id'],
    })


def _record_line(stream, record):
    return json.dumps({
        'type': 'RECORD',
        'stream': stream,
        'record': record,
    })


def _nested_record_line(stream, record_id, nested_json):
    """RECORD whose `doc` value is already-serialized nested JSON."""
    return (
        '{"type":"RECORD","stream":"' + stream + '",'
        '"record":{"id":' + str(record_id) + ',"doc":' + nested_json + '}}'
    )


def _customer_and_order_lines(malicious_line):
    """Two streams, with the malicious line after the first record and before the second stream."""
    id_prop = {'type': ['null', 'integer']}
    return [
        _schema_line('customers', {'id': id_prop, 'doc': {'type': ['null', 'object', 'array']}}),
        _record_line('customers', {'id': 1}),
        malicious_line,
        _schema_line('orders', {'id': id_prop, 'amount': id_prop}),
        _record_line('orders', {'id': 7, 'amount': 3}),
    ]


def _loader_config():
    # Names only. DbSync validates that these keys exist; the test stubs every
    # method that would open a warehouse connection.
    return {
        'account': 'placeholder-account',
        'dbname': 'placeholder-db',
        'user': 'placeholder-user',
        'password': 'placeholder-password',
        'warehouse': 'placeholder-warehouse',
        'file_format': 'placeholder_schema.placeholder_format',
        'default_target_schema': 'placeholder_schema',
        'parallelism': 1,
        'no_compression': True,
    }


class TestUnboundedMessageNesting(unittest.TestCase):
    """Later streams are loaded even if an earlier line is nested past the parser limit."""

    def setUp(self):
        self.staged_streams = []
        self.config = _loader_config()

        def put_to_stage(db_sync, filepath, stream, count, temp_dir=None):
            # Real flush_records has already serialized the batch into filepath.
            # Recording the stream here is how the test sees that the load started.
            if not os.path.isfile(filepath):
                raise AssertionError('load started without a batch file for %s' % stream)
            self.staged_streams.append(stream)
            return 'staged-object'

        def refuse_connect(*args, **kwargs):
            raise AssertionError('this test must not open a Snowflake connection')

        self._patches = [
            patch.object(DbSync, 'create_schema_if_not_exists', lambda self: None),
            patch.object(DbSync, 'sync_table', lambda self: None),
            patch.object(DbSync, 'put_to_stage', put_to_stage),
            patch.object(DbSync, 'load_file', lambda self, key, count, size_bytes: None),
            patch.object(DbSync, 'delete_from_stage', lambda self, stream, key: None),
            patch.object(DbSync, 'query', lambda self, *args, **kwargs: []),
            patch.object(snowflake.connector, 'connect', refuse_connect),
        ]
        for active in self._patches:
            active.start()
            self.addCleanup(active.stop)

    def _assert_orders_loaded(self):
        self.assertIn(
            'orders',
            self.staged_streams,
            'a nested message aborted the loader before the later stream was loaded',
        )

    def test_main_loads_later_stream_after_deeply_nested_record(self):
        """Object nesting past the parser limit must not stop a later stream.

        This is the CLI entry point: main() reads stdin and calls persist_lines.
        """
        depth = _depth_exceeding_parser('{"k":', '}')
        nested = '{"k":' * depth + '1' + '}' * depth
        malicious = _nested_record_line('customers', 2, nested)
        payload = '\n'.join(_customer_and_order_lines(malicious)) + '\n'

        with tempfile.TemporaryDirectory() as directory:
            config_path = os.path.join(directory, 'target-config.json')
            with open(config_path, 'w', encoding='utf-8') as config_file:
                json.dump(self.config, config_file)
            stdin = io.BytesIO(payload.encode('utf-8'))
            with patch.object(sys, 'argv', ['target-snowflake', '--config', config_path]), \
                    patch.object(sys, 'stdin', _StdinBuffer(stdin)), \
                    patch.object(
                        target_snowflake,
                        'get_snowflake_statics',
                        return_value=([], FileFormatTypes.CSV),
                    ):
                target_snowflake.main()

        self._assert_orders_loaded()

    def test_persist_lines_loads_later_stream_after_deeply_nested_array(self):
        """Array nesting uses the same line parser and must not stop a later stream."""
        depth = _depth_exceeding_parser('[', ']')
        nested = '[' * depth + '1' + ']' * depth
        malicious = _nested_record_line('customers', 2, nested)

        target_snowflake.persist_lines(
            self.config,
            _customer_and_order_lines(malicious),
            table_cache=[],
            file_format_type=FileFormatTypes.CSV,
        )

        self._assert_orders_loaded()

    def test_persist_lines_loads_later_stream_after_deeply_nested_state(self):
        """STATE messages are parsed by the same loop and must not stop a later stream."""
        depth = _depth_exceeding_parser('{"k":', '}')
        nested = '{"k":' * depth + '1' + '}' * depth
        malicious = '{"type":"STATE","value":' + nested + '}'
        lines = _customer_and_order_lines(malicious)

        target_snowflake.persist_lines(
            self.config,
            lines,
            table_cache=[],
            file_format_type=FileFormatTypes.CSV,
        )

        self._assert_orders_loaded()


class _StdinBuffer:
    """Stand-in for sys.stdin that exposes the buffer main() wraps."""

    def __init__(self, buffer):
        self.buffer = buffer
