"""Helpers to embed untrusted names in Snowflake SQL text"""


def quote_identifier(name: str) -> str:
    """Wrap a name in double quotes as a Snowflake delimited identifier"""
    return '"' + name.replace('"', '""') + '"'


def escape_string_literal(value: str) -> str:
    """Escape a value for use between single quotes in a Snowflake string constant"""
    return value.replace('\\', '\\\\').replace("'", "\\'")
