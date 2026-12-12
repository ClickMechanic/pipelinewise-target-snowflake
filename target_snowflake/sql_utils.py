"""Helpers to embed untrusted text in Snowflake SQL"""
import re


def safe_key_part(value: str) -> str:
    """Reduce a value to characters that are safe in a stage file key: alphanumerics and underscores"""
    return re.sub(r'[^A-Za-z0-9_]', '_', str(value))


def string_literal(value: str) -> str:
    """Return value as a single-quoted Snowflake string literal.

    Snowflake treats backslash as an escape character inside single-quoted strings,
    so backslashes have to be escaped as well as quotes.
    """
    escaped = str(value).replace('\\', '\\\\').replace("'", "''")
    return f"'{escaped}'"


def stage_path_literal(stage_name: str, key: str = None) -> str:
    """Return a quoted '@stage/key' location for COPY, MERGE, PUT and REMOVE statements"""
    path = f'@{stage_name}/{key}' if key is not None else f'@{stage_name}'
    return string_literal(path)
