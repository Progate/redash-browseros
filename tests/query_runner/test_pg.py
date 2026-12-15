import ssl
from unittest import TestCase

from pg8000.dbapi import DatabaseError
from pg8000.types import Range

from redash.query_runner.pg import (
    PostgreSQL,
    _error_message,
    _parse_dsn,
    _ssl_context,
    build_schema,
)


class TestParameters(TestCase):
    def test_parse_dsn(self):
        configuration = {"dsn": "application_name=redash connect_timeout=5"}
        self.assertDictEqual(_parse_dsn(configuration), {"application_name": "redash", "connect_timeout": "5"})

    def test_parse_dsn_not_permitted(self):
        configuration = {"dsn": "password=xyz"}
        self.assertRaises(ValueError, _parse_dsn, configuration)

    def test_parse_dsn_quoted_value(self):
        configuration = {"dsn": "options='-c search_path=reports'"}
        self.assertDictEqual(_parse_dsn(configuration), {"options": "-c search_path=reports"})

    def test_parse_dsn_unsupported(self):
        configuration = {"dsn": "keepalives=1"}
        self.assertRaises(ValueError, _parse_dsn, configuration)


class TestSSLContext(TestCase):
    def test_disable_does_not_use_ssl(self):
        self.assertIs(_ssl_context("disable"), False)

    def test_prefer_falls_back_without_ssl(self):
        self.assertIsNone(_ssl_context("prefer"))
        self.assertIsNone(_ssl_context("allow"))

    def test_require_does_not_verify(self):
        context = _ssl_context("require")
        self.assertEqual(context.verify_mode, ssl.CERT_NONE)
        self.assertFalse(context.check_hostname)

    def test_verify_full_checks_the_host_name(self):
        context = _ssl_context("verify-full")
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname)

    def test_verify_ca_does_not_check_the_host_name(self):
        context = _ssl_context("verify-ca")
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertFalse(context.check_hostname)


class TestErrorMessage(TestCase):
    def test_formats_like_libpq(self):
        error = DatabaseError(
            {"S": "ERROR", "C": "42P01", "M": 'relation "users" does not exist', "H": "Check the name."}
        )
        self.assertEqual(_error_message(error), 'relation "users" does not exist\nHINT:  Check the name.')

    def test_other_errors(self):
        self.assertEqual(_error_message(DatabaseError("network error")), "network error")


class TestRange(TestCase):
    def test_encodes_range(self):
        self.assertEqual(PostgreSQL.custom_json_encoder(None, Range(1, 5, "[)")), "[1, 5)")

    def test_encodes_empty_range(self):
        self.assertEqual(PostgreSQL.custom_json_encoder(None, Range(is_empty=True)), "")


class TestBuildSchema(TestCase):
    def test_handles_dups_between_public_and_other_schemas(self):
        results = {
            "rows": [
                {
                    "table_schema": "public",
                    "table_name": "main.users",
                    "column_name": "id",
                },
                {"table_schema": "main", "table_name": "users", "column_name": "id"},
                {"table_schema": "main", "table_name": "users", "column_name": "name"},
            ]
        }

        schema = {}

        build_schema(results, schema)

        self.assertIn("main.users", schema.keys())
        self.assertListEqual(schema["main.users"]["columns"], ["id", "name"])
        self.assertIn('public."main.users"', schema.keys())
        self.assertListEqual(schema['public."main.users"']["columns"], ["id"])

    def test_build_schema_with_data_types(self):
        results = {
            "rows": [
                {"table_schema": "main", "table_name": "users", "column_name": "id", "data_type": "integer"},
                {"table_schema": "main", "table_name": "users", "column_name": "name", "data_type": "varchar"},
            ]
        }

        schema = {}

        build_schema(results, schema)

        self.assertListEqual(
            schema["main.users"]["columns"], [{"name": "id", "type": "integer"}, {"name": "name", "type": "varchar"}]
        )
