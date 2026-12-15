from mock import patch

from redash import models
from redash.tasks import refresh_schemas
from redash.tasks.queries.maintenance import refresh_schema
from tests import BaseTestCase


class TestRefreshSchemas(BaseTestCase):
    def test_calls_refresh_of_all_data_sources(self):
        self.factory.data_source  # trigger creation
        with patch("redash.tasks.queries.maintenance.refresh_schema.delay") as refresh_job:
            refresh_schemas()
            refresh_job.assert_called()

    def test_skips_paused_data_sources(self):
        self.factory.data_source.pause()

        with patch("redash.tasks.queries.maintenance.refresh_schema.delay") as refresh_job:
            refresh_schemas()
            refresh_job.assert_not_called()

        self.factory.data_source.resume()

        with patch("redash.tasks.queries.maintenance.refresh_schema.delay") as refresh_job:
            refresh_schemas()
            refresh_job.assert_called()

    def test_refresh_schema_does_not_hold_a_db_transaction_while_fetching(self):
        data_source = self.factory.data_source
        models.db.session.commit()
        in_transaction = []

        def get_schema(refresh=False):
            in_transaction.append(models.db.session().in_transaction())
            return []

        with patch.object(models.DataSource, "get_schema", side_effect=get_schema):
            refresh_schema(data_source.id)

        self.assertEqual(in_transaction, [False])
