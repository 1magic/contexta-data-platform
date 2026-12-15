import sys
from pathlib import Path

import pytest

RUNTIME = Path(__file__).resolve().parents[1] / "runtime" / "sqlmesh"
sys.path.insert(0, str(RUNTIME))

from sqlmesh.core.engine_adapter.shared import CatalogSupport, DataObjectType  # noqa: E402
from sqlmesh_spark_compat import apply, revert  # noqa: E402


class _Table:
    def __init__(self, name, tableType="MANAGED", database="bronze", isTemporary=False):
        self.name = name
        self.tableType = tableType
        self.database = database
        self.isTemporary = isTemporary


class _Catalog:
    def __init__(self, tables=None, exc=None):
        self._tables = tables or []
        self._exc = exc

    def listTables(self, schema):
        if self._exc:
            raise self._exc
        return self._tables


class _Spark:
    def __init__(self, catalog):
        self.catalog = catalog


class _DF:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class _Adapter:
    dialect = "spark"
    catalog_support = CatalogSupport.FULL_SUPPORT
    _use_spark_session = True

    def __init__(self, catalog, rows=None, fetch_exc=None):
        self.spark = _Spark(catalog)
        self._rows = rows or []
        self._fetch_exc = fetch_exc
        self.queries = []

    def get_current_catalog(self):
        return "iceberg"

    def set_current_catalog(self, name):
        pass

    def fetch_pyspark_df(self, query):
        self.queries.append(query)
        if self._fetch_exc:
            raise self._fetch_exc
        return _DF(self._rows)


@pytest.fixture
def patched():
    assert apply(), "0.236.x should match the compat patch"
    yield
    revert()


def test_list_tables_maps_views(patched):
    from sqlmesh.core.engine_adapter.spark import SparkEngineAdapter

    adapter = _Adapter(_Catalog([_Table("t1", "MANAGED"), _Table("v1", "VIEW")]))
    objects = SparkEngineAdapter._get_data_objects(adapter, "bronze", {"t1", "v1"})
    by_name = {o.name: o for o in objects}
    assert by_name["t1"].type is DataObjectType.TABLE
    assert by_name["v1"].type is DataObjectType.VIEW
    assert by_name["t1"].catalog == "iceberg"


def test_object_names_filter_and_temp_skip(patched):
    from sqlmesh.core.engine_adapter.spark import SparkEngineAdapter

    adapter = _Adapter(
        _Catalog([_Table("t1"), _Table("t2"), _Table("tmp", isTemporary=True)])
    )
    objects = SparkEngineAdapter._get_data_objects(adapter, "bronze", {"t1"})
    assert [o.name for o in objects] == ["t1"]


def test_fallback_to_show_tables(patched):
    from sqlmesh.core.engine_adapter.spark import SparkEngineAdapter

    rows = [{"namespace": "bronze", "tableName": "t1", "isTemporary": False}]
    adapter = _Adapter(_Catalog(exc=RuntimeError("no listTables")), rows=rows)
    objects = SparkEngineAdapter._get_data_objects(adapter, "bronze", {"t1"})
    assert [o.name for o in objects] == ["t1"]
    assert objects[0].type is DataObjectType.TABLE
    assert adapter.queries and "SHOW TABLES IN bronze" in adapter.queries[0]


def test_fallback_to_original_returns_empty(patched):
    from sqlmesh.core.engine_adapter.spark import SparkEngineAdapter

    adapter = _Adapter(
        _Catalog(exc=RuntimeError("no listTables")),
        fetch_exc=RuntimeError("no show tables"),
    )
    assert SparkEngineAdapter._get_data_objects(adapter, "bronze", {"t1"}) == []


def test_apply_is_idempotent_and_revert():
    from sqlmesh.core.engine_adapter.spark import SparkEngineAdapter

    assert apply()
    patched_impl = SparkEngineAdapter._get_data_objects
    assert apply()
    assert SparkEngineAdapter._get_data_objects is patched_impl
    revert()
    assert SparkEngineAdapter._get_data_objects is not patched_impl
