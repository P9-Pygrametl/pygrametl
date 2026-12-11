"""Tests for BulkSlowlyChangingDimension."""

import copy
import unittest

import pygrametl
import pygrametl.drawntabletesting as dtt
from pygrametl.tables import (
    BulkSlowlyChangingDimension,
    CachedBulkSlowlyChangingDimension,
    SlowlyChangingDimension,
)
from tests import utilities

CUSTOMERS = """
| id:int (pk) | name:varchar | age:int | city:varchar | fromdate:timestamp | todate:timestamp | version:int |
| ----------- | ------------ | ------- | ------------ | ------------------ | ---------------- | ----------- |
| 1           | Ann          | 20      | Aalborg      | 2010-01-01         | 2010-03-03       | 1           |
| 2           | Bob          | 31      | Boston       | 2010-02-02         | NULL             | 1           |
| 3           | Ann          | 20      | Aarhus       | 2010-03-03         | NULL             | 2           |
| 4           | Charlie      | 19      | Copenhagen   | 2011-01-01         | NULL             | 1           |
"""


def input_rows():
    return [
        {"name": "Ann", "age": 20, "city": "Aarhus", "from": "2010-03-03"},
        {"name": "Ann", "age": 20, "city": "Odense", "from": "2010-04-01"},
        {"name": "Bob", "age": 32, "city": "Boston", "from": "2010-03-03"},
        {"name": "Charlie", "age": 19, "city": "Copenhagen", "from": "2011-01-01"},
        {"name": "Dan", "age": 45, "city": "Dublin", "from": "2010-01-02"},
        {"name": "Dan", "age": 46, "city": "Dublin", "from": "2010-05-01"},
    ]


def many_rows():
    rows = []
    for index in range(8):
        for month in range(1, 4):
            rows.append(
                {
                    "name": f"Member{index}",
                    "age": 20 + month,
                    "city": f"City{index}",
                    "from": f"2010-{month:02d}-01",
                }
            )
    return rows


class BulkSlowlyChangingDimensionTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        utilities.ensure_default_connection_wrapper()
        cls.initial = dtt.Table("customers", CUSTOMERS)

    def setUp(self):
        utilities.ensure_default_connection_wrapper()
        self.connection_wrapper = pygrametl.getdefaulttargetconnection()
        # Drop bulk dimensions from earlier tests so their endload() cannot
        # flush pending rows into a table recreated by this test.
        pygrametl._alltables[:] = [
            table
            for table in pygrametl._alltables
            if not isinstance(table, BulkSlowlyChangingDimension)
        ]
        self.initial.reset()

    def tearDown(self):
        self.connection_wrapper.rollback()

    def loader(self, name, attributes, fieldsep, rowsep, nullval, filehandle):
        sql = "INSERT INTO {} ({}) VALUES ({})".format(
            name,
            ", ".join(attributes),
            ", ".join(["?"] * len(attributes)),
        )
        encoding = utilities.get_os_encoding()

        for line in filehandle:
            values = line.decode(encoding).rstrip(rowsep).split(fieldsep)
            values = [None if value == nullval else value for value in values]
            self.connection_wrapper.execute(sql, values, translate=False)

    def scd(self, **overrides):
        args = {
            "name": self.initial.name,
            "key": self.initial.key(),
            "attributes": self.initial.attributes,
            "lookupatts": ["name"],
            "versionatt": "version",
            "fromatt": "fromdate",
            "toatt": "todate",
            "srcdateatt": "from",
            "cachesize": -1,
            "prefill": True,
        }
        args.update(overrides)
        return SlowlyChangingDimension(**args)

    def bulk(self, **overrides):
        args = {
            "name": self.initial.name,
            "key": self.initial.key(),
            "attributes": self.initial.attributes,
            "lookupatts": ["name"],
            "versionatt": "version",
            "fromatt": "fromdate",
            "toatt": "todate",
            "srcdateatt": "from",
            "cachesize": -1,
            "prefill": True,
            "bulkloader": self.loader,
            "bulksize": 2,
            "nullsubst": "\\N",
        }
        args.update(overrides)
        return BulkSlowlyChangingDimension(**args)

    def cached(self, **overrides):
        args = {
            "name": self.initial.name,
            "key": self.initial.key(),
            "attributes": self.initial.attributes,
            "lookupatts": ["name"],
            "versionatt": "version",
            "fromatt": "fromdate",
            "toatt": "todate",
            "srcdateatt": "from",
            "cachesize": 2,
            "prefill": True,
            "bulkloader": self.loader,
            "bulksize": 2,
            "nullsubst": "\\N",
        }
        args.update(overrides)
        return CachedBulkSlowlyChangingDimension(**args)

    def fetch_rows(self):
        self.connection_wrapper.execute(
            "SELECT id, name, age, city, fromdate, todate, version "
            "FROM customers ORDER BY id"
        )
        return list(self.connection_wrapper.fetchalltuples())

    def run_scd(self, rows, empty=False, namemapping=None, **overrides):
        self.initial.reset()
        if empty:
            self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.scd(**overrides)
        for row in copy.deepcopy(rows):
            dimension.scdensure(row, namemapping or {})
        self.connection_wrapper.commit()
        return self.fetch_rows()

    def run_bulk(self, rows, empty=False, namemapping=None, **overrides):
        self.initial.reset()
        if empty:
            self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.bulk(**overrides)
        for row in copy.deepcopy(rows):
            dimension.scdensure(row, namemapping or {})
        dimension.endload()
        self.connection_wrapper.commit()
        return self.fetch_rows()

    def run_cached(self, rows, empty=False, namemapping=None, **overrides):
        self.initial.reset()
        if empty:
            self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.cached(**overrides)
        for row in copy.deepcopy(rows):
            dimension.scdensure(row, namemapping or {})
        dimension.endload()
        self.connection_wrapper.commit()
        return self.fetch_rows()

    def test_incremental_matches_scd(self):
        expected = self.run_scd(input_rows())
        actual = self.run_bulk(input_rows())
        self.assertEqual(expected, actual)

    def test_cold_load_matches_scd(self):
        expected = self.run_scd(input_rows(), empty=True)
        actual = self.run_bulk(input_rows(), empty=True)
        self.assertEqual(expected, actual)

    def test_namemapping_matches_scd(self):
        mapping = {"name": "firstname", "age": "years", "city": "town"}
        rows = [
            {"firstname": "Ann", "years": 20, "town": "Odense", "from": "2010-04-01"},
            {"firstname": "Bob", "years": 32, "town": "Boston", "from": "2010-03-03"},
            {"firstname": "Dan", "years": 45, "town": "Dublin", "from": "2010-01-02"},
        ]

        expected = self.run_scd(rows, namemapping=mapping)
        actual = self.run_bulk(rows, namemapping=mapping)
        self.assertEqual(expected, actual)

    def custom_tofinder(self, connection, row, namemapping):
        connection.execute(
            "SELECT fromdate FROM customers WHERE id = %(id)s",
            {"id": row["id"]},
        )
        return connection.fetchonetuple()[0]

    def test_custom_tofinder_matches_scd(self):
        expected = self.run_scd(
            input_rows(),
            tofinder=self.custom_tofinder,
        )
        actual = self.run_bulk(
            input_rows(),
            tofinder=self.custom_tofinder,
        )
        self.assertEqual(expected, actual)

    def test_new_member_respects_provided_key_and_dates(self):
        rows = [
            {
                "id": 99,
                "name": "Dan",
                "age": 45,
                "city": "Dublin",
                "fromdate": "2000-01-01",
                "todate": "2000-02-02",
                "version": 7,
                "from": "2010-01-02",
            }
        ]

        expected = self.run_scd(rows, empty=True)
        actual = self.run_bulk(rows, empty=True)
        self.assertEqual(expected, actual)
        self.assertEqual(
            actual,
            [(99, "Dan", 45, "Dublin", "2000-01-01", "2000-02-02", 1)],
        )

    def test_changed_member_overwrites_provided_fromdate(self):
        rows = [
            {
                "name": "Ann",
                "age": 20,
                "city": "Odense",
                "fromdate": "2000-01-01",
                "from": "2010-04-01",
            }
        ]

        expected = self.run_scd(rows)
        actual = self.run_bulk(rows)
        self.assertEqual(expected, actual)

    def test_current_versions_are_not_written_before_endload(self):
        self.initial.reset()
        self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.bulk(bulksize=10)

        dimension.scdensure(
            {"name": "Ann", "age": 20, "city": "Aalborg", "from": "2010-01-01"}
        )
        self.assertEqual(dimension.awaitingrows, 1)

        self.connection_wrapper.execute("SELECT COUNT(*) FROM customers")
        self.assertEqual(self.connection_wrapper.fetchonetuple()[0], 0)

        dimension.endload()
        self.connection_wrapper.commit()

        self.connection_wrapper.execute("SELECT COUNT(*) FROM customers")
        self.assertEqual(self.connection_wrapper.fetchonetuple()[0], 1)

    def test_lookup_and_getbykey_see_pending_versions(self):
        self.initial.reset()
        self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.bulk()

        row = {"name": "Ann", "age": 20, "city": "Aalborg", "from": "2010-01-01"}
        key = dimension.scdensure(row)

        self.assertEqual(dimension.lookup({"name": "Ann"}), key)
        stored = dimension.getbykey(key)
        self.assertEqual(stored["name"], "Ann")
        self.assertEqual(stored["city"], "Aalborg")
        self.assertEqual(stored["version"], 1)
        self.assertIsNone(stored["todate"])

    def test_requires_unlimited_cache_and_prefill(self):
        with self.assertRaises(ValueError):
            self.bulk(cachesize=100)

        with self.assertRaises(ValueError):
            self.bulk(prefill=False)

    def test_type1atts_validation(self):
        with self.assertRaises(ValueError):
            self.bulk(type1atts=["surname"])

        with self.assertRaises(ValueError):
            self.bulk(type1atts=["name"])

    def test_missing_toatt_not_supported(self):
        with self.assertRaises(ValueError):
            self.bulk(toatt=None)

    def test_batching_flushes_at_bulksize(self):
        self.initial.reset()
        self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.bulk(bulksize=2)

        dimension.scdensure(
            {"name": "Ann", "age": 20, "city": "Aalborg", "from": "2010-01-01"}
        )
        dimension.scdensure(
            {"name": "Ann", "age": 20, "city": "Aarhus", "from": "2010-02-01"}
        )
        self.connection_wrapper.execute("SELECT COUNT(*) FROM customers")
        self.assertEqual(self.connection_wrapper.fetchonetuple()[0], 0)

        dimension.scdensure(
            {"name": "Ann", "age": 20, "city": "Odense", "from": "2010-03-01"}
        )
        self.connection_wrapper.execute("SELECT COUNT(*) FROM customers")
        self.assertEqual(self.connection_wrapper.fetchonetuple()[0], 2)

        dimension.endload()
        self.connection_wrapper.commit()

        self.connection_wrapper.execute("SELECT COUNT(*) FROM customers")
        self.assertEqual(self.connection_wrapper.fetchonetuple()[0], 3)

    def test_endload_is_idempotent(self):
        self.initial.reset()
        self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.bulk()

        dimension.scdensure(
            {"name": "Ann", "age": 20, "city": "Aalborg", "from": "2010-01-01"}
        )
        dimension.endload()
        dimension.endload()
        self.connection_wrapper.commit()

        self.connection_wrapper.execute("SELECT COUNT(*) FROM customers")
        self.assertEqual(self.connection_wrapper.fetchonetuple()[0], 1)

    def test_endload_can_flush_rows_added_after_a_previous_endload(self):
        self.initial.reset()
        self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.bulk()

        dimension.scdensure(
            {"name": "Ann", "age": 20, "city": "Aalborg", "from": "2010-01-01"}
        )
        dimension.endload()
        dimension.scdensure(
            {"name": "Bob", "age": 31, "city": "Boston", "from": "2010-02-01"}
        )
        dimension.endload()
        self.connection_wrapper.commit()

        self.connection_wrapper.execute("SELECT name FROM customers ORDER BY name")
        self.assertEqual(
            list(self.connection_wrapper.fetchalltuples()),
            [("Ann",), ("Bob",)],
        )

    def test_cached_incremental_matches_scd(self):
        expected = self.run_scd(input_rows(), cachesize=1)
        actual = self.run_cached(input_rows(), cachesize=1)
        self.assertEqual(expected, actual)

    def test_cached_cold_load_matches_scd(self):
        expected = self.run_scd(input_rows(), empty=True, cachesize=2)
        actual = self.run_cached(input_rows(), empty=True, cachesize=2)
        self.assertEqual(expected, actual)

    def test_cached_many_members_match_scd(self):
        expected = self.run_scd(many_rows(), empty=True, cachesize=2)
        actual = self.run_cached(many_rows(), empty=True, cachesize=2)
        self.assertEqual(expected, actual)

    def test_cached_custom_tofinder_matches_scd(self):
        expected = self.run_scd(
            input_rows(),
            cachesize=1,
            tofinder=self.custom_tofinder,
        )
        actual = self.run_cached(
            input_rows(),
            cachesize=1,
            tofinder=self.custom_tofinder,
        )
        self.assertEqual(expected, actual)

    def test_cached_lookup_and_getbykey_after_eviction(self):
        self.initial.reset()
        self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.cached(cachesize=1)

        ann = dimension.scdensure(
            {
                "name": "Ann",
                "age": 20,
                "city": "Aalborg",
                "from": "2010-01-01",
            }
        )
        dimension.scdensure(
            {
                "name": "Bob",
                "age": 31,
                "city": "Boston",
                "from": "2010-02-01",
            }
        )
        dimension.scdensure(
            {
                "name": "Charlie",
                "age": 19,
                "city": "Copenhagen",
                "from": "2010-03-01",
            }
        )

        self.assertEqual(dimension.lookup({"name": "Ann"}), ann)
        self.assertEqual(dimension.getbykey(ann)["city"], "Aalborg")

        dimension.endload()
        self.connection_wrapper.commit()

    def test_cached_requires_positive_cache_and_prefill(self):
        with self.assertRaises(ValueError):
            self.cached(cachesize=-1)

        with self.assertRaises(ValueError):
            self.cached(cachesize=0)

        with self.assertRaises(ValueError):
            self.cached(prefill=False)

    def test_cached_pending_stays_within_threshold(self):
        self.initial.reset()
        self.connection_wrapper.execute("DELETE FROM customers")
        dimension = self.cached(cachesize=2)

        for index in range(10):
            dimension.scdensure(
                {
                    "name": f"Member{index}",
                    "age": 20,
                    "city": f"City{index}",
                    "from": "2010-01-01",
                }
            )
            self.assertLess(len(dimension._pending), 2)

        dimension.endload()
        self.connection_wrapper.commit()

    def test_cached_does_not_reclose_manually_closed_version(self):
        rows = [
            {
                "name": "Zed",
                "age": 21,
                "city": "Z",
                "from": "2010-01-01",
            }
        ]
        results = []

        for factory in (self.scd, self.cached):
            self.initial.reset()
            self.connection_wrapper.execute(
                "INSERT INTO customers"
                "(id, name, age, city, fromdate, todate, version) "
                "VALUES (99, 'Zed', 20, 'Z', '2000-01-01', "
                "'2000-02-02', 1)"
            )
            dimension = factory(cachesize=1)
            for row in copy.deepcopy(rows):
                dimension.scdensure(row)
            dimension.endload()
            self.connection_wrapper.commit()
            results.append(self.fetch_rows())

        self.assertEqual(results[0], results[1])

    def test_lookupasof_flushes_pending_versions(self):
        rows = [
            {
                "name": "Ann",
                "age": 20,
                "city": "Odense",
                "from": "2010-04-01",
            }
        ]
        results = []

        for factory in (self.scd, self.bulk):
            self.initial.reset()
            dimension = factory()
            for row in copy.deepcopy(rows):
                dimension.scdensure(row)
            key = dimension.lookupasof(
                {"name": "Ann"},
                "2010-05-01",
                (True, True),
            )
            results.append((key, dimension.getbykey(key)))
            dimension.endload()
            self.connection_wrapper.commit()

        self.assertEqual(results[0], results[1])

    def test_lookuprowasof_flushes_pending_versions(self):
        rows = [
            {
                "name": "Ann",
                "age": 20,
                "city": "Odense",
                "from": "2010-04-01",
            }
        ]
        results = []

        for factory in (self.scd, self.bulk):
            self.initial.reset()
            dimension = factory()
            for row in copy.deepcopy(rows):
                dimension.scdensure(row)
            results.append(
                dimension.lookuprowasof(
                    {"name": "Ann"},
                    "2010-05-01",
                    (True, True),
                )
            )
            dimension.endload()
            self.connection_wrapper.commit()

        self.assertEqual(results[0], results[1])

    def test_getbyvals_flushes_pending_versions(self):
        rows = [
            {
                "name": "Eve",
                "age": 28,
                "city": "Ebeltoft",
                "from": "2010-01-01",
            }
        ]
        results = []

        for factory in (self.scd, self.bulk):
            self.initial.reset()
            dimension = factory()
            for row in copy.deepcopy(rows):
                dimension.scdensure(row)
            results.append(dimension.getbyvals({"name": "Eve"}))
            dimension.endload()
            self.connection_wrapper.commit()

        self.assertEqual(results[0], results[1])

    def test_closecurrent_pending_and_new_version_matches_scd(self):
        results = []

        for factory in (self.scd, self.bulk):
            self.initial.reset()
            dimension = factory()
            for row in copy.deepcopy(input_rows()):
                dimension.scdensure(row)
            dimension.closecurrent({"name": "Ann"}, end="2015-01-01")
            dimension.scdensure(
                {
                    "name": "Ann",
                    "age": 22,
                    "city": "Copenhagen",
                    "from": "2016-01-01",
                }
            )
            dimension.endload()
            self.connection_wrapper.commit()
            results.append(self.fetch_rows())

        self.assertEqual(results[0], results[1])

    def test_closecurrent_existing_version_and_twice_matches_scd(self):
        results = []

        for factory in (self.scd, self.bulk):
            self.initial.reset()
            dimension = factory()
            dimension.closecurrent({"name": "Bob"}, end="2015-01-01")
            dimension.closecurrent({"name": "Bob"}, end="2015-01-01")
            dimension.scdensure(
                {
                    "name": "Bob",
                    "age": 33,
                    "city": "Boston",
                    "from": "2016-01-01",
                }
            )
            dimension.endload()
            self.connection_wrapper.commit()
            results.append(self.fetch_rows())

        self.assertEqual(results[0], results[1])

    def test_closecurrent_with_bounded_cache_matches_scd(self):
        results = []

        for factory in (
            lambda: self.scd(cachesize=1),
            lambda: self.cached(cachesize=1),
        ):
            self.initial.reset()
            dimension = factory()
            dimension.closecurrent({"name": "Bob"}, end="2015-01-01")
            dimension.endload()
            self.connection_wrapper.commit()
            results.append(self.fetch_rows())

        self.assertEqual(results[0], results[1])

    def test_insert_ensure_update_are_rejected(self):
        dimension = self.bulk()

        with self.assertRaises(NotImplementedError):
            dimension.insert({"name": "Ann"})

        with self.assertRaises(NotImplementedError):
            dimension.ensure({"name": "Ann"})

        with self.assertRaises(NotImplementedError):
            dimension.update({"id": 1, "city": "Aalborg"})

    def test_type1_latest_only_matches_scd(self):
        rows = [
            {
                "name": "Ann",
                "age": 21,
                "city": "Aarhus",
                "from": "2010-03-03",
            }
        ]
        expected = self.run_scd(
            rows,
            type1atts=[("age", False)],
        )
        actual = self.run_bulk(
            rows,
            type1atts=[("age", False)],
        )
        self.assertEqual(expected, actual)

    def test_type1_update_all_matches_scd(self):
        rows = [
            {
                "name": "Ann",
                "age": 21,
                "city": "Aarhus",
                "from": "2010-03-03",
            }
        ]
        expected = self.run_scd(rows, type1atts=["age"])
        actual = self.run_bulk(rows, type1atts=["age"])
        self.assertEqual(expected, actual)

    def test_type1_and_type2_latest_only_matches_scd(self):
        rows = [
            {
                "name": "Ann",
                "age": 21,
                "city": "Odense",
                "from": "2010-04-01",
            }
        ]
        expected = self.run_scd(
            rows,
            type1atts=[("age", False)],
        )
        actual = self.run_bulk(
            rows,
            type1atts=[("age", False)],
        )
        self.assertEqual(expected, actual)

    def test_type1_and_type2_update_all_matches_scd(self):
        rows = [
            {
                "name": "Ann",
                "age": 21,
                "city": "Odense",
                "from": "2010-04-01",
            }
        ]
        expected = self.run_scd(rows, type1atts=["age"])
        actual = self.run_bulk(rows, type1atts=["age"])
        self.assertEqual(expected, actual)

    def test_type1_on_pending_member_latest_only_matches_scd(self):
        rows = [
            {
                "name": "Eve",
                "age": 28,
                "city": "Ebeltoft",
                "from": "2010-01-01",
            },
            {
                "name": "Eve",
                "age": 29,
                "city": "Ebeltoft",
                "from": "2010-01-01",
            },
        ]
        expected = self.run_scd(
            rows,
            empty=True,
            type1atts=[("age", False)],
        )
        actual = self.run_bulk(
            rows,
            empty=True,
            type1atts=[("age", False)],
        )
        self.assertEqual(expected, actual)

    def test_type1_on_pending_member_update_all_matches_scd(self):
        rows = [
            {
                "name": "Eve",
                "age": 28,
                "city": "Ebeltoft",
                "from": "2010-01-01",
            },
            {
                "name": "Eve",
                "age": 29,
                "city": "Ebeltoft",
                "from": "2010-01-01",
            },
        ]
        expected = self.run_scd(
            rows,
            empty=True,
            type1atts=["age"],
        )
        actual = self.run_bulk(
            rows,
            empty=True,
            type1atts=["age"],
        )
        self.assertEqual(expected, actual)

    def test_type1_bounded_cache_update_all_matches_scd(self):
        rows = [
            {
                "name": "Ann",
                "age": 21,
                "city": "Aarhus",
                "from": "2010-03-03",
            }
        ]
        expected = self.run_scd(
            rows,
            cachesize=1,
            type1atts=["age"],
        )
        actual = self.run_cached(
            rows,
            cachesize=1,
            type1atts=["age"],
        )
        self.assertEqual(expected, actual)

    def test_type1_mixed_flags_match_scd(self):
        rows = [
            {
                "name": "Ann",
                "age": 21,
                "city": "Odense",
                "from": "2010-03-03",
            }
        ]
        flags = [("age", False), ("city", True)]
        expected = self.run_scd(rows, type1atts=flags)
        actual = self.run_bulk(rows, type1atts=flags)
        self.assertEqual(expected, actual)

    def test_default_bulkloader_matches_scd(self):
        expected = self.run_scd(input_rows())
        actual = self.run_bulk(input_rows(), bulkloader=None)
        self.assertEqual(expected, actual)

    def test_default_bulkloader_handles_none(self):
        rows = [
            {
                "name": "Eve",
                "age": 28,
                "city": "Ebeltoft",
                "from": "2010-01-01",
            }
        ]
        expected = self.run_scd(rows, empty=True)
        actual = self.run_bulk(
            rows,
            empty=True,
            bulkloader=None,
        )
        self.assertEqual(expected, actual)
        self.assertIsNone(actual[0][5])

    def test_default_bulkloader_batches_large_input(self):
        rows = [
            {
                "name": f"Member{index}",
                "age": 20,
                "city": f"City{index}",
                "from": "2010-01-01",
            }
            for index in range(1100)
        ]

        expected = self.run_scd(rows, empty=True)
        actual = self.run_bulk(
            rows,
            empty=True,
            bulkloader=None,
            bulksize=2000,
        )
        self.assertEqual(expected, actual)

    def test_default_bulkloader_rejects_usefilename(self):
        with self.assertRaises(ValueError):
            self.bulk(bulkloader=None, usefilename=True)
