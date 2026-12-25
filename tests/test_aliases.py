"""Aliases must never reach the output, and hiding one must never lose a real column."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from extract_columns import extract_table_columns, fallback_extract_columns, preprocess_sql


def extract(sql, **kwargs):
    columns, status = extract_table_columns(preprocess_sql(sql), **kwargs)
    return set(columns), status


CASES = {
    # Subqueries in FROM and JOIN
    "explicit column": (
        "SELECT x.id FROM (SELECT u.id FROM dbo.users u) x",
        {"dbo.users.id"}),
    "select star": (
        "SELECT x.id, x.email FROM (SELECT * FROM dbo.users u) x",
        {"dbo.users.id", "dbo.users.email"}),
    "bracketed aliases": (
        "SELECT [x].[id] FROM (SELECT [u].* FROM [dbo].[users] [u]) AS [x]",
        {"dbo.users.id"}),
    "alias case differs": (
        "SELECT X.id FROM (SELECT U.* FROM dbo.users u) x",
        {"dbo.users.id"}),
    "aggregate is not a table column": (
        "SELECT u.name, o.total FROM dbo.users u JOIN (SELECT user_id, SUM(amount) AS total "
        "FROM dbo.orders GROUP BY user_id) o ON o.user_id = u.id",
        {"dbo.users.name", "dbo.users.id", "dbo.orders.user_id", "dbo.orders.amount"}),
    "unqualified aggregate is not blamed on another table": (
        "SELECT u.name, total FROM dbo.users u JOIN (SELECT user_id, SUM(amount) AS total "
        "FROM dbo.orders GROUP BY user_id) o ON o.user_id = u.id",
        {"dbo.users.name", "dbo.users.id", "dbo.orders.user_id", "dbo.orders.amount"}),
    "nested stars": (
        "SELECT a.id FROM (SELECT b.* FROM (SELECT * FROM dbo.users) b) a",
        {"dbo.users.id"}),
    "star of one table in a join": (
        "SELECT x.id FROM (SELECT o.*, c.city FROM dbo.orders o JOIN dbo.cust c ON c.id = o.cid) x",
        {"dbo.orders.id", "dbo.orders.cid", "dbo.cust.id", "dbo.cust.city"}),
    "columns renamed in the alias": (
        "SELECT x.k FROM (SELECT u.id FROM dbo.users u) AS x(k)",
        {"dbo.users.id"}),
    "unqualified column through a star": (
        "SELECT UPPER(name) AS name FROM (SELECT * FROM dbo.users) x",
        {"dbo.users.name"}),
    "both sides of a union": (
        "SELECT x.id FROM (SELECT id FROM dbo.a UNION ALL SELECT * FROM dbo.b) x",
        {"dbo.a.id", "dbo.b.id"}),
    # Scopes
    "same alias inside and out": (
        "SELECT t.a FROM dbo.t1 t WHERE EXISTS (SELECT 1 FROM (SELECT * FROM dbo.t2) t WHERE t.b = 1)",
        {"dbo.t1.a", "dbo.t2.b"}),
    "subquery alias used by a correlated query": (
        "SELECT x.id FROM (SELECT * FROM dbo.users) x "
        "WHERE EXISTS (SELECT 1 FROM dbo.orders o WHERE o.user_id = x.id)",
        {"dbo.users.id", "dbo.orders.user_id"}),
    "scalar subquery": (
        "SELECT u.id, (SELECT MAX(o.amount) FROM dbo.orders o WHERE o.user_id = u.id) AS top_order "
        "FROM dbo.users u ORDER BY top_order",
        {"dbo.users.id", "dbo.orders.amount", "dbo.orders.user_id"}),
    "order by an output alias": (
        "SELECT SUM(amount) AS total FROM dbo.orders ORDER BY total",
        {"dbo.orders.amount"}),
    # APPLY, VALUES and functions
    "cross apply": (
        "SELECT u.id, t.amount FROM dbo.users u CROSS APPLY "
        "(SELECT TOP 1 o.amount FROM dbo.orders o WHERE o.user_id = u.id) t",
        {"dbo.users.id", "dbo.orders.amount", "dbo.orders.user_id"}),
    "outer apply with star": (
        "SELECT t.amount FROM dbo.users u OUTER APPLY (SELECT * FROM dbo.orders o WHERE o.user_id = u.id) t",
        {"dbo.users.id", "dbo.orders.amount", "dbo.orders.user_id"}),
    "table function": (
        "SELECT s.value, u.id FROM dbo.users u CROSS APPLY STRING_SPLIT(u.tags, ',') s",
        {"dbo.users.id", "dbo.users.tags"}),
    "values list": (
        "SELECT v.a, u.id FROM dbo.users u CROSS JOIN (VALUES (1), (2)) v(a)",
        {"dbo.users.id"}),
    # PIVOT and UNPIVOT
    "pivot over a subquery": (
        "SELECT p.region, p.[2020] FROM (SELECT s.region, s.yr, s.amt FROM dbo.sales s) src "
        "PIVOT (SUM(amt) FOR yr IN ([2020], [2021])) p",
        {"dbo.sales.region", "dbo.sales.yr", "dbo.sales.amt"}),
    "pivot over a table": (
        "SELECT p.region, p.[2020] FROM dbo.sales PIVOT (SUM(amt) FOR yr IN ([2020], [2021])) p",
        {"dbo.sales.region", "dbo.sales.yr", "dbo.sales.amt"}),
    "unpivot": (
        "SELECT p.region, p.mon, p.amt FROM dbo.sales UNPIVOT (amt FOR mon IN (jan, feb)) p",
        {"dbo.sales.region", "dbo.sales.jan", "dbo.sales.feb"}),
    # CTEs keep their own name, and a star inside one is still followed
    "cte alias": (
        "WITH c AS (SELECT u.id FROM dbo.users u) SELECT z.id FROM c z",
        {"c.id", "dbo.users.id"}),
    "cte with star": (
        "WITH c AS (SELECT * FROM dbo.users) SELECT z.id FROM c z",
        {"c.id", "dbo.users.id"}),
    "cte inside a subquery": (
        "WITH c AS (SELECT u.id FROM dbo.users u) SELECT z.id FROM (SELECT * FROM c) z",
        {"c.id", "dbo.users.id"}),
    "recursive cte": (
        "WITH tree AS (SELECT e.id, e.boss FROM dbo.emp e UNION ALL "
        "SELECT e.id, e.boss FROM dbo.emp e JOIN tree t ON e.boss = t.id) SELECT x.id FROM tree x",
        {"tree.id", "dbo.emp.id", "dbo.emp.boss"}),
    # Statements that write
    "update": (
        "UPDATE u SET u.total = x.total FROM dbo.users u JOIN (SELECT user_id, SUM(amount) AS total "
        "FROM dbo.orders GROUP BY user_id) x ON x.user_id = u.id",
        {"dbo.users.total", "dbo.users.id", "dbo.orders.user_id", "dbo.orders.amount"}),
    "merge": (
        "MERGE INTO dbo.users AS t USING (SELECT * FROM dbo.staging) AS s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET t.name = s.name;",
        {"dbo.users.id", "dbo.users.name", "dbo.staging.id", "dbo.staging.name"}),
    "insert": (
        "INSERT INTO dbo.archive (id) SELECT x.id FROM (SELECT * FROM dbo.users) x",
        {"dbo.users.id"}),
    "delete": (
        "DELETE u FROM dbo.users u JOIN (SELECT * FROM dbo.bad) b ON b.id = u.id",
        {"dbo.users.id", "dbo.bad.id"}),
    # Examples from the README
    "bracketed table aliases": (
        "SELECT [u].id, [u].email, [d].dept_name FROM [dbo].[users] [u] "
        "JOIN [dbo].[departments] [d] ON [u].dept_id = [d].id",
        {"dbo.departments.dept_name", "dbo.departments.id", "dbo.users.dept_id",
         "dbo.users.email", "dbo.users.id"}),
    "alias shadowing": (
        "SELECT [t].[Column1], [t].[Column2] FROM [Schema1].[Table1] [t] WHERE EXISTS "
        "(SELECT 1 FROM [Schema2].[Table2] [t] WHERE [t].[Column3] = 'test')",
        {"Schema1.Table1.Column1", "Schema1.Table1.Column2", "Schema2.Table2.Column3"}),
}


@pytest.mark.parametrize("sql, expected", CASES.values(), ids=CASES.keys())
def test_columns_come_from_real_tables(sql, expected):
    columns, status = extract(sql)
    assert columns == expected
    assert status == "SUCCESS"


def test_query_that_only_reads_computed_values_has_no_columns():
    columns, status = extract("SELECT x.n FROM (SELECT COUNT(*) AS n FROM dbo.users) x")
    assert columns == set()
    assert status == "ZERO_COLUMNS"


def test_unqualified_columns_can_still_be_left_out():
    columns, _ = extract("SELECT name, x.id FROM (SELECT * FROM dbo.users) x",
                         enable_unqualified_resolution=False)
    assert columns == {"dbo.users.id"}


def test_other_dialects():
    columns, _ = extract('SELECT x.id FROM (SELECT * FROM public.users) AS x', dialect="postgres")
    assert columns == {"public.users.id"}


def test_fallback_parser_drops_subquery_aliases():
    pytest.importorskip("sqlparse")
    columns = fallback_extract_columns(
        "SELECT x.id, u.name FROM [dbo].[users] u JOIN (SELECT o.id FROM dbo.orders AS o) x ON ((")
    assert set(columns) == {"DBO.USERS.NAME", "DBO.ORDERS.ID"}
