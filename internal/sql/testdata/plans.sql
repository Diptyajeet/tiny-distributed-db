CREATE TABLE t (a INT, b INT, c TEXT, d FLOAT UNIQUE, PRIMARY KEY (a, b))
----
ok: table created

CREATE INDEX t_c ON t (c, b)
----
ok: index created over 0 rows

INSERT INTO t VALUES (1, 1, 'x', 1.5), (1, 2, 'y', 2.5), (2, 1, 'x', NULL), (2, 2, NULL, NULL)
----
ok: 4 rows

EXPLAIN SELECT * FROM t
----
plan
Full scan of t

EXPLAIN SELECT * FROM t WHERE a = 1 AND b = 2
----
plan
Index lookup on t using PRIMARY (a = 1 AND b = 2)

EXPLAIN SELECT * FROM t WHERE a = 1
----
plan
Range scan on t using PRIMARY (a = 1)

EXPLAIN SELECT * FROM t WHERE a > 1 AND a <= 5 AND d IS NULL
----
plan
Range scan on t using PRIMARY (a > 1 AND a <= 5)
  Filter: d IS NULL

EXPLAIN SELECT * FROM t WHERE b = 1
----
plan
Full scan of t
  Filter: b = 1

EXPLAIN SELECT * FROM t WHERE c = 'x' AND b >= 1 ORDER BY b
----
plan
Range scan on t using t_c (c = 'x' AND b >= 1)
Already ordered by t.b

SELECT * FROM t WHERE c = 'x' AND b >= 1 ORDER BY b
----
a | b | c | d
1 | 1 | x | 1.5
2 | 1 | x | NULL

EXPLAIN SELECT * FROM t WHERE 2.5 = d
----
plan
Index lookup on t using t_d_key (2.5 = d)

SELECT a, b FROM t WHERE 2.5 = d
----
a | b
1 | 2

EXPLAIN SELECT * FROM t WHERE c = 'x' OR c = 'y'
----
plan
Full scan of t
  Filter: (c = 'x') OR (c = 'y')

EXPLAIN SELECT * FROM t ORDER BY a, b LIMIT 1
----
plan
Full scan of t
Already ordered by t.a, t.b
Limit 1, offset 0

EXPLAIN SELECT x.a, COUNT(*) FROM t x JOIN t y ON x.a = y.a AND y.b = x.b WHERE y.c <> 'q' GROUP BY x.a HAVING COUNT(*) > 0 ORDER BY 2 DESC
----
plan
Full scan of t AS x
Nested loop join: Index lookup on t AS y using PRIMARY (x.a = y.a AND y.b = x.b)
  Filter: y.c <> 'q'
Aggregate by x.a
  Filter: COUNT(*) > 0
Sort by COUNT(*) DESC

EXPLAIN SELECT * FROM t x LEFT JOIN t y ON x.b = y.b WHERE y.a = 1
----
plan
Full scan of t AS x
Nested loop left join: Full scan of t AS y
  Match: x.b = y.b
  Filter: y.a = 1

EXPLAIN UPDATE t SET d = 0 WHERE a = 1 AND b = 1
----
plan
Update t
Index lookup on t using PRIMARY (a = 1 AND b = 1)

EXPLAIN DELETE FROM t WHERE c = 'x'
----
plan
Delete from t
Range scan on t using t_c (c = 'x')

EXPLAIN INSERT INTO t VALUES (9, 9, 'z', 9)
----
plan
Insert 1 rows into t

SELECT a FROM t WHERE d = NULL
----
a

SELECT a, b FROM t WHERE a < 1.5
----
a | b
1 | 1
1 | 2

CREATE UNIQUE INDEX t_bad ON t (c)
----
error: duplicate value for unique index t_bad: (c) = ('x') already exists

CREATE UNIQUE INDEX t_ok ON t (c, a)
----
ok: index created over 4 rows

CREATE INDEX t_c ON t (a)
----
error: line 1, column 18: index "t_c" already exists on table t

CREATE INDEX t_n ON t (nope)
----
error: line 1, column 18: column "nope" does not exist in table t
