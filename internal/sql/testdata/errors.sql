SELEC 1
----
error: line 1, column 1: expected a statement such as SELECT, INSERT or CREATE but found "SELEC"

SELECT 1 FROM
----
error: line 1, column 14: expected a table name but found end of input

SELECT
  a,
  b c d
FROM t
----
error: line 3, column 7: unexpected "d" after the end of the statement

SELECT * FROM missing
----
error: line 1, column 22: table "missing" does not exist

SELECT 'abc
----
error: line 1, column 8: string is never closed with '

SELECT "abc
----
error: line 1, column 8: quoted name is never closed with "

SELECT 1 /* open
----
error: line 1, column 10: comment is never closed with */

INSERT INTO t VALUES 1
----
error: line 1, column 22: expected "(" but found "1"

CREATE TABLE t (a BLOB PRIMARY KEY)
----
error: line 1, column 19: expected a type (INT, FLOAT, TEXT or BOOL) but found "BLOB"

CREATE TABLE t (a INT PRIMARY KEY, b INT PRIMARY KEY)
----
error: line 1, column 42: table t has more than one PRIMARY KEY

CREATE TABLE select (a INT PRIMARY KEY)
----
error: line 1, column 14: expected a table name but found the reserved word SELECT (put it in double quotes to use it as a name)

SELECT 12abc
----
error: line 1, column 8: a number cannot be followed directly by 'a'

SELECT foo(1)
----
error: line 1, column 8: unknown function foo (supported: COUNT, SUM, AVG, MIN, MAX)

SELECT a, b FROM t, u
----
error: line 1, column 19: comma joins are not supported; use JOIN ... ON

SELECT DISTINCT a FROM t
----
error: line 1, column 8: SELECT DISTINCT is not supported; use GROUP BY

SELECT 1; SELECT 2
----
error: line 1, column 1: expected one statement but found 2

SELECT @
----
error: line 1, column 8: unexpected character '@'

SELECT (1 + 2
----
error: line 1, column 14: expected ")" but found end of input

SELECT 1 NOT 2
----
error: line 1, column 14: expected IN, LIKE or BETWEEN after NOT but found "2"

SELECT SUM(*)
----
error: line 1, column 8: SUM(*) is not valid; only COUNT accepts *

SELECT ?
----
error: line 1, column 8: no value was given for parameter 1
