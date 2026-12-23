CREATE TABLE emp (id INT PRIMARY KEY, name TEXT, dept INT, pay INT)
----
ok: table created

CREATE TABLE dept (id INT PRIMARY KEY, title TEXT)
----
ok: table created

INSERT INTO dept VALUES (1, 'Eng'), (2, 'Ops'), (3, 'Empty')
----
ok: 3 rows

INSERT INTO emp VALUES (1, 'Ada', 1, 300), (2, 'Bob', 1, 200), (3, 'Cy', 2, 100), (4, 'Dee', NULL, 50), (5, 'Eve', 2, NULL)
----
ok: 5 rows

SELECT name FROM emp WHERE pay > 90 ORDER BY pay DESC LIMIT 2
----
name
Ada
Bob

SELECT name FROM emp ORDER BY id LIMIT 2 OFFSET 3
----
name
Dee
Eve

SELECT name, pay FROM emp ORDER BY pay
----
name | pay
Eve | NULL
Dee | 50
Cy | 100
Bob | 200
Ada | 300

SELECT name, pay * 2 AS twice FROM emp ORDER BY twice DESC, 1 LIMIT 3
----
name | twice
Ada | 600
Bob | 400
Cy | 200

SELECT e.name, d.title FROM emp e JOIN dept d ON e.dept = d.id ORDER BY e.id
----
name | title
Ada | Eng
Bob | Eng
Cy | Ops
Eve | Ops

SELECT e.name, d.title FROM emp e LEFT JOIN dept d ON e.dept = d.id ORDER BY e.id
----
name | title
Ada | Eng
Bob | Eng
Cy | Ops
Dee | NULL
Eve | Ops

SELECT d.title, e.name FROM dept d LEFT JOIN emp e ON e.dept = d.id AND e.pay > 150 ORDER BY d.id, e.id
----
title | name
Eng | Ada
Eng | Bob
Ops | NULL
Empty | NULL

SELECT d.title FROM dept d LEFT JOIN emp e ON e.dept = d.id WHERE e.id IS NULL
----
title
Empty

SELECT a.name, b.name, d.title FROM emp a JOIN emp b ON a.dept = b.dept AND a.id < b.id JOIN dept d ON d.id = a.dept ORDER BY 1
----
name | name | title
Ada | Bob | Eng
Cy | Eve | Ops

SELECT COUNT(*), COUNT(pay), SUM(pay), AVG(pay), MIN(pay), MAX(name) FROM emp
----
COUNT(*) | COUNT(pay) | SUM(pay) | AVG(pay) | MIN(pay) | MAX(name)
5 | 4 | 650 | 162.5 | 50 | Eve

SELECT COUNT(*), SUM(pay), MIN(pay) FROM emp WHERE id > 100
----
COUNT(*) | SUM(pay) | MIN(pay)
0 | NULL | NULL

SELECT dept, COUNT(*) AS n, SUM(pay) FROM emp GROUP BY dept ORDER BY dept
----
dept | n | SUM(pay)
NULL | 1 | 50
1 | 2 | 500
2 | 2 | 100

SELECT dept, SUM(pay) FROM emp WHERE id > 100 GROUP BY dept
----
dept | SUM(pay)

SELECT d.title, COUNT(e.id) FROM dept d LEFT JOIN emp e ON e.dept = d.id GROUP BY d.title ORDER BY 2 DESC, 1
----
title | COUNT(e.id)
Eng | 2
Ops | 2
Empty | 0

SELECT dept, MAX(pay) - MIN(pay) AS spread FROM emp GROUP BY dept HAVING COUNT(*) > 1 ORDER BY dept
----
dept | spread
1 | 100
2 | 0

SELECT pay / 100 AS band, COUNT(*) FROM emp GROUP BY pay / 100 ORDER BY band
----
band | COUNT(*)
NULL | 1
0 | 1
1 | 1
2 | 1
3 | 1

SELECT COUNT(DISTINCT dept) FROM emp
----
COUNT(DISTINCT dept)
2

SELECT dept + 1, COUNT(*) FROM emp GROUP BY dept + 1 HAVING dept + 1 > 2
----
dept + 1 | COUNT(*)
3 | 2

SELECT name, COUNT(*) FROM emp GROUP BY dept
----
error: line 1, column 8: column name must appear in GROUP BY or inside an aggregate

SELECT name FROM emp WHERE COUNT(*) > 1
----
error: line 1, column 28: COUNT cannot be used in WHERE

SELECT SUM(COUNT(*)) FROM emp
----
error: line 1, column 12: COUNT cannot be used in another aggregate

SELECT SUM(name) FROM emp
----
error: line 1, column 8: SUM needs numbers, not TEXT

SELECT id FROM emp e JOIN dept d ON e.dept = d.id
----
error: line 1, column 8: column "id" is ambiguous; qualify it with a table name

SELECT * FROM emp JOIN emp ON TRUE
----
error: line 1, column 28: table name "emp" is used twice; give one an alias

SELECT emp.* FROM dept d JOIN emp ON emp.dept = d.id WHERE d.title = 'Ops' ORDER BY id
----
id | name | dept | pay
3 | Cy | 2 | 100
5 | Eve | 2 | NULL

SELECT x.* FROM emp
----
error: line 1, column 8: table "x" is not in the FROM clause

SELECT name FROM emp LIMIT -1
----
error: line 1, column 28: LIMIT needs a non-negative INT, not -1

SELECT name FROM emp ORDER BY 3
----
error: line 1, column 31: position 3 is not in the select list

SELECT name FROM emp WHERE pay
----
error: line 1, column 28: WHERE needs a BOOL condition, not INT
