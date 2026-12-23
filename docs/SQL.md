# SQL

## Statements

```sql
CREATE TABLE [IF NOT EXISTS] name (column type [NOT NULL] [UNIQUE] [PRIMARY KEY], ..., PRIMARY KEY (a, b), UNIQUE (c, d));
DROP TABLE [IF EXISTS] name;
CREATE [UNIQUE] INDEX name ON table (column, ...);
SHOW TABLES;

INSERT INTO table [(column, ...)] VALUES (value, ...), ...;
UPDATE table SET column = expression, ... [WHERE condition];
DELETE FROM table [WHERE condition];

SELECT expression [AS name], ... FROM table [AS alias]
  [JOIN | LEFT JOIN other ON condition] ...
  [WHERE condition] [GROUP BY expression, ...] [HAVING condition]
  [ORDER BY expression [DESC], ...] [LIMIT n] [OFFSET n];

EXPLAIN statement;
BEGIN; COMMIT; ROLLBACK;
```

- **Types:** `INT` (64-bit), `FLOAT` (64-bit), `TEXT` and `BOOL`. Common aliases such as `BIGINT`, `REAL`, `VARCHAR` and `BOOLEAN` work too.
- **Operators:** `+ - * / %`, `||`, `= <> != < <= > >=`, `AND OR NOT`, `IS [NOT] NULL`, `[NOT] IN (...)`, `[NOT] BETWEEN`, `[NOT] LIKE`.
- **Aggregates:** `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`.
- **Parameters:** `?`, filled in from the `args` list of a request.

Every table needs a primary key.

**Not supported:** subqueries, `DISTINCT` (use `GROUP BY`), comma joins (use `JOIN ... ON`), `RIGHT JOIN`, `UNION`, `ALTER TABLE`, `DROP INDEX`, foreign keys, default values, dates and scalar functions.

## NULL

`NULL` means "unknown", so `NULL = NULL` is unknown too, and `WHERE` keeps only rows whose condition is true. Use `IS NULL` to find them. A `UNIQUE` index allows many `NULL`s.

## From text to rows

1. **Lexer** (`lexer.go`): splits text into words, numbers and symbols, and remembers where each one was.
2. **Parser** (`parser.go`): builds a syntax tree with recursive descent. Errors say where: `line 1, column 30: column nam does not exist`.
3. **Planner** (`plan.go`): checks names and types, and picks how to read each table.
4. **Executor** (`exec.go`): runs the plan inside a transaction.

## How tables become keys

Storage only knows sorted keys, so rows must be turned into them:

```
t <table id> <index 0> <primary key>             -> the whole row
t <table id> <index n> <columns> <primary key>   -> the primary key of the row
```

A unique index leaves out the primary key at the end. Two transactions that insert the same value then write the *same key*, and the normal conflict check rejects one of them.

`encodeKey` in `encoding.go` makes sure that keys sort exactly like the values they stand for: negative numbers before positive ones, `NULL` first, and `'a'` before `'ab'`. A range condition is then just a scan between two keys.

## Choosing an index

The planner uses fixed rules. The first that applies wins:

1. All columns of a unique index are given: look up one row.
2. The first columns of an index are given by `=`: scan that part of it.
3. A range (`<`, `>`, `BETWEEN`) on an index column: scan the range.
4. Otherwise: read the whole table.

`EXPLAIN` shows the choice:

```
> EXPLAIN SELECT * FROM orders WHERE user_id = 1 AND total > 5;
Range scan on orders using orders_user (user_id = 1)
  Filter: total > 5
```

Joins are nested loops: for each row on the left, look up the matches on the right, through an index if there is one. `OR` and `IN` never use an index.

An index can only make a query faster, never change its result, because every row is still checked against the whole condition. `TestIndexedQueriesMatchFullScans` compares both ways over thousands of random queries and changes.

## Over HTTP

Send JSON to `/v1/sql` on any node. Followers redirect to the leader, and `curl -L` follows that:

```sh
curl -s -L -X POST http://127.0.0.1:8001/v1/sql -H 'Content-Type: application/json' -d '{"sql": "SELECT * FROM users WHERE id = ?", "args": [1]}'
```
```json
{"columns":["id","name"],"rows":[[1,"Ada"]],"affected":0}
```

`BEGIN` returns a `txn` ID to send with each later statement. `POST /v1/session` returns a `session` ID. Send it with a `seq` number that grows with every write, and retries are safe. These IDs are JSON strings, because JavaScript cannot hold large integers exactly.

Requests with an `Origin` header are refused, so that a web page cannot reach a database on your own computer.
