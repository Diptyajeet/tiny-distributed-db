CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, email TEXT UNIQUE, score FLOAT, active BOOL)
----
ok: table created

CREATE TABLE users (id INT PRIMARY KEY)
----
error: line 1, column 14: table "users" already exists

CREATE TABLE IF NOT EXISTS users (id INT PRIMARY KEY)
----
ok: table already exists

CREATE TABLE nokey (a INT)
----
error: line 1, column 14: table "nokey" needs a PRIMARY KEY

CREATE TABLE twice (a INT PRIMARY KEY, A TEXT)
----
error: line 1, column 40: column "A" is defined twice

INSERT INTO users VALUES (1, 'Ada', 'ada@x.org', 9.5, TRUE), (2, 'Bob', NULL, 7, FALSE), (3, 'Cy', NULL, NULL, NULL)
----
ok: 3 rows

INSERT INTO users (name, id) VALUES ('Dee', 4)
----
ok: 1 rows

INSERT INTO users (id) VALUES (5)
----
error: column name of table users cannot be NULL

INSERT INTO users VALUES (1, 'Dup', NULL, 0, TRUE)
----
error: duplicate primary key in table users: (id) = (1) already exists

INSERT INTO users VALUES (6, 'Eve', 'ada@x.org', 0, TRUE)
----
error: duplicate value for unique index users_email_key: (email) = ('ada@x.org') already exists

INSERT INTO users VALUES ('x', 'Eve', NULL, 0, TRUE)
----
error: line 1, column 27: column id is INT and cannot hold 'x'

INSERT INTO users VALUES (6, 'Eve')
----
error: line 1, column 27: expected 5 values but found 2

INSERT INTO users (id, nope) VALUES (6, 1)
----
error: line 1, column 19: column "nope" does not exist in table users

SELECT * FROM users
----
id | name | email | score | active
1 | Ada | ada@x.org | 9.5 | true
2 | Bob | NULL | 7.0 | false
3 | Cy | NULL | NULL | NULL
4 | Dee | NULL | NULL | NULL

UPDATE users SET id = id + 1
----
ok: 4 rows

SELECT id, name FROM users ORDER BY id
----
id | name
2 | Ada
3 | Bob
4 | Cy
5 | Dee

UPDATE users SET score = 1.5, active = NOT active WHERE name = 'Bob'
----
ok: 1 rows

UPDATE users SET id = 2 WHERE id = 3
----
error: duplicate primary key in table users: (id) = (2) already exists

UPDATE users SET name = NULL WHERE id = 3
----
error: column name of table users cannot be NULL

UPDATE users SET id = 2.5 WHERE id = 3
----
error: line 1, column 23: column id is INT and cannot hold 2.5

DELETE FROM users WHERE score IS NULL
----
ok: 2 rows

SELECT * FROM users ORDER BY id DESC
----
id | name | email | score | active
3 | Bob | NULL | 1.5 | true
2 | Ada | ada@x.org | 9.5 | true

SHOW TABLES
----
table | columns | indexes
users | id INT NOT NULL, name TEXT NOT NULL, email TEXT, score FLOAT, active BOOL | PRIMARY (id), UNIQUE users_email_key (email)

DROP TABLE users
----
ok: table dropped

SELECT * FROM users
----
error: line 1, column 20: table "users" does not exist

DROP TABLE users
----
error: line 1, column 12: table "users" does not exist

DROP TABLE IF EXISTS users
----
ok: table does not exist
