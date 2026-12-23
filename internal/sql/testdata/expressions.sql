SELECT 1 + 2 * 3, (1 + 2) * 3, 7 / 2, -7 / 2, 7 % 3, 7 / 2.0, - -4
----
1 + (2 * 3) | (1 + 2) * 3 | 7 / 2 | -7 / 2 | 7 % 3 | 7 / 2.0 | - (-4)
7 | 9 | 3 | -3 | 1 | 3.5 | 4

SELECT 'a' || 'b', 'it''s', NULL || 'x'
----
'a' || 'b' | 'it''s' | NULL || 'x'
ab | it's | NULL

SELECT NULL AND FALSE, NULL AND TRUE, NULL OR TRUE, NULL OR FALSE, NOT NULL
----
NULL AND FALSE | NULL AND TRUE | NULL OR TRUE | NULL OR FALSE | NOT NULL
false | NULL | true | NULL | NULL

SELECT NULL = NULL, NULL <> 1, NULL IS NULL, 1 IS NOT NULL, NULL + 1
----
NULL = NULL | NULL <> 1 | NULL IS NULL | 1 IS NOT NULL | NULL + 1
NULL | NULL | true | true | NULL

SELECT 1 IN (1, NULL), 2 IN (1, NULL), 2 NOT IN (1, NULL), 2 NOT IN (1, 3), NULL IN (1)
----
1 IN (1, NULL) | 2 IN (1, NULL) | 2 NOT IN (1, NULL) | 2 NOT IN (1, 3) | NULL IN (1)
true | NULL | NULL | true | NULL

SELECT 5 BETWEEN 1 AND 5, 5 NOT BETWEEN 1 AND 5, 1 = 1.0, 9007199254740993 = 9007199254740992.0
----
(5 >= 1) AND (5 <= 5) | NOT ((5 >= 1) AND (5 <= 5)) | 1 = 1.0 | 9007199254740993 = 9.007199254740992E+15
true | false | true | false

SELECT 'hello' LIKE 'h%o', 'hello' LIKE 'h_o', 'héllo' LIKE 'h_llo', 'abc' NOT LIKE '%b%', '' LIKE '%'
----
'hello' LIKE 'h%o' | 'hello' LIKE 'h_o' | 'héllo' LIKE 'h_llo' | NOT ('abc' LIKE '%b%') | '' LIKE '%'
true | false | true | false | true

SELECT 9223372036854775807 + 1
----
error: line 1, column 28: INT overflow in +

SELECT -9223372036854775808 / -1
----
error: line 1, column 29: INT overflow in /

SELECT -9223372036854775808 * -1
----
error: line 1, column 29: INT overflow in *

SELECT 9223372036854775808
----
error: line 1, column 8: 9223372036854775808 is out of range for INT

SELECT 1 / 0
----
error: line 1, column 10: division by zero

SELECT 1e308 * 10.0
----
error: line 1, column 14: FLOAT overflow in *

SELECT 1 = 'a'
----
error: line 1, column 10: cannot compare INT with TEXT

SELECT 1 AND TRUE
----
error: line 1, column 10: AND needs BOOL on both sides, not INT

SELECT 'a' + 1
----
error: line 1, column 12: + needs numbers, not TEXT

SELECT NOT 1
----
error: line 1, column 8: NOT needs a BOOL, not INT

SELECT 1 < 2 < 3
----
error: line 1, column 14: comparisons cannot be chained; combine them with AND

SELECT TRUE = (1 < 2)
----
TRUE = (1 < 2)
true

SELECT 0.1 + 0.2, 3.0, 1e21, -0.0
----
0.1 + 0.2 | 3.0 | 1E+21 | -0.0
0.30000000000000004 | 3.0 | 1e+21 | -0.0
