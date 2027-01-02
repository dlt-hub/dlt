-- Queries that DuckDB or sqlglot cannot run. Only the tables with `shop.` are in the dataset, and
-- the dlt schema has only the table `users`.

-- name: postgres_quoted_cte
-- dialect: postgres
WITH "USERS" AS (SELECT 1 AS id) SELECT id FROM shop.users

-- name: postgres_letter_case_differs
-- dialect: postgres
WITH Users AS (SELECT 1 AS id) SELECT id FROM users

-- name: snowflake_quoted_table
-- dialect: snowflake
WITH users AS (SELECT 1 AS id) SELECT id FROM "users"

-- name: clickhouse_case_sensitive
-- dialect: clickhouse
WITH USERS AS (SELECT 1 AS id) SELECT id FROM shop.users

-- name: clickhouse_value_in_with
-- dialect: clickhouse
WITH 21 AS users SELECT id FROM shop.users

-- name: mysql_case_insensitive
-- dialect: mysql
WITH BIG AS (SELECT id FROM shop.users) SELECT id FROM big

-- name: tsql_recursive
-- dialect: tsql
WITH users AS (SELECT 1 AS id UNION ALL SELECT id FROM users) SELECT id FROM users

-- name: tsql_not_recursive
-- dialect: tsql
WITH users AS (SELECT id FROM shop.users) SELECT id FROM users

-- name: snowflake_recursive
-- dialect: snowflake
WITH users AS (SELECT 1 AS id UNION ALL SELECT id FROM users) SELECT id FROM users

-- name: sqlite_recursive
-- dialect: sqlite
WITH users AS (SELECT 1 AS id UNION ALL SELECT id FROM users) SELECT id FROM users

-- name: sqlite_reads_later_cte
-- dialect: sqlite
WITH a AS (SELECT id FROM b), b AS (SELECT id FROM shop.users) SELECT id FROM a

-- name: postgres_later_cte_named_as_table
-- dialect: postgres
WITH a AS (SELECT id FROM shop.users), users AS (SELECT 1 AS id) SELECT id FROM a

-- name: postgres_reads_later_cte
-- dialect: postgres
WITH RECURSIVE a AS (SELECT id FROM b), b AS (SELECT id FROM shop.users) SELECT id FROM a

-- name: duckdb_recursive_in_parentheses
-- dialect: duckdb
WITH RECURSIVE users AS ((SELECT 1 AS id UNION SELECT id FROM users)) SELECT id FROM users

-- name: duckdb_limit_of_union
-- dialect: duckdb
WITH users AS (SELECT 1 AS n) SELECT 2 AS id UNION ALL SELECT 3 LIMIT (SELECT n FROM users)

-- name: tsql_other_database
-- dialect: tsql
SELECT u.id FROM shop.users AS u CROSS JOIN other_db..users AS o

-- name: databricks_hint
-- dialect: databricks
SELECT /*+ BROADCAST(b) */ a.id FROM shop.users AS a INNER JOIN shop.users AS b ON a.id = b.id

-- name: sqlite_index_hint
-- dialect: sqlite
-- min_sqlglot: 28.0.0
SELECT u.id FROM shop.users AS u INDEXED BY ix_users WHERE u.id = 2

-- name: duckdb_file
-- dialect: duckdb
SELECT f.id FROM 'users.csv' AS f

-- name: oracle_dual
-- dialect: oracle
SELECT 1 AS id FROM DUAL
