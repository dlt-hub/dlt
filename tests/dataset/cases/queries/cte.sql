-- CTEs. `users` and `orders` are also the names of tables in the dataset.

-- name: joined_with_its_table
-- rows: [[2, "Bob"], [3, "Eve"]]
WITH users AS (SELECT id FROM users WHERE id > 1)
SELECT u.id, t.name FROM users AS u JOIN shop.users AS t ON t.id = u.id

-- name: adds_column_to_its_table
-- rows: [[1, "Ann", 5], [2, "Bob", 5], [3, "Eve", 5]]
WITH users AS (SELECT *, 5 AS extra FROM users) SELECT * FROM users

-- name: in_subquery
-- rows: [[77, 10], [77, 20], [77, 30]]
SELECT s.id, o.id AS order_id
FROM (WITH orders AS (SELECT 77 AS id) SELECT id FROM orders) AS s CROSS JOIN orders AS o

-- name: in_cte
-- rows: [[3]]
WITH big AS (WITH users AS (SELECT id FROM users WHERE id > 2) SELECT id FROM users)
SELECT id FROM big

-- name: read_in_unnest
-- rows: [[77]]
WITH users AS (SELECT 77 AS id)
SELECT CAST(unnest((SELECT list(id) FROM users)) AS BIGINT) AS id

-- name: read_by_both_queries_of_union
-- rows: [[2], [3], [4], [5]]
SELECT * FROM (
    WITH users AS (SELECT id + 1 AS id FROM users)
    SELECT id FROM users UNION SELECT id + 1 FROM users
) AS t

-- name: column_names
-- rows: [[1], [2], [3]]
WITH big(user_id) AS (SELECT id FROM users) SELECT user_id FROM big

-- name: materialized
-- rows: [[1], [2], [3]]
WITH big AS MATERIALIZED (SELECT id FROM users) SELECT id FROM big

-- name: quoted
-- rows: [[1], [2], [3]]
WITH "Big Users" AS (SELECT id FROM users) SELECT id FROM "Big Users"

-- name: recursive
-- rows: [[1], [2], [3], [4]]
WITH RECURSIVE users AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM users WHERE id < 4)
SELECT id FROM users

-- name: recursive_reads_table_first
-- rows: [[3], [4], [5]]
WITH RECURSIVE users AS (
    SELECT id FROM users WHERE id > 2 UNION SELECT id + 1 FROM users WHERE id < 5
)
SELECT id FROM users

-- name: recursive_without_union
-- rows: [[1], [2], [3]]
WITH RECURSIVE users AS (SELECT id FROM users) SELECT id FROM users

-- name: union_without_recursive
-- rows: [[1], [2], [3], [77]]
WITH users AS (SELECT 77 AS id UNION ALL SELECT id FROM users) SELECT id FROM users

-- name: letter_case_differs
-- raises: dlt cannot compute the lineage
WITH Big AS (SELECT id FROM users) SELECT id FROM big

-- name: letter_case_differs_with_column_qualifier
-- rows: [[3]]
-- raises: Table `totals` is not in the schema
WITH TOTALS AS (SELECT count(*) AS n FROM users) SELECT totals.n FROM totals

-- name: query_in_parentheses
-- rows: [[1]]
-- raises: is not a single `SELECT` statement
WITH big AS (SELECT id FROM users) (SELECT id FROM big) ORDER BY id LIMIT 1

-- name: query_in_double_parentheses
-- rows: [[1], [2], [3]]
-- raises: is not a single `SELECT` statement
WITH users AS (SELECT id FROM users) ((SELECT CAST(id AS BIGINT) AS id FROM users)) LIMIT 5
