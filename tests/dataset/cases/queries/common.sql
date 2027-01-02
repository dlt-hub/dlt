-- Queries that run on every SQL destination. The local and the load tests share them.

-- name: renamed_column
-- rows: [[1], [2], [3]]
SELECT id AS user_id FROM users

-- name: inner_join
-- rows: [["Ann", 10], ["Ann", 20]]
SELECT u.name, o.id AS order_id FROM users AS u JOIN orders AS o ON o.user_id = u.id

-- name: left_join
-- rows: [[1, 5], [1, 7], [2, null], [3, null]]
SELECT u.id, o.amount FROM users AS u LEFT JOIN orders AS o ON o.user_id = u.id

-- name: self_join
-- rows: [[2, 1], [3, 2]]
SELECT a.id, b.id AS previous_id FROM users AS a JOIN users AS b ON b.id = a.id - 1

-- name: star
-- rows: [[1, "Ann"], [2, "Bob"], [3, "Eve"]]
SELECT * FROM users

-- name: star_with_alias
-- rows: [["Ann", 10, 1, 5], ["Ann", 20, 1, 7]]
SELECT u.name, o.* FROM users AS u JOIN orders AS o ON o.user_id = u.id

-- name: star_with_column
-- rows: [[1, "Ann", 2], [2, "Bob", 3], [3, "Eve", 4]]
SELECT *, id + 1 AS next_id FROM users

-- name: star_over_subqueries
-- rows: [[1], [2], [3]]
SELECT * FROM (SELECT s.* FROM (SELECT id FROM users) AS s) AS t

-- name: star_over_union
-- rows: [[1], [2], [3], [10], [20], [30]]
SELECT * FROM (SELECT id FROM users UNION ALL SELECT id FROM orders) AS t

-- name: cte
-- rows: [[2], [3]]
WITH big AS (SELECT id FROM users WHERE id > 1) SELECT id FROM big

-- name: cte_named_as_table
-- rows: [[86], [96], [106]]
WITH users AS (SELECT id + 76 AS id FROM orders) SELECT id FROM users

-- name: cte_named_as_its_table
-- rows: [[2], [3]]
WITH users AS (SELECT id FROM users WHERE id > 1) SELECT id FROM users

-- name: cte_imports_then_named_as_table
-- rows: [[1], [2], [3]]
WITH src AS (SELECT * FROM users), users AS (SELECT id FROM src) SELECT id FROM users

-- name: cte_read_by_later_cte
-- rows: [[78]]
WITH users AS (SELECT 77 AS id), later AS (SELECT id + 1 AS id FROM users) SELECT id FROM later

-- name: cte_read_in_where
-- rows: [[10], [20]]
WITH users AS (SELECT 1 AS id) SELECT id FROM orders WHERE user_id IN (SELECT id FROM users)

-- name: cte_with_union
-- rows: [[1], [2], [3], [4]]
WITH ids AS (SELECT id FROM users UNION ALL SELECT user_id FROM orders WHERE user_id > 1)
SELECT id FROM ids
