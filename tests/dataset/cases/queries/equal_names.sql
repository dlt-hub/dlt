-- Several output columns with the same name can be read, but not loaded.

-- name: columns
-- rows: [[1, 10], [1, 20]]
-- raises: `id` in table `query_copy` collides with `id`
SELECT u.id, o.id FROM users AS u JOIN orders AS o ON o.user_id = u.id

-- name: star
-- rows: [[1, "Ann", 10, 1, 5], [1, "Ann", 20, 1, 7]]
-- raises: `id` in table `query_copy` collides with `id`
SELECT * FROM users AS u JOIN orders AS o ON o.user_id = u.id

-- name: after_normalization
-- rows: [[1, 1], [2, 2], [3, 3]]
-- raises: `First Id` in table `query_copy` collides with `First-Id`
SELECT id AS "First-Id", id AS "First Id" FROM users

-- name: only_in_subquery
-- rows: [[9]]
SELECT count(*) AS n FROM (SELECT u.id, o.id FROM users AS u, orders AS o) AS t

-- name: only_in_subquery_with_column_names
-- rows: [[1, 10], [1, 20]]
SELECT * FROM (
    SELECT u.id, o.id FROM users AS u JOIN orders AS o ON o.user_id = u.id
) AS t(user_id, order_id)

-- name: star_over_subquery
-- raises: dlt cannot compute the lineage
-- min_sqlglot: 30.40.0
SELECT * FROM (SELECT u.id, o.id FROM users AS u JOIN orders AS o ON o.user_id = u.id) AS t
