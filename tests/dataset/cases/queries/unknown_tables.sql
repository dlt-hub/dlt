-- Tables that are not in the dlt schema: `notes` in the dataset and `regions` in `main`.

-- name: column_with_cast
-- rows: [["first"], ["second"]]
SELECT CAST(n.note AS TEXT) AS note FROM notes AS n

-- name: joined_with_known_table
-- rows: [["Ann", "first"], ["Bob", "second"]]
SELECT u.name, CAST(n.note AS TEXT) AS note FROM users AS u JOIN notes AS n ON n.user_id = u.id

-- name: read_in_where
-- rows: [[1], [2]]
SELECT id FROM users WHERE id IN (SELECT n.user_id FROM notes AS n)

-- name: read_in_cte
-- rows: [["first"], ["second"]]
WITH notes AS (SELECT CAST(n.note AS TEXT) AS note FROM notes AS n) SELECT note FROM notes

-- name: other_dataset
-- rows: [["north"]]
SELECT CAST(r.region AS TEXT) AS region FROM main.regions AS r

-- name: system_view
-- rows: [["users"]]
SELECT CAST(t.table_name AS TEXT) AS table_name FROM information_schema.tables AS t
WHERE t.table_schema = 'shop' AND t.table_name = 'users'

-- name: table_function
-- rows: [[20], [30]]
SELECT CAST(f.id AS BIGINT) AS id FROM shop.find_orders(20) AS f

-- name: builtin_table_function
-- rows: [[0], [1]]
SELECT CAST(r.range AS BIGINT) AS id FROM range(2) AS r

-- name: column_without_cast
-- rows: [["first"], ["second"]]
-- raises: with the `columns` hint
SELECT n.note FROM notes AS n

-- name: column_without_qualifier
-- raises: Table `notes` is not in the schema
SELECT note FROM notes

-- name: star
-- raises: cannot expand `*`
SELECT * FROM notes
