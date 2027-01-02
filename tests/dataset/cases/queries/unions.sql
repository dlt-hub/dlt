-- `UNION` and other set operations. They load only inside of a single `SELECT`.

-- name: union_all
-- rows: [[1], [2], [3], [10], [20], [30]]
-- raises: is not a single `SELECT` statement
SELECT id FROM users UNION ALL SELECT id FROM orders

-- name: union_all_in_parentheses
-- rows: [[1], [2], [3], [10], [20], [30]]
-- raises: is not a single `SELECT` statement
(SELECT id FROM users UNION ALL SELECT id FROM orders)

-- name: select_in_parentheses
-- rows: [[1], [2], [3]]
-- raises: is not a single `SELECT` statement
(SELECT id FROM users)

-- name: star_over_parentheses
-- rows: [[1], [2], [3]]
SELECT * FROM ((SELECT id FROM users)) AS t

-- name: except
-- rows: [[2], [3]]
SELECT * FROM (SELECT id FROM users EXCEPT SELECT user_id FROM orders) AS t

-- name: intersect
-- rows: [[1]]
SELECT * FROM (SELECT id FROM users INTERSECT SELECT user_id FROM orders) AS t
