-- Joins. `users.id` and `orders.id` are primary keys.

-- name: left_join_primary_key
-- rows: [[1, 10], [1, 20], [2, null], [3, null]]
-- min_sqlglot: 30.40.0
SELECT u.id, o.id AS order_id FROM users AS u LEFT JOIN orders AS o ON o.user_id = u.id

-- name: right_join_primary_key
-- rows: [[1, 10], [1, 20], [null, 30]]
-- min_sqlglot: 30.40.0
SELECT u.id, o.id AS order_id FROM users AS u RIGHT JOIN orders AS o ON o.user_id = u.id

-- name: full_join_primary_key
-- rows: [[1, 10], [1, 20], [2, null], [3, null], [null, 30]]
-- min_sqlglot: 30.40.0
SELECT u.id, o.id AS order_id FROM users AS u FULL JOIN orders AS o ON o.user_id = u.id

-- name: left_join_primary_key_in_cte
-- rows: [[1, 10], [1, 20], [2, null], [3, null]]
-- min_sqlglot: 30.40.0
WITH joined AS (
    SELECT u.id, o.id AS order_id FROM users AS u LEFT JOIN orders AS o ON o.user_id = u.id
)
SELECT * FROM joined

-- name: lateral
-- rows: [[1, 2], [2, 0], [3, 0]]
SELECT u.id, CAST(l.n AS BIGINT) AS n
FROM users AS u, LATERAL (SELECT count(*) AS n FROM orders AS o WHERE o.user_id = u.id) AS l

-- name: using
-- rows: [[1, 10, "Ann", 5], [1, 20, "Ann", 7]]
SELECT user_id, order_id, name, amount
FROM (SELECT id AS user_id, name FROM users) AS u
JOIN (SELECT id AS order_id, user_id, amount FROM orders) AS o USING (user_id)

-- name: using_star
-- rows: [[1, "Ann", 10], [1, "Ann", 20]]
SELECT * FROM (SELECT id AS user_id, name FROM users) AS u
JOIN (SELECT user_id, id AS order_id FROM orders) AS o USING (user_id)

-- name: natural_join_star
-- rows: [[1, "Ann", 10], [1, "Ann", 20]]
-- min_sqlglot: 30.40.0
SELECT * FROM (SELECT id AS user_id, name FROM users) AS u
NATURAL JOIN (SELECT user_id, id AS order_id FROM orders) AS o
