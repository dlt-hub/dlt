-- `*` and its variants.

-- name: exclude
-- rows: [["Ann"], ["Bob"], ["Eve"]]
SELECT * EXCLUDE (id) FROM users

-- name: replace
-- rows: [[1, "ANN"], [2, "BOB"], [3, "EVE"]]
SELECT * REPLACE (upper(name) AS name) FROM users

-- name: values
-- rows: [[1, "a"], [2, "b"]]
SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(id, name)
