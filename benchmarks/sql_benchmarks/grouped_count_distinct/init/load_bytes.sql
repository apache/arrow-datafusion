-- Four rows per (group, selected value). The two rejected rows carry a different value.
CREATE TABLE grouped_distinct AS
WITH copies AS (
    SELECT value / 4 AS pair_id, value % 4 AS copy_id
    FROM range(${GROUPED_DISTINCT_ROWS:-4000000})
)
SELECT pair_id % 65536 AS g, copy_id,
       arrow_cast(rpad(CAST(2 * (pair_id / 65536) + copy_id % 2 AS VARCHAR), 128, 'x'), 'Utf8View') AS shared_x,
       arrow_cast(rpad(CAST(2 * pair_id + copy_id % 2 AS VARCHAR), 128, 'x'), 'Utf8View') AS unique_x
FROM copies;
