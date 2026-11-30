-- FIRST_LAST_ROWS rows in groups of two whose order is scrambled, so the second
-- row wins in about two thirds of the groups. Ordering columns: `o` (int), `s`
-- (string), `ts` (UTC timestamp, see issue #27046) and `tsn` (the same instants
-- without a time zone).
CREATE TABLE first_last_orderings AS
SELECT value / 2 AS k,
       (value * 7919) % 1000003 AS o,
       value % 977 AS v,
       arrow_cast(
         to_timestamp_micros(1735689600000000 + ((value * 2654435761) % 1000000007) * 1000),
         'Timestamp(Microsecond, Some("UTC"))'
       ) AS ts,
       to_timestamp_micros(1735689600000000 + ((value * 2654435761) % 1000000007) * 1000) AS tsn,
       'user-' || ((value * 2654435761) % 1000000007)::VARCHAR AS s
FROM range(${FIRST_LAST_ROWS:-2000000});
