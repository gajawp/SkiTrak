-- Run with psql -X against the SkiTrak Assignment 3 database.
-- The values below sample the seeded skier and the 500-ride batch trial.
\set ON_ERROR_STOP on
\set skier 101
\set resort 1
\set season 2026
\set day 23
\pset pager off
\pset footer off

BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL search_path TO public, pg_catalog;

\echo 'Database and index inventory'
SELECT current_database() AS database, current_setting('server_version') AS postgres_version,
       (SELECT count(*) FROM swipe) AS persisted_rides;
SELECT relname AS table_name, indexrelname AS index_name, pg_size_pretty(pg_relation_size(indexrelid)) AS index_size,
       pg_get_indexdef(indexrelid) AS definition
FROM pg_stat_user_indexes
WHERE schemaname = 'public' AND relname IN ('swipe', 'skier_day', 'swipe_second')
ORDER BY relname, indexrelname;

-- Use a populated historical window. The test data may be days old when rerun.
SELECT date_trunc('second', occurred_at) AS window_start
FROM swipe WHERE season_id = :season AND day_id = :day
GROUP BY 1 ORDER BY count(*) DESC, 1 LIMIT 1
\gset
SELECT :'window_start'::timestamptz + interval '1 second' AS window_end
\gset
\echo 'Skier' :skier '| resort' :resort '| season' :season '| ski day' :day
\echo 'Activity window (start inclusive, end exclusive)' :window_start 'to' :window_end

\echo 'Selectivity: rows matching the filter, before grouping or LIMIT'
WITH rides AS (
    SELECT count(*) AS total,
           count(*) FILTER (WHERE skier_id = :skier) AS skier_matches,
           count(*) FILTER (WHERE occurred_at >= :'window_start'::timestamptz
                            AND occurred_at < :'window_end'::timestamptz) AS window_matches
    FROM swipe
), days AS (
    SELECT count(*) AS total,
           count(*) FILTER (WHERE skier_id = :skier) AS skier_matches,
           count(*) FILTER (WHERE resort_id = :resort AND season_id = :season
                            AND day_id = :day) AS board_matches
    FROM skier_day
), samples AS (
    SELECT 1 AS seq, 'Skier stats' AS query_name, 'swipe' AS relation,
           skier_matches AS matched, total FROM rides
    UNION ALL SELECT 2, 'Daily leaderboard', 'skier_day', board_matches, total FROM days
    UNION ALL SELECT 3, 'Visited resorts', 'skier_day', skier_matches, total FROM days
    UNION ALL SELECT 4, 'Active skiers', 'swipe', window_matches, total FROM rides
)
SELECT query_name, relation, matched AS matching_rows, total AS table_rows,
       round(100.0 * matched / nullif(total, 0), 4) AS percent_matched
FROM samples ORDER BY seq;

\echo '1. Skier stats'
EXPLAIN (ANALYZE, BUFFERS)
SELECT resort_id, season_id, day_id, lift_id, count(*) AS runs, sum(vertical)::bigint AS vertical
FROM swipe WHERE skier_id = :skier
GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4;

\echo '2. Daily leaderboard, top 100'
EXPLAIN (ANALYZE, BUFFERS)
SELECT skier_id, vertical FROM skier_day
WHERE resort_id = :resort AND season_id = :season AND day_id = :day
ORDER BY vertical DESC, skier_id LIMIT 100;

\echo '3. Visited resorts'
EXPLAIN (ANALYZE, BUFFERS)
SELECT resort_id, max(last_activity) AS last_activity FROM skier_day
WHERE skier_id = :skier GROUP BY resort_id ORDER BY last_activity DESC, resort_id;

\echo '4. Active skiers in the selected second'
EXPLAIN (ANALYZE, BUFFERS)
SELECT coalesce(sum(bit_count(mask::bit(64))), 0)::bigint AS count FROM (
    SELECT skier_id / 64 AS block, bit_or(1::bigint << mod(skier_id, 64)) AS mask
    FROM swipe WHERE occurred_at >= :'window_start'::timestamptz
               AND occurred_at < :'window_end'::timestamptz
    GROUP BY 1
) occupied;

COMMIT;
