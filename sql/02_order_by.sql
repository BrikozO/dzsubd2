-- 2.1. Две копии одной истории с одинаковыми колонками и гранулами.
DROP TABLE IF EXISTS takt.hw_events_country;
DROP TABLE IF EXISTS takt.hw_events_time;

CREATE TABLE takt.hw_events_time AS takt.listening_events
ENGINE = MergeTree
ORDER BY ended_at
SETTINGS index_granularity = 8192, index_granularity_bytes = 0;

CREATE TABLE takt.hw_events_country AS takt.hw_events_time
ENGINE = MergeTree
ORDER BY (country, ended_at)
SETTINGS index_granularity = 8192, index_granularity_bytes = 0;

INSERT INTO takt.hw_events_time
SELECT * FROM takt.listening_events
WHERE ended_at >= toDateTime('2026-10-13 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-27 00:00:00', 'UTC');
INSERT INTO takt.hw_events_country SELECT * FROM takt.hw_events_time;

OPTIMIZE TABLE takt.hw_events_time FINAL;
OPTIMIZE TABLE takt.hw_events_country FINAL;

SELECT table, count() AS active_parts, sum(rows) AS events
FROM system.parts
WHERE database = 'takt' AND active
  AND table IN ('hw_events_time', 'hw_events_country')
GROUP BY table
ORDER BY table;

SHOW CREATE TABLE takt.hw_events_time FORMAT TSVRaw;
SHOW CREATE TABLE takt.hw_events_country FORMAT TSVRaw;

-- Прогноз: ключ со страной первым сузит чтение для DE. Для всех стран
-- ожидаем меньше гранул у ключа по времени: весь день образует один диапазон.
-- Метки запроса и начало замера относятся к текущему сеансу клиента.
CREATE TEMPORARY TABLE hw2_measurement_start ENGINE = Memory AS
SELECT now64(6) AS started_at;

SET log_comment = 'hw2_time_de';
-- 2.2a. time_de: ответ.
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_time
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
  AND country = 'DE'
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0;

SET log_comment = 'hw2_country_de';
-- 2.2b. country_de: ответ.
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_country
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
  AND country = 'DE'
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0;

SET log_comment = 'hw2_time_all';
-- 2.2c. time_all: ответ.
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_time
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0;

SET log_comment = 'hw2_country_all';
-- 2.2d. country_all: ответ.
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_country
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0;

SET log_comment = '';

-- 2.2a. time_de: план.
EXPLAIN indexes = 1
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_time
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
  AND country = 'DE'
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0
FORMAT TSVRaw;

-- 2.2b. country_de: план.
EXPLAIN indexes = 1
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_country
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
  AND country = 'DE'
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0
FORMAT TSVRaw;

-- 2.2c. time_all: план.
EXPLAIN indexes = 1
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_time
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0
FORMAT TSVRaw;

-- 2.2d. country_all: план.
EXPLAIN indexes = 1
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.hw_events_country
WHERE ended_at >= toDateTime('2026-10-24 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-25 00:00:00', 'UTC')
GROUP BY country
ORDER BY country
SETTINGS
    max_threads = 4,
    use_query_cache = 0,
    use_query_condition_cache = 0,
    optimize_move_to_prewhere = 0
FORMAT TSVRaw;

-- 2.2. Строки и байты четырёх завершённых SELECT в этом прогоне.
SYSTEM FLUSH LOGS;
SELECT
    log_comment AS measurement,
    query_id,
    read_rows,
    read_bytes
FROM system.query_log
WHERE type = 'QueryFinish' AND is_initial_query AND query_kind = 'Select'
  AND user = currentUser()
  AND query_start_time_microseconds >= (SELECT started_at FROM hw2_measurement_start)
  AND log_comment IN ('hw2_time_de', 'hw2_country_de', 'hw2_time_all', 'hw2_country_all')
ORDER BY query_start_time_microseconds;

DROP TEMPORARY TABLE hw2_measurement_start;
