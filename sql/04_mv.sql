-- 4.1. Хронология важна. Каждый новый опыт начинается с подготовки источника.
DROP VIEW IF EXISTS takt.hw_country_hourly_mv;
DROP TABLE IF EXISTS takt.hw_country_hourly;
DROP TABLE IF EXISTS takt.hw_mv_events;

CREATE TABLE takt.hw_mv_events
(
    ended_at DateTime('UTC'),
    country String,
    played_seconds UInt32
)
ENGINE = MergeTree ORDER BY ended_at;

INSERT INTO takt.hw_mv_events (ended_at, country, played_seconds)
SELECT ended_at, country, played_seconds
FROM takt.listening_events
WHERE ended_at >= toDateTime('2026-10-13 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-27 00:00:00', 'UTC');

CREATE TABLE takt.hw_country_hourly
(
    hour DateTime('UTC'),
    country String,
    events UInt64,
    events_under_20 UInt64,
    total_seconds UInt64
)
ENGINE = SummingMergeTree((events, events_under_20, total_seconds))
ORDER BY (hour, country);

SELECT count() AS source_events FROM takt.hw_mv_events;

CREATE MATERIALIZED VIEW takt.hw_country_hourly_mv TO takt.hw_country_hourly AS
SELECT
    toStartOfHour(ended_at) AS hour,
    country,
    count() AS events,
    countIf(played_seconds < 20) AS events_under_20,
    sum(played_seconds) AS total_seconds
FROM takt.hw_mv_events
GROUP BY hour, country;

SELECT count() AS stored_rows FROM takt.hw_country_hourly;

-- 4.2. Заполняем историю в целевой таблице один раз, до контрольных вставок.
INSERT INTO takt.hw_country_hourly (hour, country, events, events_under_20, total_seconds)
SELECT
    toStartOfHour(ended_at) AS hour,
    country,
    count() AS events,
    countIf(played_seconds < 20) AS events_under_20,
    sum(played_seconds) AS total_seconds
FROM takt.hw_mv_events
GROUP BY hour, country;

-- 4.2. После истории. Сравниваем три показателя по каждому часу и стране.
SELECT count() AS mismatching_groups
FROM
(
    SELECT hour, country
    FROM
    (
        SELECT
            toStartOfHour(ended_at) AS hour, country,
            toInt64(count()) AS events_delta,
            toInt64(countIf(played_seconds < 20)) AS short_delta,
            toInt64(sum(played_seconds)) AS seconds_delta
        FROM takt.hw_mv_events
        GROUP BY hour, country
        UNION ALL
        SELECT hour, country, -toInt64(events), -toInt64(events_under_20), -toInt64(total_seconds)
        FROM takt.hw_country_hourly
    )
    GROUP BY hour, country
    HAVING sum(events_delta) != 0 OR sum(short_delta) != 0 OR sum(seconds_delta) != 0
);

-- 4.3. Порция А.
INSERT INTO takt.hw_mv_events (ended_at, country, played_seconds) VALUES
    ('2026-10-27 19:01:00', 'RU', 5),
    ('2026-10-27 19:02:00', 'RU', 19),
    ('2026-10-27 19:03:00', 'RU', 20),
    ('2026-10-27 19:04:00', 'RU', 40),
    ('2026-10-27 19:05:00', 'KZ', 25);

-- 4.3. Отчёт после А.
SELECT
    hour, country,
    sum(events) AS event_count,
    sum(events_under_20) AS short_count,
    sum(total_seconds) AS seconds_sum,
    round(100.0 * short_count / event_count, 2) AS short_percent,
    round(seconds_sum / event_count, 2) AS avg_seconds
FROM takt.hw_country_hourly
WHERE hour >= toDateTime('2026-10-27 19:00:00', 'UTC')
  AND hour < toDateTime('2026-10-27 21:00:00', 'UTC')
GROUP BY hour, country
ORDER BY hour, country;

-- 4.2. После А.
SELECT count() AS mismatching_groups
FROM
(
    SELECT hour, country
    FROM
    (
        SELECT
            toStartOfHour(ended_at) AS hour, country,
            toInt64(count()) AS events_delta,
            toInt64(countIf(played_seconds < 20)) AS short_delta,
            toInt64(sum(played_seconds)) AS seconds_delta
        FROM takt.hw_mv_events
        GROUP BY hour, country
        UNION ALL
        SELECT hour, country, -toInt64(events), -toInt64(events_under_20), -toInt64(total_seconds)
        FROM takt.hw_country_hourly
    )
    GROUP BY hour, country
    HAVING sum(events_delta) != 0 OR sum(short_delta) != 0 OR sum(seconds_delta) != 0
);

-- 4.4. Историческая группа до Б.
SELECT
    hour, country,
    sum(events) AS event_count,
    sum(events_under_20) AS short_count,
    sum(total_seconds) AS seconds_sum,
    round(100.0 * short_count / event_count, 2) AS short_percent,
    round(seconds_sum / event_count, 2) AS avg_seconds
FROM takt.hw_country_hourly
WHERE hour = toDateTime('2026-10-24 12:00:00', 'UTC') AND country = 'RU'
GROUP BY hour, country
ORDER BY hour, country;

-- 4.3. Порция Б. Третья строка относится к уже обработанному часу истории.
INSERT INTO takt.hw_mv_events (ended_at, country, played_seconds) VALUES
    ('2026-10-27 19:00:00', 'RU', 1),
    ('2026-10-27 20:00:00', 'RU', 10),
    ('2026-10-24 12:34:00', 'RU', 7);

-- 4.3. Отчёт после Б.
SELECT
    hour, country,
    sum(events) AS event_count,
    sum(events_under_20) AS short_count,
    sum(total_seconds) AS seconds_sum,
    round(100.0 * short_count / event_count, 2) AS short_percent,
    round(seconds_sum / event_count, 2) AS avg_seconds
FROM takt.hw_country_hourly
WHERE hour >= toDateTime('2026-10-27 19:00:00', 'UTC')
  AND hour < toDateTime('2026-10-27 21:00:00', 'UTC')
GROUP BY hour, country
ORDER BY hour, country;

-- 4.4. Историческая группа после Б.
SELECT
    hour, country,
    sum(events) AS event_count,
    sum(events_under_20) AS short_count,
    sum(total_seconds) AS seconds_sum,
    round(100.0 * short_count / event_count, 2) AS short_percent,
    round(seconds_sum / event_count, 2) AS avg_seconds
FROM takt.hw_country_hourly
WHERE hour = toDateTime('2026-10-24 12:00:00', 'UTC') AND country = 'RU'
GROUP BY hour, country
ORDER BY hour, country;

-- 4.2. После Б.
SELECT count() AS mismatching_groups
FROM
(
    SELECT hour, country
    FROM
    (
        SELECT
            toStartOfHour(ended_at) AS hour, country,
            toInt64(count()) AS events_delta,
            toInt64(countIf(played_seconds < 20)) AS short_delta,
            toInt64(sum(played_seconds)) AS seconds_delta
        FROM takt.hw_mv_events
        GROUP BY hour, country
        UNION ALL
        SELECT hour, country, -toInt64(events), -toInt64(events_under_20), -toInt64(total_seconds)
        FROM takt.hw_country_hourly
    )
    GROUP BY hour, country
    HAVING sum(events_delta) != 0 OR sum(short_delta) != 0 OR sum(seconds_delta) != 0
);

-- 4.4. Источник опыта после пяти строк А и трёх строк Б.
SELECT count() AS source_events FROM takt.hw_mv_events;
