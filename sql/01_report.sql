-- Источник для заданий 1, 2 и 4. Все границы времени заданы в UTC.
SELECT
    version() AS clickhouse_version,
    count() AS events,
    min(ended_at) AS first_event_utc,
    max(ended_at) AS last_event_utc,
    countIf(ended_at >= toDateTime('2026-10-13 00:00:00', 'UTC')
        AND ended_at < toDateTime('2026-10-27 00:00:00', 'UTC')) AS history_events
FROM takt.listening_events;

-- 1.1. Отчёт за неделю по всем платформам и версиям приложения.
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM takt.listening_events
WHERE ended_at >= toDateTime('2026-10-20 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-27 00:00:00', 'UTC')
GROUP BY country
ORDER BY country;

-- 1.2. Тот же запрос на семи контрольных событиях.
SELECT
    country,
    count() AS events_total,
    countIf(played_seconds < 20) AS events_under_20,
    round(100.0 * events_under_20 / events_total, 2) AS under_20_percent
FROM values(
    'ended_at DateTime(\'UTC\'), country String, user_id UInt64, played_seconds UInt32',
    ('2026-10-19 23:59:59', 'RU', 101, 5),
    ('2026-10-20 00:00:00', 'RU', 101, 19),
    ('2026-10-22 12:00:00', 'RU', 101, 20),
    ('2026-10-26 23:59:59', 'RU', 102, 21),
    ('2026-10-27 00:00:00', 'RU', 103, 1),
    ('2026-10-21 10:00:00', 'KZ', 201, 5),
    ('2026-10-21 10:01:00', 'KZ', 201, 20)
)
WHERE ended_at >= toDateTime('2026-10-20 00:00:00', 'UTC')
  AND ended_at < toDateTime('2026-10-27 00:00:00', 'UTC')
GROUP BY country
ORDER BY country;
