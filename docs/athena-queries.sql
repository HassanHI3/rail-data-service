-- Workgroup: rail-data-prod, database: rail_data_prod_rail
-- Always filter on dt (the partition) to keep scans small.

-- Messages per hour
SELECT date_trunc('hour', from_iso8601_timestamp(received_at)) AS hour,
       count(*) AS messages,
       count_if(NOT parsed) AS unparsed
FROM history
WHERE dt = cast(current_date AS varchar)
GROUP BY 1
ORDER BY 1;

-- Everything Darwin said about one train
SELECT received_at, types, payload
FROM history
WHERE dt = '2026-12-08'
  AND contains(rids, '202612087654321')
ORDER BY kafka_partition, kafka_offset;

-- Cancellations by TOC (from schedule messages)
SELECT json_extract_scalar(payload, '$.uR.schedule.toc') AS toc,
       count(DISTINCT json_extract_scalar(payload, '$.uR.schedule.rid')) AS cancelled_services
FROM history
WHERE dt = cast(current_date AS varchar)
  AND contains(types, 'schedule')
  AND json_extract_scalar(payload, '$.uR.schedule.cancelReason') IS NOT NULL
GROUP BY 1
ORDER BY 2 DESC;

-- Planned services per operator for a day (timetable)
SELECT toc, count(*) AS services
FROM timetable
WHERE dt = cast(current_date AS varchar)
  AND passenger
GROUP BY 1
ORDER BY 2 DESC;

-- Calling points for one train from the timetable
SELECT t.rid, t.toc, l.type, l.tpl, l.pta, l.ptd, l.plat
FROM timetable t
CROSS JOIN UNNEST(t.locations) AS u(l)
WHERE t.dt = '2026-12-08'
  AND t.rid = '202612087654321';
