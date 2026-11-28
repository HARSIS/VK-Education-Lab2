-- Выполняется в Trino, не в исходной PostgreSQL.
-- 1. Сырые события (операции r=snapshot, c=create, u=update, d=delete).
SELECT robot_id, op, event_time, kafka_offset, workshop, responsible, status
FROM iceberg.bronze.robot_events ORDER BY kafka_offset;

-- 2. Полная история с интервалами.
SELECT robot_id, model, workshop, responsible, status, valid_from, valid_to, is_current
FROM iceberg.silver.robot_history ORDER BY robot_id, kafka_offset;

-- 3. Актуальное состояние (удалённый робот 3 отсутствует).
SELECT robot_id, workshop, responsible, status
FROM iceberg.silver.robot_history WHERE is_current ORDER BY robot_id;

-- 4. Состояние на момент первого переезда робота 1.
-- Берём реальную дату из CDC-события, а не выдуманную дату из примера.
WITH point AS (
    SELECT min(valid_from) AS t FROM iceberg.silver.robot_history
    WHERE robot_id=1 AND workshop=from_utf8(from_hex('d0a6d0b5d1852032'))
)
SELECT h.robot_id, h.workshop, h.responsible, h.status, p.t AS requested_at
FROM iceberg.silver.robot_history h CROSS JOIN point p
WHERE h.robot_id=1 AND h.valid_from <= p.t AND (h.valid_to > p.t OR h.valid_to IS NULL);

-- 5. Длительность состояний (в секундах).
SELECT robot_id, status, sum(date_diff('second', valid_from, coalesce(valid_to, current_timestamp))) AS seconds
FROM iceberg.silver.robot_history GROUP BY robot_id, status ORDER BY robot_id, status;

-- 6. Проверка: не должно быть нескольких актуальных версий одного объекта.
SELECT robot_id, count(*) AS active_versions FROM iceberg.silver.robot_history
WHERE is_current GROUP BY robot_id HAVING count(*) > 1;

