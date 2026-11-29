-- 9. Профиль нагрузки: месяц года × день недели × час UTC.
-- Календарь включает часы без операций. Фильтр склада 0 означает все склады.
WITH
    toDate('2025-01-01') AS date_from,
    toDate('2026-11-15') AS date_to,
    toUInt64(1) AS warehouse_filter,
    calendar AS
    (
        SELECT toDateTime(date_from, 'UTC') + toIntervalHour(number) AS hour_start
        FROM numbers(toUInt64(dateDiff('day', date_from, date_to) + 1) * 24)
    ), participants AS
    (
        SELECT toStartOfHour(f.occurred_at) AS hour_start, f.movement_type,
            arrayJoin(arrayDistinct(arrayFilter(x -> x > 0,
                [ifNull(f.from_warehouse_id, 0), ifNull(f.to_warehouse_id, 0)]))) AS warehouse_id
        FROM warehouse_dwh.v_movement_current AS f
        WHERE toDate(f.occurred_at) BETWEEN date_from AND date_to
            AND (warehouse_filter = 0 OR f.from_warehouse_id = warehouse_filter OR f.to_warehouse_id = warehouse_filter)
    ), actual AS
    (
        SELECT warehouse_id, hour_start, count() AS operations,
            countIf(movement_type = 'RECEIPT') AS receipts,
            countIf(movement_type = 'SHIPMENT') AS shipments,
            countIf(movement_type = 'TRANSFER') AS transfers,
            countIf(movement_type IN ('ADJUSTMENT_IN', 'ADJUSTMENT_OUT')) AS adjustments
        FROM participants
        WHERE warehouse_filter = 0 OR warehouse_id = warehouse_filter
        GROUP BY warehouse_id, hour_start
    ), profile AS
    (
        SELECT w.warehouse_id AS warehouse_id, w.code AS warehouse_code,
            toMonth(c.hour_start) AS month_number, toDayOfWeek(c.hour_start) AS weekday_number,
            toHour(c.hour_start) AS hour_utc, count() AS observed_hours,
            sum(ifNull(a.operations, 0)) AS operation_count,
            sum(ifNull(a.receipts, 0)) AS receipt_count, sum(ifNull(a.shipments, 0)) AS shipment_count,
            sum(ifNull(a.transfers, 0)) AS transfer_count, sum(ifNull(a.adjustments, 0)) AS adjustment_count,
            avg(ifNull(a.operations, 0)) AS average_hourly_operations
        FROM calendar AS c CROSS JOIN warehouse_dwh.v_warehouse_current AS w
        LEFT JOIN actual AS a ON a.warehouse_id = w.warehouse_id AND a.hour_start = c.hour_start
        WHERE warehouse_filter = 0 OR w.warehouse_id = warehouse_filter
        GROUP BY w.warehouse_id, w.code, month_number, weekday_number, hour_utc
    )
SELECT warehouse_id, warehouse_code, month_number, weekday_number,
    ['Пн', 'Вт', 'Ср', 'Чт', 'Пт', 'Сб', 'Вс'][weekday_number] AS weekday,
    hour_utc, observed_hours, operation_count, receipt_count, shipment_count, transfer_count, adjustment_count,
    round(average_hourly_operations, 3) AS average_hourly_load,
    dense_rank() OVER (PARTITION BY warehouse_id ORDER BY average_hourly_operations DESC) AS workload_rank
FROM profile
ORDER BY warehouse_id, workload_rank, month_number, weekday_number, hour_utc
SETTINGS join_use_nulls = 1;
