-- Сопоставимый вариант задачи главы 4. Общий период: 01.01.2025–31.10.2026 UTC.
WITH actual AS (
    SELECT toStartOfHour(occurred_at) AS hour_start,count() AS operations,
        countIf(movement_type='RECEIPT') AS receipts,countIf(movement_type='SHIPMENT') AS shipments,
        countIf(movement_type='TRANSFER') AS transfers,
        countIf(movement_type IN ('ADJUSTMENT_IN','ADJUSTMENT_OUT')) AS adjustments
    FROM warehouse_dwh.v_movement_current
    WHERE occurred_at>=toDateTime64('2025-01-01 00:00:00',6,'UTC')
        AND occurred_at<toDateTime64('2026-11-01 00:00:00',6,'UTC')
        AND (from_warehouse_id=1 OR to_warehouse_id=1)
    GROUP BY hour_start
), calendar AS (
    SELECT toDateTime('2025-01-01 00:00:00','UTC')+toIntervalHour(number) AS hour_start
    FROM numbers(toUInt64(dateDiff('day',toDate('2025-01-01'),toDate('2026-11-01')))*24)
), profile AS (
    SELECT toMonth(c.hour_start) AS month_number,toDayOfWeek(c.hour_start) AS weekday_number,
        toHour(c.hour_start) AS hour_utc,count() AS observed_hours,
        sum(ifNull(a.operations,0)) AS operation_count,sum(ifNull(a.receipts,0)) AS receipt_count,
        sum(ifNull(a.shipments,0)) AS shipment_count,sum(ifNull(a.transfers,0)) AS transfer_count,
        sum(ifNull(a.adjustments,0)) AS adjustment_count,avg(ifNull(a.operations,0)) AS raw_average
    FROM calendar c LEFT JOIN actual a USING(hour_start)
    GROUP BY month_number,weekday_number,hour_utc
)
SELECT month_number,weekday_number,hour_utc,observed_hours,operation_count,receipt_count,shipment_count,
    transfer_count,adjustment_count,round(raw_average,3) AS average_hourly_load,
    dense_rank() OVER(ORDER BY raw_average DESC) AS workload_rank
FROM profile ORDER BY workload_rank,month_number,weekday_number,hour_utc;
