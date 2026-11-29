-- Сопоставимый вариант задачи главы 4. Общий период: 01.01.2025–31.10.2026 UTC.
WITH actual AS (
    SELECT date_trunc('hour',m.occurred_at) AS hour_start,count(*) AS operations,
        count(*) FILTER(WHERE m.movement_type='RECEIPT') AS receipts,
        count(*) FILTER(WHERE m.movement_type='SHIPMENT') AS shipments,
        count(*) FILTER(WHERE m.movement_type='TRANSFER') AS transfers,
        count(*) FILTER(WHERE m.movement_type IN ('ADJUSTMENT_IN','ADJUSTMENT_OUT')) AS adjustments
    FROM warehouse.stock_movement m
    LEFT JOIN warehouse.storage_location src ON src.location_id=m.from_location_id
    LEFT JOIN warehouse.storage_location dst ON dst.location_id=m.to_location_id
    WHERE m.occurred_at>=TIMESTAMPTZ '2025-01-01 00:00:00+00'
        AND m.occurred_at<TIMESTAMPTZ '2026-11-01 00:00:00+00'
        AND (src.warehouse_id=1 OR dst.warehouse_id=1)
    GROUP BY hour_start
), calendar AS (
    SELECT generate_series(TIMESTAMPTZ '2025-01-01 00:00:00+00',
        TIMESTAMPTZ '2026-10-31 23:00:00+00',INTERVAL '1 hour') AS hour_start
), profile AS (
    SELECT extract(month FROM c.hour_start)::integer AS month_number,
        extract(isodow FROM c.hour_start)::integer AS weekday_number,
        extract(hour FROM c.hour_start)::integer AS hour_utc,count(*) AS observed_hours,
        sum(coalesce(a.operations,0)) AS operation_count,sum(coalesce(a.receipts,0)) AS receipt_count,
        sum(coalesce(a.shipments,0)) AS shipment_count,sum(coalesce(a.transfers,0)) AS transfer_count,
        sum(coalesce(a.adjustments,0)) AS adjustment_count,
        avg(coalesce(a.operations,0)) AS raw_average
    FROM calendar c LEFT JOIN actual a USING(hour_start)
    GROUP BY month_number,weekday_number,hour_utc
)
SELECT month_number,weekday_number,hour_utc,observed_hours,operation_count,receipt_count,shipment_count,
    transfer_count,adjustment_count,round(raw_average,3) AS average_hourly_load,
    dense_rank() OVER(ORDER BY raw_average DESC) AS workload_rank
FROM profile ORDER BY workload_rank,month_number,weekday_number,hour_utc;
