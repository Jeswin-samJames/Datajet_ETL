INSERT INTO consolidated_flight_data (
    total_delay_minutes,
    flight_date_utc,
    is_cancellation,
    reason_category,
    airline_designator,
    departure_location_code,
    unique_flight_change_id
)
SELECT
    COUNT(CASE WHEN fcr.delay_minutes > 0 THEN 1 END),
    CAST(fl.flight_date AS TIMESTAMP) AT TIME ZONE 'UTC',
    CASE WHEN fcr.change_type = 'C' THEN TRUE ELSE FALSE END,
    CASE 
        WHEN fcr.reason_code LIKE 'WX%' THEN 'Weather' 
        WHEN fcr.reason_code LIKE 'MX%' THEN 'Mechanical' 
        ELSE 'Other' 
    END,
    fl.carrier_code,
    UPPER(TRIM(fl.dep_airport)),
    CONCAT(fl.flight_number, '-', fcr.change_type)
FROM
    flight_Leg_src fl
    INNER JOIN flightLegChangeReason_src fcr ON fl.flight_number = fcr.flight_number
WHERE
    fl.flight_date >= '2025-01-01'
    AND fl.dep_airport != 'JFK'
GROUP BY
    fl.flight_date,
    fcr.change_type,
    fcr.reason_code,
    fl.carrier_code,
    fl.dep_airport,
    fl.flight_number;