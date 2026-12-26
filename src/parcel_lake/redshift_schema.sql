-- Redshift tables. The load runs this first, so every statement must be repeatable.
CREATE SCHEMA IF NOT EXISTS parcels;

-- Small and joined often: a full copy on every node.
CREATE TABLE IF NOT EXISTS parcels.dim_depot (
    depot_id  varchar(16) NOT NULL,
    name      varchar(100),
    region    varchar(50)
) DISTSTYLE ALL;

-- Sorted by date, because reports and the load itself filter on it.
CREATE TABLE IF NOT EXISTS parcels.fact_delivery (
    shipment_id        varchar(32) NOT NULL,
    created_at         timestamp   NOT NULL,
    service            varchar(16) NOT NULL,
    origin_depot       varchar(16) NOT NULL,
    destination_depot  varchar(16) NOT NULL,
    route_id           varchar(32) NOT NULL,
    promised_date      date        NOT NULL,
    weight_kg          decimal(8, 2) NOT NULL,
    status             varchar(16) NOT NULL,
    picked_up_at       timestamp,
    delivered_at       timestamp,
    failed_attempts    int         NOT NULL,
    on_time            boolean,
    ship_date          date        NOT NULL
) DISTKEY (shipment_id) SORTKEY (ship_date);

CREATE OR REPLACE VIEW parcels.region_performance AS
SELECT d.region,
       f.service,
       count(*) AS shipments,
       count(f.delivered_at) AS delivered,
       round(100.0 * sum(CASE WHEN f.on_time THEN 1 ELSE 0 END)
             / nullif(count(f.delivered_at), 0), 1) AS on_time_pct
FROM parcels.fact_delivery f
JOIN parcels.dim_depot d ON d.depot_id = f.destination_depot
GROUP BY d.region, f.service;
