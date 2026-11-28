# Power BI dashboard

## Connect
1. Power BI Desktop → **Get data → Google BigQuery** → sign in with your Google account (or the `powerbi-reader` service account).
2. Choose your project and select:
   - `logistics_analytics.fact_shipments`, `dim_date`, `dim_location`, `dim_carrier`, `dim_service`, `dim_customer`
   - `logistics_analytics.vw_delay_reasons`, `vw_route_performance`, `route_performance`, `carrier_monthly_scorecard`
3. Use **Import** mode for the star schema (small and fast). DirectQuery against `mv_monthly_region_kpis` is an option if you want to show live data.

No GCP yet? Load `results/monthly_region_carrier_kpis.csv` from the local run instead.

## Model relationships (all many-to-one, single direction)
- `fact_shipments[shipment_date_key]` → `dim_date[date_key]` (active)
- `fact_shipments[actual_date_key]` → `dim_date[date_key]` (inactive; use `USERELATIONSHIP`)
- `fact_shipments[origin_location_key]` → `dim_location[location_key]`
- `fact_shipments[carrier_key]` → `dim_carrier[carrier_key]`
- `fact_shipments[service_key]` → `dim_service[service_key]`
- `fact_shipments[customer_key]` → `dim_customer[customer_key]`

Mark `dim_date` as a date table.

## DAX measures
```DAX
Shipments = COUNTROWS ( fact_shipments )

Delivered = CALCULATE ( [Shipments], fact_shipments[shipment_status] = "Delivered" )

On-Time Rate =
DIVIDE (
    CALCULATE ( [Shipments], fact_shipments[is_on_time] = TRUE () ),
    [Delivered]
)

Delayed Shipments = CALCULATE ( [Shipments], fact_shipments[is_delayed] = TRUE () )

Exception Rate =
DIVIDE ( CALCULATE ( [Shipments], fact_shipments[shipment_status] = "Exception" ), [Shipments] )

Avg Transit Days = AVERAGE ( fact_shipments[transit_days] )

Revenue = SUM ( fact_shipments[shipping_cost] )

Revenue per kg = DIVIDE ( [Revenue], SUM ( fact_shipments[package_weight_kg] ) )

On-Time Rate MoM Δ =
VAR cur = [On-Time Rate]
VAR prev = CALCULATE ( [On-Time Rate], DATEADD ( dim_date[full_date], -1, MONTH ) )
RETURN cur - prev

Deliveries by Actual Date =
CALCULATE ( [Delivered], USERELATIONSHIP ( fact_shipments[actual_date_key], dim_date[date_key] ) )
```

## Pages
1. **Executive overview.** KPI cards (Shipments, On-Time Rate, Avg Transit Days, Exception Rate, Revenue), monthly on-time trend line, on-time by region bar.
2. **Delays.** Delay reasons stacked by month (`vw_delay_reasons`), delay-days histogram, region × carrier matrix with conditional formatting.
3. **Routes & carriers.** Worst 10 routes by on-time rate (`vw_route_performance`), carrier scorecard table with MoM change, map of origin cities.
4. **Data quality.** Rows rejected by reason (from `logistics_quality.rejected_records`), freshness card (max `ingestion_timestamp`).

Slicers: date range, region, service type, carrier.

Save as `dashboards/logistics_dashboard.pbix` and export page screenshots to `docs/images/`.
