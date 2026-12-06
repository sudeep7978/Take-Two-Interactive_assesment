# Data Dictionary

**Table:** `development.planning_common_data_dev_base.enriched_taxi_trips`

Cleaned NYC yellow and green taxi trips, enriched with pickup and dropoff zone names.

## Columns

| Column | Type | Definition |
|---|---|---|
| `VendorID` | int | Taxi technology provider (1 = Creative Mobile, 2 = VeriFone) |
| `pickup_datetime` | timestamp | When the meter started (trip start) |
| `dropoff_datetime` | timestamp | When the meter stopped (trip end) |
| `passenger_count` | bigint | Number of passengers, as entered by the driver |
| `trip_distance` | double | Trip distance in miles, from the taximeter |
| `RatecodeID` | bigint | Rate in effect at trip end (1 = Standard, 2 = JFK, 3 = Newark, 4 = Nassau/Westchester, 5 = Negotiated, 6 = Group ride) |
| `store_and_fwd_flag` | string | `Y` = stored on the vehicle and sent later, `N` = sent in real time |
| `PULocationID` | int | TLC taxi zone ID where the trip started |
| `DOLocationID` | int | TLC taxi zone ID where the trip ended |
| `payment_type` | bigint | How the passenger paid (1 = Credit card, 2 = Cash, 3 = No charge, 4 = Dispute, 5 = Unknown, 6 = Voided) |
| `fare_amount` | double | Time-and-distance fare from the meter, in USD |
| `extra` | double | Rush-hour and overnight charges ($0.50 / $1), in USD |
| `mta_tax` | double | $0.50 MTA tax, in USD |
| `tip_amount` | double | Tip, in USD |
| `tolls_amount` | double | Total tolls paid, in USD |
| `improvement_surcharge` | double | $0.30 surcharge at the flag drop on hailed trips, in USD |
| `total_amount` | double | Total charged to the passenger, in USD |
| `congestion_surcharge` | double | $2.50 surcharge for Manhattan congestion-zone trips, in USD |
| `Airport_fee` | double | $1.25 fee for pickups at LaGuardia or JFK, in USD |
| `taxi_type` | string | `yellow` or `green` |
| `pickup_borough` | string | Borough where the trip started, e.g. Manhattan |
| `pickup_zone` | string | Zone where the trip started, e.g. East Harlem North |
| `dropoff_borough` | string | Borough where the trip ended |
| `dropoff_zone` | string | Zone where the trip ended |

## Things a new person might misread

- **`VendorID`** is the technology provider, not the cab company.
- **`pickup_datetime` / `dropoff_datetime`** are renamed from `tpep_*` (yellow) and `lpep_*` (green).
- **`passenger_count`** can be 0 or NULL, so it isn't always reliable.
- **`trip_distance`** is the meter reading, not the actual route taken.
- **`payment_type`** is a code, not a boolean.
- **`fare_amount`** excludes tips, tolls, and surcharges. Use **`total_amount`** for the final bill.
- **`extra`** is not a catch-all surcharge field.
- **`tip_amount`** only captures card tips. Cash tips are not recorded.
- **`improvement_surcharge`** doesn't apply to all trip types.
- **`congestion_surcharge`** is NULL or 0 for trips outside the zone.
- **`Airport_fee`** only applies to yellow taxis. It is always NULL for green taxis.
- **`taxi_type`**: yellow taxis operate city-wide. Green (Boro) taxis serve only the outer boroughs and upper Manhattan.
- **Borough and zone columns** come from joining `PULocationID` / `DOLocationID` to the zone lookup. They are NULL if an ID is unknown.
