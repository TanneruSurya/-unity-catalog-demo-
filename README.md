# Unity Catalog Demo: Online Store Orders

A small, real-world style data pipeline on Databricks using **Unity Catalog** and the
**medallion architecture** (bronze → silver → gold).

## Structure

```
practice_dev                         catalog
 ├── bronze
 │    ├── raw_files (volume)         incoming CSV files
 │    └── orders_raw                 raw data, as received
 ├── silver
 │    └── orders                     cleaned data
 └── gold
      ├── city_sales                 revenue per city
      ├── category_sales             revenue per category
      └── daily_sales                revenue per day
```

## Files

| Path | What it is |
|---|---|
| `setup/01_create_catalog.sql` | Creates the catalog, schemas and volume |
| `notebooks/orders_pipeline.py` | PySpark notebook: bronze → silver → gold |
| `data/sample/orders_2026_12_01.csv` | Sample input data (20 orders, with real-world problems) |

## How to run

1. Run `setup/01_create_catalog.sql` (needs permission to create catalogs).
2. Upload the sample CSV to `/Volumes/practice_dev/bronze/raw_files/orders/`.
3. Run `notebooks/orders_pipeline.py`.

## Data cleaning done in silver

- Removes duplicate orders
- Fixes city names (`bangalore`, `HYDERABAD`, `" Mumbai "` → `Bangalore`, `Hyderabad`, `Mumbai`)
- Drops rows with invalid prices or missing dates
- Fills missing customer names with `Unknown`
