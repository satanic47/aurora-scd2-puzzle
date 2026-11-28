# Aurora Outfitters — Incremental SCD Type 2 & Fact Load (PySpark)

Solution for the Fabric DP-700 Study Series **Late-Arriving Data Puzzle**: incrementally loading 3 monthly waves of customer and order CSVs into an SCD Type 2 customer dimension (`dim_customer`) and `fact_orders` table.

## Key Rules Implemented
- **Unknown member (`-1`)**: Seeded prior to Wave 1 (`customer_sk = -1`, `customer_id = -1`).
- **Per-table watermarks**: Tracks max `modified_at` read from each source table (including rejected rows) and filters stale replays from Wave 2+.
- **Deduplication & missing values**: Drops exact duplicates, keeps latest `modified_at` per key within each wave, and defaults blank `city`/`province` to `Unknown` and blank `loyalty_tier` to `Bronze` before SCD comparison.
- **SCD Type 2 & Type 1**: Type 2 changes (`city`, `province`, `loyalty_tier`) expire the current row and insert a new version; Type 1 changes (`first_name`, `last_name`, `email`) overwrite all historical versions of that customer without creating a new version.
- **Late-arriving / inferred members**: Orders referencing unseen customers create an inferred member (`is_inferred = true`), updated in place (`is_inferred = false`) when the customer record arrives later.
- **Point-in-time joins**: Joins `fact_orders` to `dim_customer` using `effective_from <= order_date 00:00:00 < effective_to`.

## Files
- `aurora_scd2_pyspark.py` — Standalone PySpark script
- `aurora_scd2_colab.ipynb` — Google Colab notebook with executed output
- `solve_reference.py` — Exact Python/Decimal verification script
- `data/` — Starter wave CSV files

## Run Locally or in Google Colab
```bash
pip install pyspark
python aurora_scd2_pyspark.py
```
Or open `aurora_scd2_colab.ipynb` in Google Colab and run all cells.
