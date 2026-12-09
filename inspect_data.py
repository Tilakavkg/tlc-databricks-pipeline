import glob
import pyarrow.parquet as pq

files = sorted(glob.glob("data/raw/fhvhv_tripdata_*.parquet"))
if not files:
    print("No matching Parquet files found.")
else:
    for f in files:
        pf = pq.ParquetFile(f)
        print(f, pf.metadata.num_rows, "rows,", pf.metadata.num_row_groups, "row groups")

    pf = pq.ParquetFile(files[0])
    print(pf.schema_arrow)

    t = pf.read_row_group(0).to_pandas()
    print(t.head(3).T)
    print(t[["pickup_datetime", "dropoff_datetime"]].agg(["min", "max"]))