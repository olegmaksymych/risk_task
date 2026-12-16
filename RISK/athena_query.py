import os
import sys
from dotenv import load_dotenv
from pyathena import connect
from pyathena.pandas.cursor import PandasCursor

# -------------------------------
# Load AWS credentials from .env
# -------------------------------
load_dotenv()
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.getenv("AWS_REGION")
S3_OUTPUT = os.getenv("S3_OUTPUT")  # must end with '/'

if not all([AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION, S3_OUTPUT]):
    print("❌ Error: check .env variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION, S3_OUTPUT)")
    sys.exit(1)

# -------------------------------
# Connect to Athena
# -------------------------------
try:
    conn = connect(
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION,
        s3_staging_dir=S3_OUTPUT,
        cursor_class=PandasCursor  # ensures results are returned as Pandas DataFrame
    )
    print("✅ Athena connection successful")
except Exception as e:
    print("❌ Failed to connect to Athena:", e)
    sys.exit(2)

# -------------------------------
# Execute query
# -------------------------------
DATABASE = os.getenv("DATABASE")    # replace with your database
TABLE = "orders"        # replace with your table
LIMIT = 100

QUERY = f"SELECT * FROM {DATABASE}.{TABLE} LIMIT {LIMIT}"

try:
    cursor = conn.cursor()
    cursor.execute(QUERY)
    df = cursor.as_pandas()  # result as Pandas DataFrame
    print(f"✅ Retrieved {len(df)} rows. First 10 rows:")
    print(df.head(10).to_string(index=False))
except Exception as e:
    print("❌ Query execution failed:", e)
    sys.exit(3)

# -------------------------------
# Save results to CSV
# -------------------------------
out_csv = f"athena_{DATABASE}_{TABLE}_limit{LIMIT}.csv"
df.to_csv(out_csv, index=False)
print(f"File saved: {out_csv}")
