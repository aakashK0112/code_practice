
# ============================================================
# PYROMETER DATA - EXCEL TO SQL SERVER
# REPLACE EXISTING PRESS 603 DATA
# ============================================================

import os
import re
import pandas as pd
import pyodbc

from getpass import getpass
from sqlalchemy import create_engine, URL, inspect, text


# ============================================================
# 1. TARGET DATABASE CONFIGURATION
# ============================================================

TARGET_SERVER = r"MXQUESPSQL01\MSSQLP902"
TARGET_DATABASE = "Pwk_TandC_New"
TARGET_USERNAME = "PwkTandCNewBIUser"
TARGET_PASSWORD = getpass("Enter SQL Server password: ")

TARGET_SCHEMA = "spcv2_raw"
TARGET_TABLE = "pyrometer_raw"

DRIVER = "ODBC Driver 18 for SQL Server"

# Replace only Press 603
PRESS_NUMBER = 603


# ============================================================
# 2. EXCEL FILE CONFIGURATION
# ============================================================

EXCEL_PATH = input("Enter Excel file path: ").strip().strip('"')

SHEET_NAME = "Sheet1"


# ============================================================
# 3. CREATE SQL CONNECTION
# ============================================================

connection_url = URL.create(
    "mssql+pyodbc",
    username=TARGET_USERNAME,
    password=TARGET_PASSWORD,
    host=TARGET_SERVER,
    database=TARGET_DATABASE,
    query={
        "driver": DRIVER,
        "TrustServerCertificate": "yes"
    }
)

engine = create_engine(
    connection_url,
    fast_executemany=True,
    pool_pre_ping=True
)

print("\nConnecting to target SQL Server...")

with engine.connect() as conn:
    database_name = conn.execute(
        text("SELECT DB_NAME()")
    ).scalar()

print("Connected successfully:", database_name)


# ============================================================
# 4. READ EXCEL FILE
# ============================================================

print("\nReading Excel file...")

df = pd.read_excel(
    EXCEL_PATH,
    sheet_name=SHEET_NAME
)

df.columns = df.columns.astype(str).str.strip()

df = df.dropna(how="all").copy()

if df.empty:
    raise ValueError("Excel file contains no data.")

print("Excel rows:", len(df))
print("Excel columns:", len(df.columns))

display(df.head())


# ============================================================
# 5. GET EXISTING SQL TABLE STRUCTURE
# ============================================================

inspector = inspect(engine)

sql_columns = inspector.get_columns(
    TARGET_TABLE,
    schema=TARGET_SCHEMA
)

if not sql_columns:
    raise ValueError("Target SQL table does not exist.")

sql_column_names = [
    col["name"] for col in sql_columns
]

print("\nSQL table columns:")
print(sql_column_names)


# ============================================================
# 6. MATCH EXCEL AND SQL COLUMNS
# ============================================================

def normalize_column(column):

    return re.sub(
        r"[^a-z0-9]",
        "",
        str(column).lower().strip()
    )


excel_mapping = {}

for column in df.columns:

    key = normalize_column(column)

    if key in excel_mapping:
        raise ValueError(
            f"Duplicate Excel column after normalization: {column}"
        )

    excel_mapping[key] = column


sql_mapping = {}

for column in sql_column_names:

    key = normalize_column(column)

    if key in sql_mapping:
        raise ValueError(
            f"Ambiguous SQL column: {column}"
        )

    sql_mapping[key] = column


matched_columns = {
    excel_mapping[key]: sql_mapping[key]
    for key in excel_mapping
    if key in sql_mapping
}

if not matched_columns:
    raise ValueError("No matching columns found.")

print("\nMatched columns:")
for excel_col, sql_col in matched_columns.items():
    print(f"{excel_col}  -->  {sql_col}")


# ============================================================
# 7. PREPARE EXCEL DATA
# ============================================================

upload_df = df[list(matched_columns.keys())].copy()

upload_df.rename(
    columns=matched_columns,
    inplace=True
)

# Check Press Number column

press_col = sql_mapping.get(normalize_column("Presna"))

if press_col is None or press_col not in upload_df.columns:
    raise ValueError(
        "Excel must contain the Presna column."
    )

# Validate all records belong to Press 603

press_values = pd.to_numeric(
    upload_df[press_col],
    errors="coerce"
)

if press_values.isna().any():
    raise ValueError("Invalid or missing Press Number values.")

if not press_values.eq(PRESS_NUMBER).all():
    raise ValueError(
        "Excel contains records other than Press 603. "
        "Upload cancelled."
    )

# Validate required SQL columns

for col in sql_columns:

    name = col["name"]

    is_identity = bool(col.get("identity", False))
    has_default = col.get("default") is not None
    nullable = col.get("nullable", True)

    if (
        not nullable
        and not is_identity
        and not has_default
        and name not in upload_df.columns
    ):
        raise ValueError(
            f"Required SQL column missing from Excel: {name}"
        )

# Convert pandas missing values to SQL NULL

upload_df = upload_df.astype(object).where(
    pd.notna(upload_df),
    None
)

print("\nPrepared rows:", len(upload_df))
print("Press Number:", PRESS_NUMBER)

display(upload_df.head())


# ============================================================
# 8. CONFIRM REPLACEMENT
# ============================================================

print("\n===================================")
print("REPLACEMENT SUMMARY")
print("===================================")

print("Database:", TARGET_DATABASE)
print("Schema:", TARGET_SCHEMA)
print("Table:", TARGET_TABLE)
print("Press:", PRESS_NUMBER)
print("New Excel rows:", len(upload_df))

confirmation = input(
    "\nType REPLACE 603 to continue: "
)

if confirmation != "REPLACE 603":
    raise RuntimeError("Upload cancelled by user.")


# ============================================================
# 9. DELETE OLD DATA AND INSERT NEW DATA
# ============================================================

print("\nStarting replacement...")

try:

    with engine.begin() as conn:

        # Delete existing Press 603 records

        delete_query = text(
            f"""
            DELETE FROM [{TARGET_SCHEMA}].[{TARGET_TABLE}]
            WHERE [{press_col}] = :press
            """
        )

        delete_result = conn.execute(
            delete_query,
            {"press": PRESS_NUMBER}
        )

        deleted_rows = delete_result.rowcount

        print("Old records deleted:", deleted_rows)

        # Insert new Excel records

        upload_df.to_sql(
            name=TARGET_TABLE,
            con=conn,
            schema=TARGET_SCHEMA,
            if_exists="append",
            index=False,
            chunksize=500
        )

        print("New records inserted:", len(upload_df))

    print("\nTransaction committed successfully.")

except Exception as e:

    print("\nReplacement failed.")
    print("Transaction rolled back.")
    raise e


# ============================================================
# 10. VERIFY UPLOADED DATA
# ============================================================

verification_query = text(
    f"""
    SELECT
        COUNT(*) AS Total_Records
    FROM [{TARGET_SCHEMA}].[{TARGET_TABLE}]
    WHERE [{press_col}] = :press
    """
)

with engine.connect() as conn:

    total_records = conn.execute(
        verification_query,
        {"press": PRESS_NUMBER}
    ).scalar()

print("\n===================================")
print("UPLOAD VERIFICATION")
print("===================================")

print("Press Number:", PRESS_NUMBER)
print("Old records deleted:", deleted_rows)
print("New records uploaded:", len(upload_df))
print("Total records now in SQL:", total_records)

if total_records == len(upload_df):
    print("\nSUCCESS: Press 603 data replaced successfully.")
else:
    print("\nWARNING: Please investigate the final record count.")


# ============================================================
# 11. DISPLAY LATEST SQL RECORDS
# ============================================================

latest_query = text(
    f"""
    SELECT TOP 10 *
    FROM [{TARGET_SCHEMA}].[{TARGET_TABLE}]
    WHERE [{press_col}] = :press
    ORDER BY [Fecha] DESC
    """
)

with engine.connect() as conn:

    result_df = pd.read_sql(
        latest_query,
        conn,
        params={"press": PRESS_NUMBER}
    )

display(result_df)

# Close connection

engine.dispose()

print("\nSQL connection closed.")
