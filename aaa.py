%pip install pandas openpyxl sqlalchemy pyodbc python-dotenv pyyaml

import os
import pandas as pd
import pyodbc
import yaml

from sqlalchemy import create_engine, URL, inspect
from dotenv import load_dotenv
from getpass import getpass


load_dotenv()

with open("db_config.yaml", "r") as file:
    config = yaml.safe_load(file)

db = config["target_db"]

password = os.getenv(db["password_env"])

if not password:
    password = getpass("Enter target SQL password: ")

connection_url = URL.create(
    "mssql+pyodbc",
    username=db["user"],
    password=password,
    host=db["server"],
    database="Pwk_TandC_New",
    query={
        "driver": db["driver"],
        "TrustServerCertificate": "yes"
    }
)

engine = create_engine(
    connection_url,
    fast_executemany=True,
    pool_pre_ping=True
)

print("Target database connection configured.")



with engine.connect() as conn:
    result = conn.exec_driver_sql(
        "SELECT DB_NAME()"
    )
    print("Connected database:", result.scalar())
    
    
excel_path = r"C:\YourFolder\pyrometer_data.xlsx"

df = pd.read_excel(
    excel_path,
    sheet_name="Sheet1"
)

print("Excel shape:", df.shape)
display(df.head())


schema = "spcv2_raw"
table = "pyrometer_raw"

inspector = inspect(engine)

sql_columns = inspector.get_columns(
    table,
    schema=schema
)

sql_column_names = [
    col["name"] for col in sql_columns
]

print("SQL table columns:")

for col in sql_column_names:
    print(col)
    
    
    
def normalize(col):
    return "".join(
        c.lower() for c in str(col).strip()
        if c.isalnum()
    )

excel_mapping = {
    normalize(col): col for col in df.columns
}

sql_mapping = {
    normalize(col): col for col in sql_column_names
}

matched = {
    excel_mapping[key]: sql_mapping[key]
    for key in excel_mapping
    if key in sql_mapping
}

print("Matched columns:")
print(matched)

print("\nExcel columns not matched:")
print([
    col for col in df.columns
    if col not in matched
])


upload_df = df[list(matched.keys())].copy()

upload_df.rename(
    columns=matched,
    inplace=True
)

display(upload_df.head())

print("Rows to upload:", len(upload_df))



print("Destination:")
print("Database: Pwk_TandC_New")
print("Table: spcv2_raw.pyrometer_raw")
print("Rows:", len(upload_df))

confirm = input(
    "Type YES to append records: "
)

if confirm == "YES":
    print("Upload approved.")
else:
    raise Exception("Upload cancelled.")



if confirm == "YES":

    upload_df.to_sql(
        name=table,
        con=engine,
        schema=schema,
        if_exists="append",
        index=False,
        chunksize=500
    )

    print(
        f"Successfully uploaded {len(upload_df)} records."
    )
    
query = """
SELECT TOP 10 *
FROM spcv2_raw.pyrometer_raw
WHERE Presna = 603
ORDER BY Fecha DESC;
"""

verification_df = pd.read_sql(
    query,
    engine
)

display(verification_df)




import os
import yaml
from dotenv import load_dotenv
from getpass import getpass
from sqlalchemy import create_engine, URL

load_dotenv(override=True)

# Load configuration
with open("db_config.yaml", "r") as file:
    config = yaml.safe_load(file)

# Select WRITE SERVER
db = config["target_db"]

# Get password
password = os.getenv(db["password_env"])

if not password:
    password = getpass("Enter target SQL password: ")

# Create connection
connection_url = URL.create(
    "mssql+pyodbc",
    username=db["user"],
    password=password,
    host=db["server"],
    database=db["database"],
    query={
        "driver": db["driver"],
        "TrustServerCertificate": "yes"
    }
)

engine = create_engine(
    connection_url,
    fast_executemany=True,
    pool_pre_ping=True
)

# Test connection
with engine.connect() as conn:
    result = conn.exec_driver_sql("SELECT DB_NAME()")
    print("Connected successfully!")
    print("Database:", result.scalar())
