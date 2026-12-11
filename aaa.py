# ============================================================
# REPLACE ALL RECORDS IN PYROMETER TABLE
# ============================================================

print("DATABASE:", TARGET_DATABASE)
print("TABLE:", f"{TARGET_SCHEMA}.{TARGET_TABLE}")
print("EXCEL ROWS:", len(upload_df))

confirmation = input(
    "\nType DELETE ALL AND REPLACE to proceed: "
)

if confirmation != "DELETE ALL AND REPLACE":
    raise RuntimeError("Replacement cancelled.")

try:

    with engine.begin() as conn:

        # Delete ALL existing observations
        delete_query = text(
            f"""
            DELETE FROM [{TARGET_SCHEMA}].[{TARGET_TABLE}]
            """
        )

        delete_result = conn.execute(delete_query)

        deleted_rows = delete_result.rowcount

        print("Existing records deleted:", deleted_rows)

        # Upload complete Excel data
        upload_df.to_sql(
            name=TARGET_TABLE,
            con=conn,
            schema=TARGET_SCHEMA,
            if_exists="append",
            index=False,
            chunksize=500
        )

        print("New records inserted:", len(upload_df))

    print("\nReplacement completed successfully!")

except Exception as e:

    print("Replacement failed. Transaction rolled back.")
    raise e


# ============================================================
# VERIFY FINAL RECORD COUNT
# ============================================================

with engine.connect() as conn:

    final_count = conn.execute(
        text(
            f"""
            SELECT COUNT(*)
            FROM [{TARGET_SCHEMA}].[{TARGET_TABLE}]
            """
        )
    ).scalar()

print("\n========== FINAL SUMMARY ==========")
print("Previous records deleted:", deleted_rows)
print("Excel records uploaded:", len(upload_df))
print("Final SQL records:", final_count)

assert final_count == len(upload_df), "Record count mismatch!"

print("SUCCESS: All observations replaced and verified.")