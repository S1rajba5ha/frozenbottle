
import os
import io
import time
import jwt
import requests
import pandas as pd
import numpy as np
import psycopg2

from datetime import datetime, timedelta


# =====================================================
# CONFIGURATION
# =====================================================

API_KEY = os.getenv("API_KEY")
SECRET_KEY = os.getenv("SECRET_KEY")

DB_HOST = os.getenv("DB_HOST")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_PORT = int(os.getenv("DB_PORT", 5432))

TABLE_NAME = "public.sales"

# 0 = Today
# 1 = Yesterday
LOAD_DAYS_AGO = 1

LOAD_DATE = (
    datetime.today().date() - timedelta(days=LOAD_DAYS_AGO)
).strftime("%Y-%m-%d")

TIMEZONE = "Asia/Kolkata"


# =====================================================
# CONFIG VALIDATION
# =====================================================

def validate_config():

    required = {
        "API_KEY": API_KEY,
        "SECRET_KEY": SECRET_KEY,
        "DB_HOST": DB_HOST,
        "DB_NAME": DB_NAME,
        "DB_USER": DB_USER,
        "DB_PASSWORD": DB_PASSWORD
    }

    missing = [
        key for key, value in required.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing environment variables: {', '.join(missing)}"
        )


# =====================================================
# AUTHENTICATION
# =====================================================

def get_token():

    payload = {
        "iss": API_KEY,
        "iat": int(time.time())
    }

    return jwt.encode(
        payload,
        SECRET_KEY,
        algorithm="HS256"
    )


def headers():

    return {
        "x-api-key": API_KEY,
        "x-api-token": get_token(),
        "content-type": "application/json"
    }


# =====================================================
# API FETCH
# =====================================================

def get_branches():

    print("\nFetching branch list...")

    url = "https://api.ristaapps.com/v1/branch/list"

    response = requests.get(
        url,
        headers=headers(),
        timeout=60
    )

    response.raise_for_status()

    branches = [
        b["branchCode"]
        for b in response.json()
        if b.get("branchCode")
    ]

    if not branches:
        raise Exception("No branches received from Rista API")

    print(f"Total branches found: {len(branches)}")

    return branches


def fetch_sales_summary(branch, day):

    url = "https://api.ristaapps.com/v1/sales/summary"

    params = {
        "branch": branch,
        "day": day
    }

    all_data = []

    while True:

        response = requests.get(
            url,
            headers=headers(),
            params=params,
            timeout=120
        )

        response.raise_for_status()

        js = response.json()

        all_data.extend(js.get("data", []))

        last_key = js.get("lastKey")

        if not last_key:
            break

        params["lastKey"] = last_key

    return all_data


def get_all_sales(day):

    all_sales = []
    branches = get_branches()

    failed_branches = []

    for branch in branches:

        try:

            print(f"\nFetching sales for: {branch}")

            branch_data = fetch_sales_summary(
                branch,
                day
            )

            all_sales.extend(branch_data)

            print(
                f"Successfully fetched: {len(branch_data)} rows"
            )

        except Exception as e:

            print(f"FAILED branch {branch}: {str(e)}")

            failed_branches.append(branch)

    print("\n====================================")
    print("API FETCH SUMMARY")
    print("====================================")

    print(f"Total branches: {len(branches)}")
    print(f"Failed branches: {len(failed_branches)}")
    print(f"Total rows fetched: {len(all_sales)}")

    if failed_branches:

        raise Exception(
            "ETL stopped because some branches failed: "
            + ", ".join(failed_branches)
        )

    if not all_sales:

        raise Exception("No sales records received from Rista API")

    return pd.DataFrame(all_sales)


# =====================================================
# DATA CLEANING AND TRANSFORMATION
# =====================================================

def process_data(df):

    print("\nProcessing sales data...")

    if df.empty:
        raise Exception("Empty DataFrame received")

    # Validate required API columns
    required_columns = [
        "invoiceDate",
        "channel",
        "branchName",
        "branchCode",
        "invoiceNumber"
    ]

    missing = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing:

        raise Exception(
            f"Missing required API columns: {missing}"
        )

    # Remove unwanted columns if present
    drop_cols = [
        "saleBy",
        "label",
        "tipAmount",
        "sessionLabel"
    ]

    existing_drop_cols = [
        col for col in drop_cols
        if col in df.columns
    ]

    df = df.drop(
        columns=existing_drop_cols
    )

    # -------------------------------------------------
    # DATETIME AND TIMEZONE
    # -------------------------------------------------

    df["invoiceDate"] = pd.to_datetime(
        df["invoiceDate"],
        utc=True,
        errors="coerce"
    )

    # Convert UTC to Indian Standard Time
    df["invoiceDate"] = (
        df["invoiceDate"].dt.tz_convert(TIMEZONE)
    )

    # Remove records with invalid invoice dates
    invalid_dates = df["invoiceDate"].isna().sum()

    if invalid_dates:

        print(f"Invalid invoice dates removed: {invalid_dates}")

        df = df.dropna(
            subset=["invoiceDate"]
        ).copy()

    if df.empty:
        raise Exception("No valid invoice dates remaining")

    # -------------------------------------------------
    # HOUR
    # -------------------------------------------------

    df["Hour"] = (
        df["invoiceDate"].dt.hour.astype("Int64")
    )

    # -------------------------------------------------
    # BUSINESS DATE
    # Business day starts at 6 AM
    # -------------------------------------------------

    df["BusinessDate"] = (
        df["invoiceDate"] - pd.Timedelta(hours=6)
    ).dt.date

    # -------------------------------------------------
    # NORMAL DATE
    # -------------------------------------------------

    df["date"] = df["invoiceDate"].dt.date

    # -------------------------------------------------
    # CHANNEL
    # -------------------------------------------------

    cl = (
        df["channel"]
        .fillna("")
        .astype(str)
        .str.lower()
    )

    # -------------------------------------------------
    # BUSINESS BRAND
    # -------------------------------------------------

    df["BusinessBrand"] = cl.apply(
        lambda x:
            "Frozen Bottle" if "frozen bottle" in x else
            "Madno" if "madno" in x else
            "Lubov" if "lubov" in x else
            "Boba Bar" if "boba bar" in x else
            "Unknown"
    )

    # -------------------------------------------------
    # SOURCE
    # -------------------------------------------------

    df["Source"] = cl.apply(
        lambda x:
            "In-Store" if "store" in x else
            "Swiggy" if "swiggy" in x else
            "Zomato" if "zomato" in x else
            "Ownly" if "ownly" in x else
            "Other"
    )

    # -------------------------------------------------
    # CHANNEL CATEGORY
    # Same classification logic as localhost script
    # -------------------------------------------------

    df["Channel_Category"] = cl.apply(
        lambda x:
            "Offline" if x == "store" else
            "Online"
    )

    # -------------------------------------------------
    # SESSION CLASSIFICATION
    # -------------------------------------------------

    hour_series = df["invoiceDate"].dt.hour

    conditions = [

        (hour_series >= 6) & (hour_series < 12),

        (hour_series >= 12) & (hour_series < 16),

        (hour_series >= 16) & (hour_series < 20),

        (hour_series >= 20) & (hour_series < 24)

    ]

    choices = [
        "Breakfast",
        "Lunch",
        "Snacks",
        "Dinner"
    ]

    df["Session"] = np.select(
        conditions,
        choices,
        default="Post Dinner"
    )

    # -------------------------------------------------
    # FINAL 20 COLUMNS FOR NEON
    # -------------------------------------------------

    correct_cols = [

        "branchName",
        "branchCode",
        "invoiceNumber",

        "directChargeAmount",
        "chargeAmount",
        "grossAmount",
        "discountAmount",
        "taxAmount",
        "netAmount",
        "roundOffAmount",
        "totalAmount",

        "channel",
        "status",
        "customerId",

        "Hour",
        "BusinessDate",

        "BusinessBrand",
        "Source",
        "Channel_Category",
        "Session"

    ]

    # Check expected API columns
    missing = [
        col for col in correct_cols
        if col not in df.columns
    ]

    if missing:

        raise Exception(
            f"Missing columns required for Neon: {missing}"
        )

    df = df.reindex(
        columns=correct_cols
    ).copy()

    # Convert empty strings to NULL
    df = df.replace("", None)

    # Validate business dates
    if df["BusinessDate"].isna().any():
        raise Exception("Null BusinessDate found")

    print("\nData processing completed.")

    print(f"Processed rows: {len(df)}")

    print("\nBusiness dates found:")

    print(
        df["BusinessDate"]
        .value_counts()
        .sort_index()
    )

    print("\nSession distribution:")

    print(
        df["Session"].value_counts()
    )

    return df


# =====================================================
# DATABASE CONNECTION
# =====================================================

def get_connection():

    print("\nConnecting to Neon PostgreSQL...")

    conn = psycopg2.connect(
        host=DB_HOST,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        port=DB_PORT,
        sslmode="require",
        connect_timeout=30
    )

    print("Database connected successfully.")

    return conn


# =====================================================
# LOAD DATA INTO NEON
# =====================================================

def load_to_postgres(df):

    conn = None
    cursor = None

    try:

        conn = get_connection()
        cursor = conn.cursor()

        # Get all distinct business dates
        load_dates = sorted(
            df["BusinessDate"].dropna().unique().tolist()
        )

        if not load_dates:
            raise Exception("No valid BusinessDate available")

        print("\nBusiness dates to load:")

        for load_date in load_dates:
            print(load_date)

        # -------------------------------------------------
        # DELETE EXISTING RECORDS
        # -------------------------------------------------

        print("\nDeleting existing records...")

        for load_date in load_dates:

            cursor.execute(
                f"""
                DELETE FROM {TABLE_NAME}
                WHERE businessdate = %s;
                """,
                (load_date,)
            )

            print(
                f"{load_date}: Deleted {cursor.rowcount} rows"
            )

        # -------------------------------------------------
        # PREPARE CSV BUFFER
        # -------------------------------------------------

        print("\nPreparing data for COPY...")

        buffer = io.StringIO()

        df.to_csv(
            buffer,
            index=False,
            header=False,
            sep=",",
            quoting=1
        )

        buffer.seek(0)

        # -------------------------------------------------
        # COPY INTO NEON
        # -------------------------------------------------

        print("Starting COPY insert...")

        copy_query = f"""
            COPY {TABLE_NAME} (

                branchname,
                branchcode,
                invoicenumber,

                directchargeamount,
                chargeamount,
                grossamount,
                discountamount,
                taxamount,
                netamount,
                rounfoffamount,
                totalamount,

                channel,
                status,
                customerid,

                hour,
                businessdate,

                businessbrand,
                source,
                channel_category,
                "session"

            )

            FROM STDIN WITH (
                FORMAT CSV,
                NULL ''
            );
        """

        cursor.copy_expert(
            copy_query,
            buffer
        )

        print(
            f"Successfully copied {len(df)} rows"
        )

        # -------------------------------------------------
        # STORE MASTER ENRICHMENT
        # -------------------------------------------------

        print("\nUpdating store master information...")

        for load_date in load_dates:

            cursor.execute(
                """
                SELECT public.update_sales_from_master(%s);
                """,
                (load_date,)
            )

            print(
                f"Master update completed for {load_date}"
            )

        # -------------------------------------------------
        # COMMIT
        # -------------------------------------------------

        conn.commit()

        print("\n====================================")
        print("DATABASE LOAD SUCCESSFUL")
        print("====================================")

        print(f"Total inserted rows: {len(df)}")
        print(f"Business dates loaded: {len(load_dates)}")

    except Exception as e:

        if conn:
            conn.rollback()

        print("\n====================================")
        print("DATABASE LOAD FAILED")
        print("====================================")

        print(str(e))

        raise

    finally:

        if cursor:
            cursor.close()

        if conn:
            conn.close()

        print("\nDatabase connection closed.")


# =====================================================
# MAIN
# =====================================================

def main():

    print("====================================")
    print("STARTING DAILY SALES ETL")
    print("====================================")

    print(f"API Load Date: {LOAD_DATE}")

    # 1. Validate configuration
    validate_config()

    # 2. Extract
    df = get_all_sales(LOAD_DATE)

    # 3. Transform
    df = process_data(df)

    # 4. Load
    load_to_postgres(df)

    print("\n====================================")
    print("ETL FINISHED SUCCESSFULLY")
    print("====================================")


if __name__ == "__main__":

    main()
