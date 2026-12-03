# Retail ETL with Prefect 3 — run locally beside the CSV files.
#awish did some change

#Kulthoom did new changes in transofrm function 
from pathlib import Path
from getpass import getpass
import os
import argparse
import smtplib
import ssl
from email.message import EmailMessage
from zipfile import ZipFile, ZIP_DEFLATED
import pandas as pd
import mysql.connector
from prefect import flow, task
from prefect.logging import get_run_logger

BASE = Path(__file__).resolve().parent

def clean_text(df):
    df = df.copy()
    for col in df.columns:
        df[col] = df[col].str.strip()
    return df.replace("", pd.NA).drop_duplicates().reset_index(drop=True)

def clean_date(series):
    iso = pd.to_datetime(series, format="%Y-%m-%d", errors="coerce")
    other = pd.to_datetime(series, format="%d/%m/%Y", errors="coerce")
    return iso.fillna(other)


def prepare_rows(df):
    rows = []
    for row in df.itertuples(index=False, name=None):
        values = []
        for value in row:
            if pd.isna(value):
                value = None
            elif isinstance(value, pd.Timestamp):
                value = value.date()
            elif hasattr(value, "item"):
                value = value.item()
            values.append(value)
        rows.append(tuple(values))
    return rows


@task(name="Extract CSV files", retries=2, retry_delay_seconds=3)
def extract_data():
    customers = pd.read_csv(BASE / "customers.csv", dtype=str)
    products = pd.read_csv(BASE / "products.csv", dtype=str)
    stores = pd.read_csv(BASE / "stores.csv", dtype=str)
    sales = pd.read_csv(BASE / "sales.csv", dtype=str)

    # ## 1. Extract and explore

    for name, df in [("Customers", customers), ("Products", products), ("Stores", stores), ("Sales", sales)]:
        print(name, df.shape)
        print(df.head())
        print(df.isna().sum())
        print("Duplicates:", df.duplicated().sum())
    return customers, products, stores, sales

@task(name="Clean and validate data")
def transform_data(data):
    customers, products, stores, sales = data
    customers = clean_text(customers)
    products = clean_text(products)
    stores = clean_text(stores)
    sales = clean_text(sales)

    # Clean customers
    for col in ["customer_name", "gender", "wilayat", "membership_type"]:
        customers[col] = customers[col].str.title()
    customers["email"] = customers["email"].str.lower()
    customers["age"] = pd.to_numeric(customers["age"], errors="coerce")
    customers.loc[~customers["age"].between(0, 120), "age"] = None
    customers["registration_date"] = clean_date(customers["registration_date"])
    customers.loc[~customers["age"].mod(1).eq(0), "age"] = None

    # Clean products
    products["category"] = products["category"].str.title()
    for col in ["cost_price", "selling_price"]:
        products[col] = pd.to_numeric(products[col].str.replace("OMR", "", regex=False).str.strip(), errors="coerce")
    products["stock_quantity"] = pd.to_numeric(products["stock_quantity"], errors="coerce")
    products.loc[products["stock_quantity"] < 0, "stock_quantity"] = None
    products["expiry_date"] = clean_date(products["expiry_date"])
    products.loc[~products["stock_quantity"].mod(1).eq(0), "stock_quantity"] = None
    for col in ["cost_price", "selling_price"]:
        products.loc[products[col] < 0, col] = None

    # Clean stores
    stores["wilayat"] = stores["wilayat"].str.title()
    stores["store_type"] = stores["store_type"].str.title()
    stores["opening_date"] = clean_date(stores["opening_date"])
    stores["number_of_employees"] = pd.to_numeric(stores["number_of_employees"], errors="coerce")
    n = stores["number_of_employees"]
    stores.loc[~(n.ge(0) & n.mod(1).eq(0)), "number_of_employees"] = None

    # Fail clearly rather than inserting incomplete master records.
    for df, key, name in [(customers, "customer_id", "customer_name"),
                          (products, "product_id", "product_name"),
                          (stores, "store_id", "store_name")]:
        if df[[key, name]].isna().any().any() or not df[key].is_unique:
            raise ValueError(f"Missing required values or duplicate IDs in {key}")

    # Clean sales
    for col in ["quantity", "unit_price", "discount"]:
        sales[col] = pd.to_numeric(sales[col], errors="coerce")
    sales["sale_date"] = clean_date(sales["sale_date"])
    sales["payment_method"] = sales["payment_method"].str.title()

    # Check numeric values and foreign keys
    valid = (sales["sale_id"].notna() & sales["quantity"].gt(0) & sales["quantity"].mod(1).eq(0)
             & sales["unit_price"].ge(0) & sales["discount"].between(0, 100)
             & sales["sale_date"].notna()
             & sales["customer_id"].isin(customers["customer_id"])
             & sales["product_id"].isin(products["product_id"])
             & sales["store_id"].isin(stores["store_id"]))
    rejected_sales = sales.loc[~valid].copy()
    sales = sales.loc[valid].copy()
    sales["total_amount"] = (sales["quantity"] * sales["unit_price"] * (1 - sales["discount"] / 100)).round(3)
    print("Rejected sales:", len(rejected_sales))
    print(rejected_sales)
    return customers, products, stores, sales, rejected_sales

@task(name="Export cleaned CSV files")
def export_data(data):
    customers, products, stores, sales, rejected_sales = data
    (BASE / "cleaned").mkdir(exist_ok=True)
    for name, df in [("customers", customers), ("products", products), ("stores", stores), ("sales", sales)]:
        key = {"customers":"customer_id", "products":"product_id", "stores":"store_id", "sales":"sale_id"}[name]
        if not df[key].notna().all() or not df[key].is_unique:
            raise ValueError(f"Missing or duplicate primary keys in {name}")
        df.to_csv(BASE / f"cleaned/{name}.csv", index=False)
        print(name, len(df))
    rejected_sales.to_csv(BASE / "cleaned/rejected_sales.csv", index=False)
    return str(BASE / "cleaned")

@task(name="Load data into MySQL", persist_result=False)
def load_data(data):
    password = os.environ["RETAIL_MYSQL_PASSWORD"]
    customers, products, stores, sales, _ = data
    # Match SQL column order explicitly, regardless of CSV column order.
    customers = customers[['customer_id', 'customer_name', 'gender', 'age', 'phone', 'email', 'wilayat', 'registration_date', 'membership_type']].copy()
    products = products[['product_id', 'product_name', 'category', 'brand', 'supplier', 'cost_price', 'selling_price', 'stock_quantity', 'expiry_date']].copy()
    stores = stores[['store_id', 'store_name', 'wilayat', 'address', 'manager_name', 'phone', 'opening_date', 'store_type', 'number_of_employees']].copy()
    sales = sales[['sale_id', 'customer_id', 'product_id', 'store_id', 'quantity', 'unit_price', 'sale_date', 'payment_method', 'discount', 'total_amount']].copy()
    connection = mysql.connector.connect(host="localhost", port=3306, user="root", password=password)
    cursor = connection.cursor()
    try:
        cursor.execute("CREATE DATABASE IF NOT EXISTS retail_etl_practice")
        cursor.execute("USE retail_etl_practice")
        cursor.execute("SELECT DATABASE()")
        print(cursor.fetchone())

        # Create customers table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS customers (
            customer_id VARCHAR(10) PRIMARY KEY,
            customer_name VARCHAR(100) NOT NULL,
            gender VARCHAR(20),
            age INT,
            phone VARCHAR(30),
            email VARCHAR(150),
            wilayat VARCHAR(50),
            registration_date DATE,
            membership_type VARCHAR(30)
        )
        """)

        # Create products table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS products (
            product_id VARCHAR(10) PRIMARY KEY,
            product_name VARCHAR(100) NOT NULL,
            category VARCHAR(50),
            brand VARCHAR(100),
            supplier VARCHAR(100),
            cost_price DECIMAL(10,3),
            selling_price DECIMAL(10,3),
            stock_quantity INT,
            expiry_date DATE
        )
        """)

        # Create stores table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS stores (
            store_id VARCHAR(10) PRIMARY KEY,
            store_name VARCHAR(100) NOT NULL,
            wilayat VARCHAR(50),
            address VARCHAR(150),
            manager_name VARCHAR(100),
            phone VARCHAR(30),
            opening_date DATE,
            store_type VARCHAR(50),
            number_of_employees INT
        )
        """)

        # Create sales table
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS sales (
            sale_id VARCHAR(10) PRIMARY KEY,
            customer_id VARCHAR(10) NOT NULL,
            product_id VARCHAR(10) NOT NULL,
            store_id VARCHAR(10) NOT NULL,
            quantity INT NOT NULL,
            unit_price DECIMAL(10,3) NOT NULL,
            sale_date DATE NOT NULL,
            payment_method VARCHAR(30),
            discount DECIMAL(5,2),
            total_amount DECIMAL(12,3),
            FOREIGN KEY (customer_id) REFERENCES customers(customer_id),
            FOREIGN KEY (product_id) REFERENCES products(product_id),
            FOREIGN KEY (store_id) REFERENCES stores(store_id)
        )
        """)

        cursor.execute("SHOW TABLES")
        print(cursor.fetchall())

        # ### Insert data
        # Convert Pandas missing values to Python None (SQL NULL). Convert dates to Python dates and numbers to native Python types. Insert parent tables before sales.

        # Convert integer columns while preserving missing values
        customers["age"] = customers["age"].astype("Int64")
        products["stock_quantity"] = products["stock_quantity"].astype("Int64")
        stores["number_of_employees"] = stores["number_of_employees"].astype("Int64")
        sales["quantity"] = sales["quantity"].astype("Int64")

        try:
            # Insert customers
            cursor.executemany("""INSERT INTO customers (customer_id, customer_name, gender, age, phone, email, wilayat, registration_date, membership_type)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON DUPLICATE KEY UPDATE customer_name=VALUES(customer_name), gender=VALUES(gender), age=VALUES(age), phone=VALUES(phone), email=VALUES(email), wilayat=VALUES(wilayat), registration_date=VALUES(registration_date), membership_type=VALUES(membership_type)""", prepare_rows(customers))
            # Insert products
            cursor.executemany("""INSERT INTO products (product_id, product_name, category, brand, supplier, cost_price, selling_price, stock_quantity, expiry_date)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON DUPLICATE KEY UPDATE product_name=VALUES(product_name), category=VALUES(category), brand=VALUES(brand), supplier=VALUES(supplier), cost_price=VALUES(cost_price), selling_price=VALUES(selling_price), stock_quantity=VALUES(stock_quantity), expiry_date=VALUES(expiry_date)""", prepare_rows(products))
            # Insert stores
            cursor.executemany("""INSERT INTO stores (store_id, store_name, wilayat, address, manager_name, phone, opening_date, store_type, number_of_employees)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) ON DUPLICATE KEY UPDATE store_name=VALUES(store_name), wilayat=VALUES(wilayat), address=VALUES(address), manager_name=VALUES(manager_name), phone=VALUES(phone), opening_date=VALUES(opening_date), store_type=VALUES(store_type), number_of_employees=VALUES(number_of_employees)""", prepare_rows(stores))
            # Insert sales
            cursor.executemany("""INSERT INTO sales (sale_id, customer_id, product_id, store_id, quantity, unit_price, sale_date, payment_method, discount, total_amount)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON DUPLICATE KEY UPDATE customer_id=VALUES(customer_id), product_id=VALUES(product_id), store_id=VALUES(store_id), quantity=VALUES(quantity), unit_price=VALUES(unit_price), sale_date=VALUES(sale_date), payment_method=VALUES(payment_method), discount=VALUES(discount), total_amount=VALUES(total_amount)""", prepare_rows(sales))
            connection.commit()
            print("All records loaded successfully")
        except Exception:
            connection.rollback()
            raise
    finally:
        cursor.close()
        connection.close()

@task(name="Verify and report", persist_result=False)
def report_data(rejected_count):
    report_dir = BASE / "reports"
    report_dir.mkdir(exist_ok=True)
    counts = {}
    files = []
    password = os.environ["RETAIL_MYSQL_PASSWORD"]
    connection = mysql.connector.connect(host="localhost", port=3306, user="root", password=password, database="retail_etl_practice")
    cursor = connection.cursor()
    try:
        for table in ["customers", "products", "stores", "sales"]:
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            counts[table] = cursor.fetchone()[0]
            print(table, counts[table])

        # ### Sales details

        cursor.execute("""SELECT s.sale_id, c.customer_name, p.product_name, st.store_name, s.quantity, s.total_amount FROM sales s JOIN customers c ON s.customer_id=c.customer_id JOIN products p ON s.product_id=p.product_id JOIN stores st ON s.store_id=st.store_id""")
        df = pd.DataFrame(cursor.fetchall(), columns=cursor.column_names)
        print(df)
        path = report_dir / "sales_details.csv"
        df.to_csv(path, index=False)
        files.append(path)

        # ### Revenue per store

        cursor.execute("""SELECT st.store_name, SUM(s.total_amount) AS revenue FROM stores st JOIN sales s ON st.store_id=s.store_id GROUP BY st.store_id, st.store_name ORDER BY revenue DESC""")
        df = pd.DataFrame(cursor.fetchall(), columns=cursor.column_names)
        print(df)
        path = report_dir / "revenue_per_store.csv"
        df.to_csv(path, index=False)
        files.append(path)

        # ### Best selling products

        cursor.execute("""SELECT p.product_name, SUM(s.quantity) AS units_sold FROM sales s JOIN products p ON s.product_id=p.product_id GROUP BY p.product_id, p.product_name ORDER BY units_sold DESC""")
        df = pd.DataFrame(cursor.fetchall(), columns=cursor.column_names)
        print(df)
        path = report_dir / "best_selling_products.csv"
        df.to_csv(path, index=False)
        files.append(path)

        # ### Customer spending

        cursor.execute("""SELECT c.customer_name, SUM(s.total_amount) AS spending FROM sales s JOIN customers c ON s.customer_id=c.customer_id GROUP BY c.customer_id, c.customer_name ORDER BY spending DESC""")
        df = pd.DataFrame(cursor.fetchall(), columns=cursor.column_names)
        print(df)
        path = report_dir / "customer_spending.csv"
        df.to_csv(path, index=False)
        files.append(path)

        # ### Estimated gross profit by category

        cursor.execute("""SELECT p.category, SUM(s.total_amount - s.quantity*p.cost_price) AS gross_profit FROM sales s JOIN products p ON s.product_id=p.product_id GROUP BY p.category ORDER BY gross_profit DESC""")
        df = pd.DataFrame(cursor.fetchall(), columns=cursor.column_names)
        print(df)
        path = report_dir / "gross_profit_by_category.csv"
        df.to_csv(path, index=False)
        files.append(path)

        # ### Revenue by wilayat

        cursor.execute("""SELECT st.wilayat, SUM(s.total_amount) AS revenue FROM sales s JOIN stores st ON s.store_id=st.store_id GROUP BY st.wilayat ORDER BY revenue DESC""")
        df = pd.DataFrame(cursor.fetchall(), columns=cursor.column_names)
        print(df)
        path = report_dir / "revenue_by_wilayat.csv"
        df.to_csv(path, index=False)
        files.append(path)
    finally:
        cursor.close()
        connection.close()

    summary = "Retail ETL completed successfully.\n\nDatabase row counts:\n"
    summary += "\n".join(f"{table}: {count}" for table, count in counts.items())
    summary += f"\nRejected sales in this run: {rejected_count}\n"
    summary_path = report_dir / "summary.txt"
    summary_path.write_text(summary, encoding="utf-8")
    archive = report_dir / "retail_etl_report.zip"
    with ZipFile(archive, "w", ZIP_DEFLATED) as z:
        for path in [summary_path, *files]:
            z.write(path, arcname=path.name)
    return summary, str(archive)



    task(name="Email report to admin", persist_result=False)
def send_email(summary, report_path):

    sender = ""
    password ".replace(" ", "")
    receiver = "awishald@gmail.com"

    # Create email
    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = receiver
    msg["Subject"] = "Retail ETL Report"



@flow(name="Retail Sales ETL", log_prints=True)
def retail_etl(send_report=True):
    raw = extract_data()
    clean = transform_data(raw)
    export_data(clean)
    load_data(clean)
    summary, report_path = report_data(len(clean[4]))
    if send_report:
        send_email(summary, report_path)
    get_run_logger().info("Retail ETL completed successfully")


from prefect.schedules import Cron

if __name__ == "__main__":
    # Enter MySQL password if not already defined
    if "RETAIL_MYSQL_PASSWORD" not in os.environ:
        os.environ["RETAIL_MYSQL_PASSWORD"] = getpass("MySQL root password: ")

    # Run the ETL pipeline immediately and send the email report
    retail_etl(send_report=True)