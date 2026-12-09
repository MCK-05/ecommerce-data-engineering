
import os
import pandas as pd
import pg8000

CSV_FILE = "data/processed/products.csv"

required_columns = [
    "product_id", "product_name", "category", "price",
    "discount_percentage", "rating", "stock", "brand",
    "discounted_price", "stock_status"
]

df = pd.read_csv(CSV_FILE)

if not all(column in df.columns for column in required_columns):
    raise ValueError("CSV is missing required columns")

records = []
for record in df[required_columns].to_dict(orient="records"):
    records.append(tuple(
        None if pd.isna(value)
        else value.item() if hasattr(value, "item")
        else value
        for value in record.values()
    ))

connection = pg8000.connect(
    host=os.environ["NEON_DATABASE_HOST"],
    port=5432,
    database=os.environ["NEON_DATABASE_NAME"],
    user=os.environ["NEON_DATABASE_USER"],
    password=os.environ["NEON_DATABASE_PASSWORD"],
    ssl_context=True
)

try:
    cursor = connection.cursor()

    cursor.executemany("""
        INSERT INTO products (
            product_id, product_name, category, price,
            discount_percentage, rating, stock, brand,
            discounted_price, stock_status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (product_id) DO UPDATE SET
            product_name = EXCLUDED.product_name,
            category = EXCLUDED.category,
            price = EXCLUDED.price,
            discount_percentage = EXCLUDED.discount_percentage,
            rating = EXCLUDED.rating,
            stock = EXCLUDED.stock,
            brand = EXCLUDED.brand,
            discounted_price = EXCLUDED.discounted_price,
            stock_status = EXCLUDED.stock_status,
            updated_at = CURRENT_TIMESTAMP
    """, records)

    connection.commit()

    cursor.execute("SELECT COUNT(*) FROM products")
    print("Products in Neon:", cursor.fetchone()[0])
    print("CSV records uploaded:", len(records))

    cursor.close()

except Exception:
    connection.rollback()
    raise

finally:
    connection.close()
