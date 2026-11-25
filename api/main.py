
from fastapi import FastAPI
from api.database import get_db_connection
from fastapi import FastAPI, Query
from fastapi import FastAPI, Query, HTTPException
app = FastAPI(
    title="E-Commerce Data Engineering API",
    description="REST API for accessing e-commerce data",
    version="1.0.0"
)


@app.get("/")
def root():
    return {
        "message": "Welcome to E-Commerce Data Engineering API"
    }


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "ecommerce-data-engineering-api"
    }



@app.get("/api/v1/products")
def get_products(
    limit: int = Query(default=10, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    category: str = None,
    brand: str = None,
    min_price: float | None = Query(default=None, ge=0),
    max_price: float | None = Query(default=None, ge=0)
):
    connection = None

    try:
        connection = get_db_connection()
        cursor = connection.cursor()

        query = """
            SELECT
                product_id,
                product_name,
                category,
                price,
                discount_percentage,
                rating,
                stock,
                brand,
                discounted_price,
                stock_status
            FROM products
            WHERE 1=1
        """

        count_query = """
            SELECT COUNT(*)
            FROM products
            WHERE 1=1
        """

        parameters = []

        if category:
            query += " AND LOWER(category) = LOWER(%s)"
            count_query += " AND LOWER(category) = LOWER(%s)"
            parameters.append(category)

        if brand:
            query += " AND LOWER(brand) = LOWER(%s)"
            count_query += " AND LOWER(brand) = LOWER(%s)"
            parameters.append(brand)

        if min_price is not None:
            query += " AND price >= %s"
            count_query += " AND price >= %s"
            parameters.append(min_price)

        if max_price is not None:
            query += " AND price <= %s"
            count_query += " AND price <= %s"
            parameters.append(max_price)
        
        cursor.execute(count_query, tuple(parameters))
        total_records = cursor.fetchone()[0]

        query += " ORDER BY product_id LIMIT %s OFFSET %s"

        cursor.execute(
            query,
            tuple(parameters + [limit, offset])
        )

        rows = cursor.fetchall()

        columns = [
            "product_id",
            "product_name",
            "category",
            "price",
            "discount_percentage",
            "rating",
            "stock",
            "brand",
            "discounted_price",
            "stock_status"
        ]

        products = [
            dict(zip(columns, row))
            for row in rows
        ]

        cursor.close()

        return {
            "total_records": total_records,
            "limit": limit,
            "offset": offset,
            "returned_records": len(products),
            "filters": {
                "category": category,
                "brand": brand,
                "min_price": min_price,
                "max_price": max_price
                },
            "products": products
        }

    finally:
        if connection:
            connection.close()


@app.get("/api/v1/products/{product_id}")
def get_product_by_id(product_id: int):
    connection = None

    try:
        connection = get_db_connection()
        cursor = connection.cursor()

        cursor.execute(
            """
            SELECT
                product_id,
                product_name,
                category,
                price,
                discount_percentage,
                rating,
                stock,
                brand,
                discounted_price,
                stock_status
            FROM products
            WHERE product_id = %s
            """,
            (product_id,)
        )

        row = cursor.fetchone()
        cursor.close()

        if row is None:
            raise HTTPException(
                status_code=404,
                detail=f"Product with ID {product_id} not found"
            )

        columns = [
            "product_id",
            "product_name",
            "category",
            "price",
            "discount_percentage",
            "rating",
            "stock",
            "brand",
            "discounted_price",
            "stock_status"
        ]

        product = dict(zip(columns, row))

        return product

    finally:
        if connection:
            connection.close()
