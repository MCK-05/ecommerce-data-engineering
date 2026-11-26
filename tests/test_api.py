from fastapi.testclient import TestClient

from api.main import app


client = TestClient(app)


def test_health_check():
    response = client.get("/health")

    assert response.status_code == 200

    data = response.json()

    assert data["status"] == "healthy"
    assert data["service"] == "ecommerce-data-engineering-api"

def test_get_products():
    response = client.get("/api/v1/products")

    assert response.status_code == 200

    data = response.json()

    assert data["total_records"] == 100
    assert data["returned_records"] == 10
    assert len(data["products"]) == 10

    assert "product_id" in data["products"][0]
    assert "product_name" in data["products"][0]
    assert "price" in data["products"][0]

def test_filter_products_by_category():
    response = client.get(
        "/api/v1/products",
        params={"category": "beauty"}
    )

    assert response.status_code == 200

    data = response.json()

    assert data["total_records"] == 5
    assert data["returned_records"] == 5

    for product in data["products"]:
        assert product["category"] == "beauty"

def test_filter_products_by_category_and_brand():
    response = client.get(
        "/api/v1/products",
        params={
            "category": "beauty",
            "brand": "Essence"
        }
    )

    assert response.status_code == 200

    data = response.json()

    assert data["total_records"] == 1
    assert data["returned_records"] == 1

    product = data["products"][0]

    assert product["category"] == "beauty"
    assert product["brand"] == "Essence"

def test_sort_products_by_price_ascending():
    response = client.get(
        "/api/v1/products",
        params={
            "sort_by": "price",
            "order": "asc"
        }
    )

    assert response.status_code == 200

    data = response.json()
    products = data["products"]

    prices = [product["price"] for product in products]

    assert prices == sorted(prices)
    assert data["sort_by"] == "price"
    assert data["order"] == "asc"

def test_get_product_by_id():
    response = client.get("/api/v1/products/1")

    assert response.status_code == 200

    data = response.json()

    assert data["product_id"] == 1
    assert data["product_name"] == "Essence Mascara Lash Princess"

def test_get_nonexistent_product():
    response = client.get("/api/v1/products/999")

    assert response.status_code == 404

    data = response.json()

    assert data["detail"] == "Product with ID 999 not found"

def test_filter_products_by_price_range():
    response = client.get(
        "/api/v1/products",
        params={
            "min_price": 10,
            "max_price": 50
        }
    )

    assert response.status_code == 200

    data = response.json()

    assert data["total_records"] > 0

    for product in data["products"]:
        assert 10 <= product["price"] <= 50

def test_invalid_limit():
    response = client.get(
        "/api/v1/products",
        params={"limit": 0}
    )

    assert response.status_code == 422
def test_invalid_sort_column():
    response = client.get(
        "/api/v1/products",
        params={"sort_by": "invalid_column"}
    )

    assert response.status_code == 422
def test_negative_min_price():
    response = client.get(
        "/api/v1/products",
        params={"min_price": -10}
    )

    assert response.status_code == 422