import os
from typing import Any

import pandas as pd
import requests
import streamlit as st


st.set_page_config(
    page_title="E-Commerce Data Platform",
    page_icon="🛒",
    layout="wide",
    initial_sidebar_state="expanded",
)


def configured_api_url() -> str:
    """Read API URL from Streamlit secrets or environment."""
    try:
        value = st.secrets.get("API_BASE_URL", "")
    except Exception:
        value = ""
    return (value or os.getenv("API_BASE_URL") or "http://localhost:8000").rstrip("/")


@st.cache_data(ttl=30, show_spinner=False)
def fetch_health(api_url: str) -> dict[str, Any]:
    response = requests.get(f"{api_url}/health", timeout=8)
    response.raise_for_status()
    return response.json()


@st.cache_data(ttl=30, show_spinner=False)
def fetch_products(api_url: str) -> dict[str, Any]:
    response = requests.get(
        f"{api_url}/api/v1/products",
        params={"limit": 100, "offset": 0, "sort_by": "product_id", "order": "asc"},
        timeout=15,
    )
    response.raise_for_status()
    return response.json()


def money(value: Any) -> str:
    if value is None or pd.isna(value):
        return "—"
    return f"${float(value):,.2f}"


st.title("🛒 E-Commerce Data Engineering Platform")
st.caption(
    "Interactive view of product data served by the project's FastAPI backend."
)

with st.sidebar:
    st.header("Connection")
    api_url = st.text_input(
        "FastAPI base URL",
        value=configured_api_url(),
        help=(
            "For local development use http://localhost:8000. "
            "For a hosted dashboard, configure API_BASE_URL in Streamlit secrets."
        ),
    ).strip().rstrip("/")
    if st.button("↻ Refresh data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption("Data refresh cache: 30 seconds")
    st.caption("Backend: FastAPI · Database: PostgreSQL")

if not api_url:
    st.error("Enter the URL of your FastAPI backend in the sidebar.")
    st.stop()

try:
    health = fetch_health(api_url)
    products_payload = fetch_products(api_url)
    products = products_payload.get("products", [])
    df = pd.DataFrame(products)
except requests.exceptions.ConnectionError:
    st.error("Cannot connect to the FastAPI backend.")
    st.info(
        "For local testing, start the API in another terminal with:\n\n"
        "`python -m uvicorn api.main:app --reload`"
    )
    st.caption(
        "When deployed, localhost refers to the dashboard server—not your laptop. "
        "Use the public API URL in Streamlit secrets."
    )
    st.stop()
except requests.exceptions.Timeout:
    st.error("The API request timed out. Check whether the backend is awake and reachable.")
    st.stop()
except requests.exceptions.HTTPError as exc:
    st.error(f"The API returned an HTTP error: {exc}")
    st.stop()
except (ValueError, requests.exceptions.RequestException) as exc:
    st.error(f"Could not read API data: {exc}")
    st.stop()

if df.empty:
    st.warning(
        "The API is reachable, but it returned no product records. "
        "Run the batch ETL pipeline and refresh this dashboard."
    )
    st.metric("API status", health.get("status", "unknown"))
    st.stop()

# Normalize numeric columns for reliable metrics and filters.
for column in ["price", "discounted_price", "rating", "stock"]:
    if column in df.columns:
        df[column] = pd.to_numeric(df[column], errors="coerce")

total_products = int(products_payload.get("total_records", len(df)))
category_count = int(df["category"].nunique()) if "category" in df.columns else 0
average_price = float(df["price"].mean()) if "price" in df.columns else 0.0
low_stock_count = int((df["stock"].fillna(0) < 10).sum()) if "stock" in df.columns else 0

status_text = str(health.get("status", "unknown")).upper()
st.success(f"API connection: {status_text} · {health.get('service', 'FastAPI service')}")

overview_tab, products_tab, pipeline_tab = st.tabs(
    ["Overview", "Products", "Pipeline monitor"]
)

with overview_tab:
    st.subheader("Product data overview")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Products in database", f"{total_products:,}")
    m2.metric("Categories represented", f"{category_count:,}")
    m3.metric("Average product price", money(average_price))
    m4.metric("Low-stock products", f"{low_stock_count:,}")

    left, right = st.columns([1.15, 1])
    with left:
        st.markdown("#### Products by category")
        if "category" in df.columns:
            category_chart = (
                df.groupby("category", dropna=False)
                .size()
                .sort_values(ascending=False)
                .rename("Products")
            )
            st.bar_chart(category_chart)
        else:
            st.info("The API response does not contain a category field.")

    with right:
        st.markdown("#### Stock status")
        if "stock_status" in df.columns:
            stock_chart = df["stock_status"].fillna("Unknown").value_counts()
            st.bar_chart(stock_chart)
        else:
            st.info("The API response does not contain stock_status.")

    st.markdown("#### Recently returned products")
    display_columns = [
        col for col in
        ["product_id", "product_name", "category", "brand", "price", "stock", "stock_status"]
        if col in df.columns
    ]
    st.dataframe(df[display_columns].head(8), use_container_width=True, hide_index=True)

with products_tab:
    st.subheader("Explore products")
    filtered = df.copy()

    c1, c2, c3 = st.columns([1.2, 1, 1])
    with c1:
        search_text = st.text_input("Search product name", placeholder="e.g. phone")
    with c2:
        categories = sorted(df["category"].dropna().astype(str).unique()) if "category" in df.columns else []
        selected_category = st.selectbox("Category", ["All"] + categories)
    with c3:
        brands = sorted(df["brand"].dropna().astype(str).unique()) if "brand" in df.columns else []
        selected_brand = st.selectbox("Brand", ["All"] + brands)

    if search_text and "product_name" in filtered.columns:
        filtered = filtered[
            filtered["product_name"].astype(str).str.contains(search_text, case=False, na=False)
        ]
    if selected_category != "All" and "category" in filtered.columns:
        filtered = filtered[filtered["category"].astype(str) == selected_category]
    if selected_brand != "All" and "brand" in filtered.columns:
        filtered = filtered[filtered["brand"].astype(str) == selected_brand]

    st.caption(f"Showing {len(filtered)} of {total_products} products returned by the API.")
    st.dataframe(filtered, use_container_width=True, hide_index=True)

with pipeline_tab:
    st.subheader("Pipeline monitoring")
    st.info(
        "The current FastAPI backend does not yet expose pipeline-run, order-event, "
        "or dead-letter-queue endpoints. Those records already have database tables "
        "in this project; the next implementation step is to add read-only API "
        "endpoints and connect this tab to them."
    )
    st.markdown("**Existing database tables to expose next:**")
    st.write("- `pipeline_runs` — batch pipeline execution history")
    st.write("- `order_events` — validated order events")
    st.write("- `order_events_dlq` — rejected events and validation reasons")
    st.caption(
        "No live streaming or pipeline status is simulated in this dashboard."
    )

with st.expander("API connection details"):
    st.write(f"**Base URL:** `{api_url}`")
    st.write(f"**Health response:** `{health}`")
    st.write(f"**Products endpoint:** `{api_url}/api/v1/products`")
    st.write(f"**Swagger documentation:** `{api_url}/docs`")

st.divider()
st.caption(
    "Portfolio demo · Python · Streamlit · FastAPI · PostgreSQL · "
    "Batch ETL · Kafka/Spark streaming (backend pipeline)"
)
