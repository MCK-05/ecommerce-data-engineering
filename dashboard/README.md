# Streamlit dashboard — first milestone

This folder adds a Streamlit UI to the existing FastAPI + PostgreSQL project.
It uses the existing `/health` and `/api/v1/products` endpoints only.
The pipeline-monitor tab deliberately explains which endpoints are not implemented yet.

## Local run (Windows PowerShell)

Terminal 1 — from the repository root:

```powershell
.venv\Scripts\Activate.ps1
python -m uvicorn api.main:app --reload
```

Terminal 2 — from the repository root:

```powershell
.venv\Scripts\Activate.ps1
pip install -r dashboard/requirements.txt
streamlit run dashboard/app.py
```

Open the Streamlit URL printed in the terminal (normally http://localhost:8501).

Make sure PostgreSQL is running and the `products` table contains data.
If the table is empty, run the existing batch ETL pipeline in another terminal:

```powershell
python run_pipeline.py
```

## Streamlit Community Cloud later

Deploy the existing GitHub repository and set the app file path to:

`dashboard/app.py`

Set this secret in the Streamlit app settings after the FastAPI backend has a public URL:

```toml
API_BASE_URL = "https://YOUR-PUBLIC-API-URL"
```

Do not use `localhost` for the hosted dashboard: on Streamlit Cloud it points to the Streamlit server, not your computer.

The dashboard will show an explicit connection error until a reachable API URL is configured.
