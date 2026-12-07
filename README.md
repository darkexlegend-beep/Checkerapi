# RazorX Shopify API

FastAPI backend for the RazorX bot. 4 files, no database, no build step.

## Deploy on Render

### Option A — Blueprint (fastest)
1. Push these 4 files to a **private** GitHub repo.
2. Render Dashboard → **New → Blueprint** → select the repo.
3. `render.yaml` is detected. Click **Apply**.
4. Set `API_KEY` in the service's Environment tab (any random string, e.g. `openssl rand -hex 24`).
5. Wait for **Live**. Copy the URL: `https://razorx-shopify-api.onrender.com`.

### Option B — Manual
1. Render Dashboard → **New → Web Service** → connect the repo.
2. Runtime **Python 3**, Build `pip install -r requirements.txt`,
   Start `uvicorn app:app --host 0.0.0.0 --port $PORT --workers 1 --loop uvloop --http httptools`.
3. Health check path `/health`. Plan **Starter**.
4. Add env `PYTHON_VERSION=3.11.9`, `MAX_CONCURRENCY=500`, `API_KEY=<random>`.
5. Deploy.

### Verify