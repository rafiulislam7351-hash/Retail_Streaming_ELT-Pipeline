# Global Retail Supply Chain Event Generator

A Python-based synthetic retail supply chain event generator exposed through a Flask REST API. Microsoft Fabric Eventstream polls the API over HTTP and sends the generated events into the Fabric data platform.

**Source repository:** [retail-streaming-web-app](https://github.com/rafiulislam7351-hash/retail-streaming-web-app)

## 1. How the application works

The application has a shared event-generation module and two ways to use it:

- `generator.py` — contains the reusable retail event-generation logic.
- `Data.py` — command-line interface for generating events locally.
- `Connection_API.py` — Flask API that exposes generated events to Microsoft Fabric.
- `requirements.txt` — Python dependencies.
- `Dockerfile` — builds an isolated container image for running the API.

For the Fabric pipeline, run the Flask API and configure an Eventstream HTTP source to poll:

```text
GET /api/retail/events?count=100
```

The endpoint returns a JSON response containing an `events` array.

## 2. Requirements

For a local Python run:

- Git
- Python 3.9 or newer
- pip

For containerized execution:

- Docker Desktop (or Docker Engine)

## 3. Clone the repository

```bash
git clone https://github.com/rafiulislam7351-hash/retail-streaming-web-app.git
cd retail-streaming-web-app
```

## 4. Run locally with Python

### Windows — PowerShell

Create a virtual environment:

```powershell
python -m venv .venv
```

Activate it:

```powershell
.\.venv\Scripts\Activate.ps1
```

Install the dependencies:

```powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Create a local environment file from the example:

```powershell
Copy-Item .env.example .env
```

Set an API key in `.env` if you want requests to require authentication. Generate a key with:

```powershell
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

Put the generated value in `.env`:

```dotenv
API_KEY=replace_with_your_generated_key
```

Start the API:

```powershell
python Connection_API.py
```

The API listens on port `8000` by default.

### macOS / Linux

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
cp .env.example .env
python Connection_API.py
```

## 5. Verify that the API is running

Open the health endpoint:

```text
http://127.0.0.1:8000/health
```

A healthy response confirms that the Flask service has started.

The event endpoint is:

```text
http://127.0.0.1:8000/api/retail/events?count=25
```

If `API_KEY` is configured, include it in the `x-api-key` request header. For example:

```bash
curl -H "x-api-key: YOUR_API_KEY" \
  "http://127.0.0.1:8000/api/retail/events?count=5"
```

Without an API key configured, the endpoint can be called without that header. Keep the API protected when exposing it publicly.

## 6. Run with Docker

Docker packages the API and its dependencies into an image. Running the image as a container isolates the application runtime from the host environment and makes the service easier to start consistently.

Run these commands from the repository root, where the `Dockerfile` is located.

### Step 1 — Build the image

```bash
docker build -t retail-event-generator:latest .
```

This creates a local image named `retail-event-generator` with the `latest` tag.

### Step 2 — Start a container

If you created a `.env` file:

```bash
docker run -d \
  --name retail-events-api \
  -p 8000:8000 \
  --env-file .env \
  retail-event-generator:latest
```

If you are not using a `.env` file:

```bash
docker run -d \
  --name retail-events-api \
  -p 8000:8000 \
  retail-event-generator:latest
```

What these options do:

| Option | Purpose |
|---|---|
| `-d` | Runs the container in the background. |
| `--name retail-events-api` | Assigns a recognizable container name. |
| `-p 8000:8000` | Maps host port `8000` to container port `8000`. |
| `--env-file .env` | Supplies runtime configuration without baking secrets into the image. |

### Step 3 — Check the container

```bash
docker ps
docker logs -f retail-events-api
```

Verify the API from your host:

```bash
curl http://localhost:8000/health
```

Then request a sample batch:

```bash
curl "http://localhost:8000/api/retail/events?count=5"
```

If an API key is configured, include the `x-api-key` header.

### Step 4 — Stop and remove the container

```bash
docker stop retail-events-api
docker rm retail-events-api
```

The image remains on your machine after the container is removed. To remove it too:

```bash
docker rmi retail-event-generator:latest
```

## 7. Connect the API to Microsoft Fabric

Microsoft Fabric runs in the cloud. It cannot reach a service available only at `127.0.0.1` on your computer. The API therefore needs a publicly reachable HTTPS address.

### Option A — Temporary development endpoint with ngrok

1. Start the API locally:

   ```bash
   python Connection_API.py
   ```

   Or start the Docker container using the commands above.

2. In another terminal, start an ngrok tunnel:

   ```bash
   ngrok http 8000
   ```

3. Copy the HTTPS forwarding address displayed by ngrok.
4. Verify that the public health endpoint works:

   ```text
   https://YOUR-NGROK-ADDRESS/health
   ```

Keep the API process/container and ngrok tunnel running while Fabric is polling. A temporary tunnel address may change after restarting ngrok.

### Configure the Eventstream HTTP source

In Microsoft Fabric:

1. Open the `RetailStream` Eventstream.
2. Add or configure an HTTP source.
3. Set the base URL to your public HTTPS host, without the endpoint path or trailing slash.
4. Set the request method to `GET`.
5. Set the relative path to:

   ```text
   /api/retail/events?count=100
   ```

6. If the API uses an API key, add the header:

   ```text
   x-api-key: YOUR_API_KEY
   ```

7. When using ngrok's free plan, also add:

   ```text
   ngrok-skip-browser-warning: true
   ```

8. Set the JSON pointer for the event records to:

   ```text
   /events
   ```

9. Save and publish the Eventstream, then inspect its data preview.

Use the exact connection-field labels shown in your Fabric interface; they can vary between UI versions.

## 8. Fabric data lineage

The following screenshot shows the lineage captured in the Microsoft Fabric workspace. It documents the connection from the `RetailStream` Eventstream to the `DataStorage` Lakehouse, with the `Testing` notebook and SQL analytics endpoint connected downstream.

![Microsoft Fabric lineage: RetailStream Eventstream to DataStorage Lakehouse, Testing notebook, and SQL analytics endpoint](assets/fabric-lineage.webp)

**Lineage flow:**

```text
RetailStream (Eventstream)
          |
          v
DataStorage (Lakehouse)
       /       \
      v         v
Testing       SQL analytics
Notebook      endpoint
```

## 9. Environment configuration

The application reads optional settings from `.env`. Keep secrets out of source control.

| Variable | Purpose | Default |
|---|---|---|
| `API_KEY` | Requires the `x-api-key` header when set. | Empty |
| `DEFAULT_EVENT_COUNT` | Number of events returned when `count` is omitted. | `25` |
| `MAX_EVENT_COUNT` | Maximum permitted event count per request. | `500` |
| `PORT` | API listening port. | `8000` |
| `PRODUCT_POOL_SIZE` | Number of distinct products in the catalog. | `200` |
| `CUSTOMER_POOL_SIZE` | Number of distinct customers in the catalog. | `500` |
| `CATALOG_SEED` | Seed for the stable catalog IDs. | `42` |
| `GENERATOR_SEED` | Optional seed for event randomness. | Unset |

Restart the API after changing `.env`. For a hosted deployment, configure these values as environment variables in the hosting platform.

## 10. Security notes

- Do not commit `.env` or publish your API key.
- Configure an API key before exposing the service through a public HTTPS endpoint.
- Pass secrets to Docker at runtime with `--env-file`; do not bake them into the image.
- Ensure `.env` is excluded by both `.gitignore` and `.dockerignore`.
- Rotate the API key if it is exposed.
- The generated records are synthetic, but public endpoints still consume resources. Keep the maximum event count controlled.

## 11. Troubleshooting

| Issue | What to check |
|---|---|
| `ModuleNotFoundError` | Activate the virtual environment and install `requirements.txt`. |
| Port already in use | Change `PORT` or map a different host port, such as `-p 8080:8000`. |
| Container exits | Inspect `docker logs retail-events-api`. |
| API key returns HTTP 401 | Send the correct `x-api-key` header. |
| Fabric receives service metadata instead of events | Use `/api/retail/events?count=100`, not `/`. |
| Fabric preview is empty | Check that the API and tunnel are running and the JSON pointer is `/events`. |
| Fabric receives an HTML response through ngrok | Add `ngrok-skip-browser-warning: true`. |

---

**Part of the Global Retail Supply Chain & Inventory Intelligence Platform.**
