import gzip
import os
from pathlib import Path
from typing import Optional

import httpx
from airflow.api_fastapi.core_api.security import requires_access_configuration
from airflow.plugins_manager import AirflowPlugin
from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import FileResponse
from starlette.concurrency import run_in_threadpool

from astronomer_starship.common import HttpError, validate_proxy_url

PLUGIN_DIR = Path(__file__).parent.parent
STATIC_DIR = PLUGIN_DIR / "static"
ASSETS_DIR = STATIC_DIR / "assets"

ALLOWED_PROXY_METHODS = ["GET", "POST", "PATCH", "DELETE"]

starship_app = FastAPI(title="Starship", version="1.0.0")


@starship_app.get("/")
async def serve_index():
    return FileResponse(STATIC_DIR / "index.html", media_type="text/html")


def _resolve_asset(filename: str) -> Optional[Path]:
    """The file `filename` names inside the assets folder, or None if there is no such file there.

    `filename` comes straight from the request path, so joining it to the assets folder is not enough: `..` segments,
    an absolute path or a symlink can each lead outside the folder. Resolve the path first, then require the result to
    be inside the resolved assets folder.
    """
    try:
        assets_dir = ASSETS_DIR.resolve()
        file_path = (assets_dir / filename).resolve()
        file_path.relative_to(assets_dir)
    except (OSError, ValueError):
        # ValueError: the path is outside the assets folder, or holds a null byte
        return None
    return file_path if file_path.is_file() else None


# Airflow mounts plugin FastAPI apps without auth, so the route declares the Starship permission itself.
# The browser loads these files without an Authorization header, only with the Airflow session cookie. Airflow's
# `get_user` accepts that cookie from Airflow 3.1.1 on; on 3.0.x and 3.1.0 these requests get a 401.
@starship_app.get(
    "/assets/{filename:path}",
    dependencies=[Depends(requires_access_configuration("GET"))],
)
async def serve_assets(filename: str):
    file_path = _resolve_asset(filename)
    if file_path is None:
        # the requested path is not repeated in the response
        return Response(content="Static asset not found", status_code=404, media_type="text/plain")

    if file_path.suffix == ".js":
        media_type = "application/javascript"
    elif file_path.suffix == ".css":
        media_type = "text/css"
    else:
        media_type = "application/octet-stream"

    return FileResponse(
        file_path,
        media_type=media_type,
        headers={
            "Cache-Control": "no-cache, no-store, must-revalidate",
            "Pragma": "no-cache",
            "Expires": "0",
        },
    )


def _get_proxy_token(request: Request) -> Optional[str]:
    headers = request.headers
    return (
        headers.get("Starship-Proxy-Token")
        or headers.get("STARSHIP-PROXY-TOKEN")
        or headers.get("starship-proxy-token")
        or headers.get("Starship_Proxy_Token")
        or headers.get("STARSHIP_PROXY_TOKEN")
        or headers.get("starship_proxy_token")
    )


# Airflow mounts plugin FastAPI apps without auth, so the proxy declares the Starship API permission itself.
@starship_app.api_route(
    "/proxy",
    methods=ALLOWED_PROXY_METHODS,
    dependencies=[Depends(requires_access_configuration("GET"))],
)
async def proxy(request: Request):
    token = _get_proxy_token(request)
    if not token:
        return Response(content="No Token Provided", status_code=400)

    url = request.query_params.get("url")
    if not url:
        return Response(content="No URL Provided", status_code=400)

    if "/api/v1/health" in url:
        url = url.replace("/api/v1/health", "/api/v2/monitor/health")

    try:
        # resolves the host with a blocking getaddrinfo, so keep it off the event loop
        await run_in_threadpool(validate_proxy_url, url)
    except HttpError as e:
        return Response(content=e.msg, status_code=e.status_code, media_type="text/plain")

    body = await request.body()
    proxy_headers = {"Authorization": f"Bearer {token}"}
    if body:
        proxy_headers["Content-Type"] = "application/json"

    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            response = await client.request(
                method=request.method,
                url=url,
                headers=proxy_headers,
                params=dict(request.query_params) if request.query_params else None,
                content=body if body else None,
            )

        if os.getenv("DEBUG", False):
            print(
                f"url={url}\n"
                f"request_method={request.method}\n"
                f"proxy_headers={proxy_headers}\n"
                f"body={body}\n"
                "===========\n"
                f"response.status_code={response.status_code}\n"
                f"response.content={response.content}\n"
            )

        response_content = response.content
        response_headers = {
            "Starship-Proxy-Status": "OK",
            "Content-Type": response.headers.get("content-type", "application/json"),
        }

        # Forward Retry-After header for rate limit handling
        if "retry-after" in response.headers:
            response_headers["Retry-After"] = response.headers.get("retry-after")

        # GZIP compress response if large (>1KB) and client accepts gzip
        accept_encoding = request.headers.get("Accept-Encoding", "")
        if len(response_content) > 1024 and "gzip" in accept_encoding.lower():
            response_content = gzip.compress(response_content)
            response_headers["Content-Encoding"] = "gzip"
            response_headers["X-Uncompressed-Size"] = str(len(response.content))

        return Response(
            content=response_content,
            status_code=response.status_code,
            headers=response_headers,
        )

    except httpx.RequestError as e:
        return Response(
            content=f"Proxy request failed: {str(e)}",
            status_code=502,
        )


class StarshipPlugin(AirflowPlugin):
    name = "starship"

    fastapi_apps = [
        {
            "app": starship_app,
            "url_prefix": "/starship",
            "name": "Starship Static",
        }
    ]

    external_views = [
        {
            "name": "Migration Tool Starship",
            "href": "starship/",
            "destination": "nav",
            "category": "Admin",
            "url_route": "starship",
        }
    ]
