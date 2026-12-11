"""The Airflow 3 plugin serves the built frontend from `static/assets`. Nothing outside that folder may be served."""

import os

import pytest

pytest.importorskip("airflow.api_fastapi")

OUTSIDE_CONTENT = "outside the assets folder"


@pytest.fixture
def assets(tmp_path, monkeypatch):
    """A temporary assets folder with one asset in it, and one file next to it that must never be served."""
    from astronomer_starship._af3 import starship

    assets_dir = tmp_path / "static" / "assets"
    (assets_dir / "nested").mkdir(parents=True)
    (assets_dir / "index.js").write_text("console.log('starship')")
    (assets_dir / "nested" / "style.css").write_text("body {}")
    outside = tmp_path / "static" / "outside.txt"
    outside.write_text(OUTSIDE_CONTENT)
    monkeypatch.setattr(starship, "ASSETS_DIR", assets_dir)
    return assets_dir, outside


@pytest.fixture
def client_as(assets, monkeypatch):
    """A client for the Starship app, signed in with the given SimpleAuthManager role (None: not signed in)."""
    from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager
    from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser
    from airflow.api_fastapi.core_api.security import get_user
    from fastapi.testclient import TestClient

    from astronomer_starship._af3.starship import starship_app

    class NoConfigurationAccess(SimpleAuthManager):
        def is_authorized_configuration(self, **kwargs):
            return False

    def make(role, auth_manager=SimpleAuthManager):
        monkeypatch.setattr("airflow.api_fastapi.core_api.security.get_auth_manager", auth_manager)
        if role is not None:
            user = SimpleAuthManagerUser(username=role, role=role)
            monkeypatch.setitem(starship_app.dependency_overrides, get_user, lambda: user)
        return TestClient(starship_app)

    make.without_starship_access = lambda role: make(role, NoConfigurationAccess)
    return make


@pytest.fixture
def client(client_as):
    """Signed in as a user with access to Starship."""
    return client_as("op")


def test_assets_require_authentication(client_as):
    assert client_as(None).get("/assets/index.js").status_code == 401


def test_assets_require_access_to_starship(client_as):
    # Starship access is Airflow configuration read access, like the proxy and the Starship API
    assert client_as.without_starship_access("admin").get("/assets/index.js").status_code == 403


def test_unauthenticated_requests_for_files_outside_the_assets_folder_are_refused(client_as):
    res = client_as(None).get("/assets/%2e%2e/outside.txt")
    assert res.status_code == 401
    assert OUTSIDE_CONTENT not in res.text


@pytest.mark.parametrize(
    "path, media_type",
    [("index.js", "application/javascript"), ("nested/style.css", "text/css")],
)
def test_serves_files_inside_the_assets_folder(client, path, media_type):
    res = client.get("/assets/" + path)
    assert res.status_code == 200, res.text
    assert res.headers["content-type"].startswith(media_type)


def outside_paths(outside):
    """Ways a request path can name the file next to the assets folder."""
    return [
        "../outside.txt",
        "nested/../../outside.txt",
        "./../outside.txt",
        str(outside),  # an absolute path replaces the folder it is joined to
    ]


def test_resolve_asset_refuses_paths_outside_the_assets_folder(assets):
    from astronomer_starship._af3.starship import _resolve_asset

    _, outside = assets
    for path in outside_paths(outside):
        assert _resolve_asset(path) is None, path


def test_resolve_asset_refuses_folders_missing_files_and_null_bytes(assets):
    from astronomer_starship._af3.starship import _resolve_asset

    for path in ["", ".", "nested", "missing.js", "index.js\x00.css"]:
        assert _resolve_asset(path) is None, repr(path)


def test_resolve_asset_refuses_a_symlink_that_leaves_the_assets_folder(assets):
    from astronomer_starship._af3.starship import _resolve_asset

    assets_dir, outside = assets
    link = assets_dir / "link.txt"
    try:
        os.symlink(str(outside), str(link))
    except (OSError, NotImplementedError):
        pytest.skip("symlinks are not available here")
    assert _resolve_asset("link.txt") is None


@pytest.mark.parametrize(
    "template",
    [
        "/assets/%2e%2e/outside.txt",
        "/assets/..%2foutside.txt",
        "/assets/%2e%2e%2foutside.txt",
        "/assets/nested/%2e%2e/%2e%2e/outside.txt",
        "/assets/{quoted_outside}",
        "/assets//{outside}",
    ],
)
def test_requests_for_files_outside_the_assets_folder_get_a_404(client, assets, template):
    from urllib.parse import quote

    _, outside = assets
    url = template.format(outside=str(outside).lstrip("/"), quoted_outside=quote(str(outside), safe=""))
    res = client.get(url)
    assert res.status_code == 404, url
    assert OUTSIDE_CONTENT not in res.text


def test_not_found_response_does_not_repeat_the_requested_path(client):
    res = client.get("/assets/%3Cb%3Emissing%3C%2Fb%3E.js")
    assert res.status_code == 404
    assert "<b>" not in res.text
    assert res.headers["content-type"].startswith("text/plain")
