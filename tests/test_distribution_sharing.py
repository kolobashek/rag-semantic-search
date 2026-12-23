import asyncio
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from nicegui import Client, app, ui

from rag_catalog.core.cloud_drive import registry
from rag_catalog.core.cloud_drive.service import CloudDriveService
from rag_catalog.core.retrieval.query_parser import parse_query
from rag_catalog.core.user_auth_db import UserAuthDB
from rag_catalog.ui import api, explorer_view, helpers
from rag_catalog.ui.state import PageState


@pytest.fixture
def cloud(tmp_path, monkeypatch):
    cfg = {
        "cloud_drive_enabled": True,
        "cloud_drive_db_path": str(tmp_path / "cloud.db"),
        "cloud_drive_storage": "local",
        "cloud_drive_storage_root": str(tmp_path / "storage"),
        "cloud_drive_public_links_enabled": True,
        "users_db_path": str(tmp_path / "users.db"),
    }
    monkeypatch.setattr(api, "load_config", lambda: cfg.copy())
    monkeypatch.setattr(helpers, "_CD_SERVICE_CACHE", {})
    service = CloudDriveService.from_config(cfg)
    service.registry.ensure_root_folder(root_name="Обмен")
    root = "Дистрибутивы"
    if not service.registry.get_folder_by_path(root):
        service.create_folder(name=root)
    return cfg, service


@pytest.mark.parametrize("extension", [".exe", ".msi", ".zip"])
def test_distribution_can_be_shared_as_a_revocable_download(cloud, monkeypatch, extension):
    cfg, service = cloud
    root = "Дистрибутивы"
    folder = service.create_folder(parent_path=root, name="Утилиты")["path"]
    auth = UserAuthDB(cfg["users_db_path"])
    for name, level in (("editor1", "editor"), ("reader1", "viewer")):
        assert auth.admin_create_user(username=name, role="user", password="Test-1234", must_change_password=False)
        service.grant_path_permission(subject_type="user", subject_id=name, path=root, access_level=level)
    token = auth.create_session(username="editor1")
    editor = {"Authorization": f"Bearer {token}"}
    reader = {"Authorization": "Bearer " + auth.create_session(username="reader1")}
    if extension == ".msi":
        cfg["employee_office_url"] = "https://cloud.example.test"
        client = TestClient(app, base_url="http://127.0.0.1:8080")
    else:
        client = TestClient(app, base_url="https://cloud.example.test")
    filename = "Установка 1.0" + extension
    path = f"{folder}/{filename}"
    # Cross the multipart spooling and bounded copy thresholds with inert bytes.
    content = bytes(range(256)) * 4096 + b"end"
    uploaded = client.post(
        "/api/cloud-drive/upload", params={"parent_path": folder}, headers=editor,
        files={"file": (filename, content, "application/octet-stream")},
    )
    assert uploaded.status_code == 200
    assert uploaded.json()["path"] == path
    listing = explorer_view.read_cloud_directory(cfg, auth.get_user_by_session(token), folder, set())
    assert [file.name for file in listing.files] == [filename]

    links = "/api/cloud-drive/share-links"
    assert client.post(links, params={"path": path}, headers=reader).status_code == 403
    expiry = datetime.now(timezone.utc) + timedelta(days=1)
    created = client.post(links, params={"path": path, "expires_at": expiry.isoformat()}, headers=editor)
    assert created.status_code == 200
    link = created.json()
    url = link["url"]
    assert url.startswith("https://cloud.example.test/api/cloud-drive/public/download?token=")
    assert link["access_level"] == "viewer"
    # Keep the actual public download route and FastAPI error responses. NiceGUI's
    # HTML 404 renderer needs a full ui.run() lifecycle on older server versions.
    anonymous = TestClient(FastAPI(routes=[
        route for route in app.routes if getattr(route, "path", "") == "/api/cloud-drive/public/download"
    ]))
    download = anonymous.get(url)
    assert download.status_code == 200
    assert download.content == content
    assert unquote(download.headers["content-disposition"]).endswith(filename)
    assert download.headers["content-disposition"].startswith("attachment;")
    partial = anonymous.get(url, headers={"Range": "bytes=1048576-"})
    assert partial.status_code == 206
    assert partial.content == b"end"
    assert anonymous.get(url + "&path=elsewhere").status_code == 403
    revoke = {"path": path, "token": link["token"]}
    assert client.delete(links, params=revoke, headers=reader).status_code == 403
    assert client.delete(links, params=revoke, headers=editor).json()["ok"]
    assert anonymous.get(url).status_code == 404

    expiring = client.post(links, params={"path": path, "expires_at": expiry.isoformat()}, headers=editor)
    monkeypatch.setattr(registry, "_utc_now", lambda: (expiry + timedelta(seconds=1)).isoformat())
    assert anonymous.get(expiring.json()["url"]).status_code == 404


@pytest.mark.parametrize("folder, distribution, public_links", [
    ("Дистрибутивы", True, True),
    ("Дистрибутивы/Новые утилиты", True, False),
    ("Дистрибутивы старые", False, True),
])
def test_distribution_explorer_search_upload_and_admin_menu(cloud, tmp_path, monkeypatch, folder, distribution, public_links):
    cfg, service = cloud
    cfg["cloud_drive_public_links_enabled"] = public_links
    if not service.registry.get_folder_by_path(folder):
        parent, _, name = folder.rpartition("/")
        service.create_folder(parent_path=parent, name=name)
    source = tmp_path / "example.zip"
    source.write_bytes(b"test")
    service.upload_file(parent_path=folder, filename=source.name, source_path=str(source))
    state = PageState(cfg, screen="explorer", current_user={"username": "demo", "role": "admin"},
                      explorer_cd_path=folder)
    directory = explorer_view.read_cloud_directory(cfg, state.current_user, folder, set())
    # Render one client in memory without resetting NiceGUI's global FastAPI routes.
    monkeypatch.setattr(ui, "timer", lambda *args, **kwargs: None)
    callbacks, queries = {}, []
    on_click = ui.button.on_click

    def capture_click(button, callback):
        callbacks[button.text] = callback
        return on_click(button, callback)

    monkeypatch.setattr(ui.button, "on_click", capture_click)

    async def exercise(client):
        with client:
            explorer_view.render_explorer_screen(
                state, directory=directory, render_fn=None, go_explorer_fn=None,
                open_file_viewer_fn=None, choose_query_fn=None, query_handler=queries.append,
            )
            assert parse_query(queries[0]).path_contains == folder
            elements = client.elements.values()
            search = next(element for element in elements if "rag-explorer-folder-search" in element.classes)
            assert search.props["placeholder"] == (
                "Поиск по имени файла и пути" if distribution else "семантический поиск в этой папке"
            )
            assert any(getattr(e, "text", "") == "Переиндексировать" for e in elements) is not distribution
            await callbacks["Загрузить"]()
            text = " ".join(e.text for e in elements if isinstance(e, ui.label))
            assert ("Содержимое файлов не индексируется" in text) is distribution
            assert ("публичную ссылку" in text) is (distribution and public_links)

    client = Client(ui.page("/test-distribution"))
    try:
        asyncio.run(exercise(client))
    finally:
        client.delete()
