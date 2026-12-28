"""Visible file selection and totals follow the filters and the current page."""
import json
from pathlib import Path

from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.cloud_drive import CloudDriveService


def test_cloud_explorer_controls(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    config_path = Path(auth.db_path).parents[1] / "config.json"
    cfg = json.loads(config_path.read_text(encoding="utf-8"))
    folder = Path(cfg["catalog_path"]) / "files"
    folder.mkdir()
    for i in range(3):
        (folder / f"folder {i}").mkdir()
    for i in range(30):
        (folder / f"report {i:02d}.txt").write_text("x" * (i + 3), encoding="utf-8")
    (folder / "report 2.csv").write_text("x", encoding="utf-8")
    CloudDriveService.from_config(cfg).bootstrap_from_catalog(cfg["catalog_path"], import_files=True)

    page, _ = pages
    page.set_default_timeout(12000)
    page.goto(url + "/explorer?path=files&kind=folder")
    page.wait_for_function("window.did_handshake")
    page.get_by_label("Логин или email", exact=True).fill("pilot-smoke-admin")
    page.get_by_label("Пароль", exact=True).fill(password)
    page.get_by_role("button", name="Войти", exact=True).click()
    rows = page.locator('[data-rag-context="explorer-item"]')
    page.locator(".rag-journal-pages:visible").first.wait_for()
    expect(rows).to_have_count(25)
    expect(page.get_by_text("1–25 из 34", exact=True)).to_be_visible()
    page.locator(".rag-select-page-checkbox").click()
    expect(page.get_by_text("Выбрано: 25", exact=True)).to_be_visible()
    page.get_by_role("button", name="Следующая страница", exact=True).click()
    expect(rows).to_have_count(9)
    expect(page.locator(".rag-selection-bar")).to_be_hidden()
    expect(page.get_by_text("26–34 из 34", exact=True)).to_be_visible()
    page.get_by_role("button", name="Размер", exact=False).first.click()
    expect(page.get_by_text("1–25 из 34", exact=True)).to_be_visible()
    page.get_by_role("button", name="Размер", exact=False).first.click()
    expect(rows.nth(3)).to_contain_text("report 29.txt")
    page.get_by_label("Строк на странице", exact=True).click()
    page.get_by_role("option", name="10", exact=True).click()
    expect(rows).to_have_count(10)
    page.get_by_role("button", name="Фильтры и вид", exact=True).click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_label("Имя файла или папки").fill("report 2")
    dialog.get_by_label("Тип файла").click()
    txt = page.get_by_role("option", name=".txt", exact=True)
    expect(txt.locator(".rag-filter-count")).to_have_text("10")
    expect(page.get_by_role("option", name=".csv", exact=True).locator(".rag-filter-count")).to_have_text("1")
    txt.click()
    dialog.get_by_role("button", name="Применить фильтры", exact=True).click()
    expect(page.get_by_text("1–10 из 10", exact=True)).to_be_visible()
    expect(page.get_by_role("button", name="Следующая страница", exact=True)).to_be_disabled()
    colors = []
    for theme in ("light", "dark"):
        if theme == "dark":
            page.get_by_role("button", name="Сменить цветовую тему", exact=True).click()
            page.wait_for_function("document.body.classList.contains('body--dark')")
        page.locator(".rag-select-page-checkbox").click()
        expect(page.get_by_text("Выбрано: 10", exact=True)).to_be_visible()
        action = page.locator("body").evaluate("el => getComputedStyle(el).getPropertyValue('--rag-action').trim()")
        colors.append(action)
        channels = tuple(bytes.fromhex(action.removeprefix("#")))
        assert channels[2] > channels[1] > channels[0]
        for selector in (".rag-tree-row.active .rag-tree-label", ".rag-tree-row.active .rag-tree-label .q-icon",
                         ".rag-sort-header.active", ".rag-select-page-checkbox .q-checkbox__inner--truthy"):
            expect(page.locator(selector).first).to_have_css("color", f"rgb{channels}")
        page.screenshot(path=tmp_path / f"explorer-{theme}.png")
        page.locator(".rag-select-page-checkbox").click()
        expect(page.locator(".rag-selection-bar")).to_be_hidden()
    assert colors[0] != colors[1]
    for width in (1280, 390):
        page.set_viewport_size({"width": width, "height": 900})
        page.screenshot(path=tmp_path / f"explorer-{width}.png")
        assert page.locator(".rag-explorer-commandbar .rag-page-heading, .rag-explorer-actionline").evaluate_all(
            "nodes => nodes.length === 2 && nodes.every(n => n.scrollWidth <= n.clientWidth + 1)"
        )
