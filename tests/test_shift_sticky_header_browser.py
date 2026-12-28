"""Keep journal headings in the viewport while scrolling the page and the grid independently."""

from datetime import date
from pathlib import Path

from test_employee_access_browser import ADMIN, ORG, sign_in
from test_employee_access_browser import office as office
from test_employee_access_browser import pages as pages

from rag_catalog.core.work_shifts import WorkShiftJournal


def test_journal_header_tracks_window_and_real_table_columns(office, pages, tmp_path):
    from playwright.sync_api import expect

    _, url, auth, password = office
    page, _ = pages
    token = auth.create_session(username=ADMIN)
    journal = WorkShiftJournal(Path(auth.db_path).parent / "work_shifts.db", auth)
    for i in range(32):
        journal.save(token, dict(organization_id="north", organization=ORG, work_date=date.today().isoformat(),
                                 shift_number=1, equipment=f"Самосвал {i}", workplace="Карьер",
                                 hours=7, waybill_number=f"ГРУЗ-{i}"))

    page.set_viewport_size({"width": 1280, "height": 720})
    sign_in(page, url, ADMIN, password)
    table = page.locator(".rag-shift-journal table.q-table")
    expect(table.locator("tbody tr")).to_have_count(32)
    expect(table.locator("thead")).to_have_count(1)

    def check_theme(canvas, surface):
        expect(page.locator("body")).to_have_css("background-color", canvas)
        expect(page.locator("body")).to_have_css("background-size", "12px 12px")
        assert "radial-gradient" in page.locator("body").evaluate("el => getComputedStyle(el).backgroundImage")
        expect(page.locator("#app")).to_have_css("background-color", "rgba(0, 0, 0, 0)")
        expect(table.locator("thead")).to_have_css("background-color", surface)
        expect(table.locator("thead")).to_have_css("background-image", "none")
        assert page.evaluate("""() => {
            const color = selector => getComputedStyle(document.querySelector(selector)).color;
            return ['.rag-shift-link', '.rag-shift-filter .q-icon', '.rag-journal-dates input']
                .every(selector => color(selector) === color('.rag-journal-tools > button'));
        }""")

    check_theme("rgb(217, 218, 219)", "rgb(255, 255, 255)")
    page.screenshot(path=str(tmp_path / "silver.png"))
    middle = page.locator(".rag-shift-journal .q-table__middle")
    assert middle.evaluate("el => el.scrollWidth > el.clientWidth && el.scrollHeight <= el.clientHeight + 1")
    table.locator("tbody tr").nth(15).evaluate("el => el.scrollIntoView({block: 'center'})")

    def check_heading(column):
        page.wait_for_function("""index => {
            const grid = document.querySelector('.rag-shift-journal table.q-table');
            const nav = document.querySelector('.rag-header-v2').getBoundingClientRect();
            const rect = grid.tHead.getBoundingClientRect();
            const th = [...grid.tHead.rows[0].cells].at(index);
            const td = [...grid.tBodies[0].rows[15].cells].at(index).getBoundingClientRect();
            const {left, right} = th.getBoundingClientRect();
            const sort = th.querySelector('.rag-shift-sort');
            const button = sort.getBoundingClientRect();
            return window.scrollY > 200 && Math.abs(rect.top - nav.bottom) <= 1 &&
                Math.abs(left - td.left) <= 1 && Math.abs(right - td.right) <= 1 &&
                sort.contains(document.elementFromPoint(button.x + button.width / 2, button.y + button.height / 2));
        }""", arg=column, timeout=5000)

    check_heading(1)  # index 0 is the selection checkbox
    table.get_by_role("button", name="Фильтр: Дата", exact=True).click()
    popup = page.locator(".rag-column-filter:visible")
    expect(popup).to_be_in_viewport()
    expect(page.get_by_role("button", name="Убрать сортировку: Дата", exact=True)).to_be_hidden()
    popup.get_by_role("button", name="Закрыть фильтр").click()
    expect(popup).to_be_hidden()
    table.get_by_role("button", name="Сортировать: Дата", exact=True).click()
    expect(page.get_by_role("button", name="Убрать сортировку: Дата", exact=True)).to_be_visible()
    check_heading(1)
    page.get_by_role("button", name="Сменить цветовую тему", exact=True).click()
    expect(page.locator("body.body--dark")).to_be_visible()
    check_heading(1)
    check_theme("rgb(23, 24, 25)", "rgb(37, 38, 40)")
    page.screenshot(path=str(tmp_path / "sticky-journal.png"))
    page.set_viewport_size({"width": 390, "height": 720})
    page.get_by_role("button", name="Полная таблица", exact=True).click()
    table.locator("tbody tr").nth(15).evaluate("el => el.scrollIntoView({block: 'center'})")
    middle.evaluate("el => { el.scrollLeft = el.scrollWidth; }")
    check_heading(-1)
    table.get_by_role("button", name="Фильтр: Пересечения", exact=True).click()
    expect(popup.get_by_role("option", name="Есть пересечения", exact=True)).to_be_in_viewport()
    popup.get_by_role("button", name="Закрыть фильтр").click()
    expect(popup).to_be_hidden()
    table.get_by_role("button", name="Сортировать: Пересечения", exact=True).click()
    expect(page.get_by_role("button", name="Сортировка · 2", exact=True)).to_be_visible()
    expect(table.locator(".rag-shift-sort.ordered")).to_have_count(2)
    check_heading(-1)
    page.screenshot(path=str(tmp_path / "sticky-journal-mobile.png"))

    # Continue past the table as if there were another panel below the journal.
    table.evaluate("el => { el.closest('.rag-shift-view').style.paddingBottom = '110vh'; }")
    page.evaluate("window.scrollTo(0, document.documentElement.scrollHeight)")
    expect(table.locator("thead")).not_to_be_in_viewport()
    page.evaluate("window.scrollTo(0, 0)")
    page.wait_for_function("""() => {
        const grid = document.querySelector('.rag-shift-journal table.q-table');
        return Math.abs(grid.tHead.getBoundingClientRect().top - grid.getBoundingClientRect().top) <= 1;
    }""", timeout=5000)
    page.emulate_media(media="print")
    expect(page.locator("body")).to_have_css("background-image", "none")
