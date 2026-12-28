"""ListTable contracts without a browser, database, or running NiceGUI server."""

from types import SimpleNamespace

import pytest
from nicegui import Client, ui

from rag_catalog.ui.list_table import ListTable, display, sort_key


@pytest.mark.parametrize("expected", [
    ["-3.10", "-0,02", "0", "0.75", "10.00", "1 200,50", "6500.00"],
    ["2025-12-31", "01.01.2026", "2026-11-13T02:05:08", "13.11.2026 10:00:00", "2026-12-01"],
    ["11.2025", "12.2025", "01.2026", "09.2026", "11.2026"],
    ["11.2025 → далее", "12.2025 → 03.2026", "01.2026", "11.2026 → далее"],
    ["А 2 НУ 42", "а 10 ну 42", "А 100 НУ 42", "М 1 АВ 42"],
])
def test_natural_sort(expected):
    assert sorted(reversed(expected), key=sort_key) == expected


def test_date_format_keeps_timestamp_and_does_not_change_other_labels():
    assert display("2026-11-13") == "13.11.2026"
    assert display("2026-11-13T08:22:30") == "13.11.2026 08:22:30"
    assert display("2026-11-13 08:22:30") == "13.11.2026 08:22:30"
    assert display("2026-11-13-url") == "2026-11-13-url"
    assert display(None) == ""


@pytest.fixture
def table():
    client = Client(ui.page("/test-list-table"))
    try:
        with client:
            columns = [dict(name=key, field=key, label=key) for key in ("unit", "site", "day", "price")]
            rows = [
                dict(id=i, revision=1, unit=f"А {i:03d} НУ 42", site="База" if i % 2 else "Карьер",
                     day="2026-11-13" if i <= 20 else "2026-11-14", price=100 - i, internal="Скрыто")
                for i in range(1, 26)
            ]
            yield ListTable(columns=columns, rows=rows, row_key="id", pagination=10, selection="multiple")
    finally:
        client.delete()


def test_filters_use_all_matching_pages_and_exclude_the_current_column(table):
    assert len(table.rows) == 25
    assert len(table.props["rows"]) == 10
    table._go(1)
    table._filter("day", "13.11.2026")
    assert table.pagination["page"] == 1
    assert len(table.filtered_rows) == 20
    assert table.filtered_rows[0]["day"] == "2026-11-13"
    table._filter("site", "База")
    assert [row["id"] for row in table.filtered_rows] == list(range(1, 21, 2))
    assert len(list(table._matching(exclude="site"))) == 20
    assert len(list(table._matching(exclude="day"))) == 13
    table.set_filter("а019ну")
    assert [row["id"] for row in table.filtered_rows] == [19]
    table.reset_filters()
    assert [row["id"] for row in table.filtered_rows] == [19]
    table.set_filter("Скрыто")
    assert table.filtered_rows == []
    assert table.props["rows"] == []
    assert len(table.rows) == 25


def test_multi_sort_and_refresh_keep_page_within_bounds(table):
    table._sort("site")
    table._sort("price")
    assert [row["id"] for row in table.filtered_rows[:3]] == [25, 23, 21]
    table._sort("price")
    assert [row["id"] for row in table.filtered_rows[:3]] == [1, 3, 5]
    table._go(2)
    assert len(table.props["rows"]) == 5
    table.update_rows(table.rows[:-1], keep_page=True)
    assert table.pagination == {"page": 3, "rowsPerPage": 10}
    assert [row["id"] for row in table.props["rows"]] == [18, 20, 22, 24]
    table.update_rows(table.rows[:14], keep_page=True)
    assert table.pagination["page"] == 2
    assert len(table.props["rows"]) == 4
    table.update_rows([], keep_page=True)
    assert table.pagination["page"] == 1
    assert table.props["rows"] == []


def test_selection_cannot_include_stale_or_hidden_rows_and_resets_on_filter_or_page(table):
    table._select([dict(table.rows[0], price=0), dict(table.rows[1], revision=0), table.rows[-1]])
    assert table.selected == [table.rows[0]]
    assert table.selected[0]["price"] == 99
    table._go(1)
    assert not table.selected
    table._select(table.props["rows"][:2])
    table._filter("site", "База")
    assert not table.selected
    table._select(table.props["rows"][:2])
    table.update_rows([dict(row, revision=2 if row["id"] == 1 else 1) for row in table.rows], clear_selection=False)
    assert [row["id"] for row in table.selected] == [3]
    table.reset_filters()
    assert not table.selected


def test_page_size_is_bounded_even_for_unexpected_events(table):
    for size in (0, -1, 201, 100000):
        table._resize(SimpleNamespace(value=size))
        assert table.pagination["rowsPerPage"] == 10
        assert len(table.props["rows"]) == 10
    table._resize(SimpleNamespace(value=200))
    table.update_rows([dict(id=n, unit="unit") for n in range(520)])
    assert len(table.props["rows"]) == 200
    assert len(table.filtered_rows) == 520
    table._go(100)
    assert table.pagination["page"] == 3
    assert len(table.props["rows"]) == 120
