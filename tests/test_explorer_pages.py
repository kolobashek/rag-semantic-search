"""Pagination includes folders, with facet totals computed before paging."""
from types import SimpleNamespace

import pytest

from rag_catalog.ui.explorer_view import _cloud_filter_counts, _explorer_date, _explorer_page_bounds
from rag_catalog.ui.helpers import _file_rows
from rag_catalog.ui.state import EXPLORER_PAGE_SIZES, PageState, capture_screen_state, restore_screen_state


def test_local_file_page_size_survives_navigation_and_clamps_to_filtered_results(tmp_path):
    for i in range(12):
        (tmp_path / f"item {i:02}").mkdir()
    for i in range(15):
        (tmp_path / f"item {i:02}.txt").write_bytes(b"x" * i)
    for name in ("item.csv", "item.dll", "other.txt"):
        (tmp_path / name).write_bytes(b"x")
    state = PageState(cfg={}, screen="explorer", explorer_page_size=10, explorer_page=1,
                      explorer_sort="По размеру", explorer_desc=True, explorer_filter="item")
    dirs, files, _ = _file_rows(tmp_path, state)
    rows = dirs + files
    start, stop = _explorer_page_bounds(state, len(rows))
    assert (start, stop) == (10, 20)
    assert rows[start:stop] == [*dirs[-2:], *files[:8]]
    assert rows[start + 2].name == "item 14.txt"
    capture_screen_state(state)
    state.explorer_page_size = 100
    state.explorer_page = 0
    assert restore_screen_state(state)
    assert _explorer_page_bounds(state, len(rows)) == (10, 20)

    state.explorer_ext = ".csv"
    counts = {}
    dirs, files, _ = _file_rows(tmp_path, state, type_counts=counts)
    assert counts == {"Все": 28, ".txt": 15, ".csv": 1}
    assert not dirs and files == [tmp_path / "item.csv"]
    assert _explorer_page_bounds(state, len(files)) == (0, 1)
    assert state.explorer_page == 0


@pytest.mark.parametrize("size", EXPLORER_PAGE_SIZES)
def test_explorer_last_page_and_invalid_saved_size(size):
    state = PageState(cfg={}, explorer_page_size=size, explorer_page=999)
    assert _explorer_page_bounds(state, size * 2) == (size, size * 2)
    assert _explorer_page_bounds(state, 0) == (0, 0)
    state.explorer_page_size = 99999
    assert _explorer_page_bounds(state, 300) == (0, 25)


def test_cloud_facet_counts_ignore_only_their_own_condition():
    now = 2_000_000

    def file(name, age=0, size=1):
        return SimpleNamespace(name=name, source_mtime=now - age * 86400, size_bytes=size)

    dirs = [SimpleNamespace(name="report folder")]
    files = [file("report A.PDF"), file("report B.pdf", age=4), file("report C.pdf", size=1024**2),
             file("report D.txt"), file("other.pdf")]
    types, dates, sizes = _cloud_filter_counts(
        dirs, files, query="REPORT", extension=".pdf", days=1, size_band="small", now=now,
    )
    assert types == {"Все": 2, ".pdf": 1, ".txt": 1}
    assert dates == {0: 2, 1: 1, 7: 2, 30: 2}
    assert sizes == {"all": 2, "small": 1, "medium": 1}
    types, dates, sizes = _cloud_filter_counts(
        dirs, files, query="report", extension="", days=0, size_band="all", now=now,
    )
    assert types["Все"] == dates[0] == sizes["all"] == 5
    assert _explorer_date("2026-11-13T04:05:06") == "13.11.2026 04:05"
