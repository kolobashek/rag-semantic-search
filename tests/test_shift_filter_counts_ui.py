"""A slow or failed secondary read must never hold up or replace the journal."""

import asyncio
from types import SimpleNamespace

from nicegui import core

from rag_catalog.ui.shift_column_filters import _count_text
from rag_catalog.ui.shift_filter_counts import FilterCounts


def test_wait_for_render_and_skip_superseded_reads(monkeypatch):
    async def exercise():
        monkeypatch.setattr(core, "loop", asyncio.get_running_loop())
        painted = asyncio.Event()
        started = asyncio.Event()
        release = asyncio.Event()
        done = asyncio.Event()
        calls = []
        rendered = []

        async def load(request):
            calls.append(request)
            if request == "old":
                started.set()
                await release.wait()
            return {"equipment": {"truck": len(calls)}}

        def render(data):
            if data is not None:
                rendered.append(data)
                done.set()

        counts = FilterCounts(load, lambda: True)
        counts.watch(SimpleNamespace(on=lambda *_: None), render)
        counts.request("old", after_paint=painted.wait)
        await asyncio.sleep(0)
        assert not calls
        painted.set()
        await asyncio.wait_for(started.wait(), 2)
        assert counts.data is None
        counts.request("discarded", after_paint=painted.wait)
        counts.request("current", after_paint=painted.wait)
        release.set()
        await asyncio.wait_for(done.wait(), 2)
        assert calls == ["old", "current"]
        assert rendered == [{"equipment": {"truck": 2}}]

    asyncio.run(exercise())


def test_unavailable_counts_are_not_reported_as_zero(monkeypatch):
    async def exercise():
        monkeypatch.setattr(core, "loop", asyncio.get_running_loop())
        failed = asyncio.Event()

        async def unavailable(_):
            raise RuntimeError("offline")

        counts = FilterCounts(unavailable, lambda: True)
        counts.watch(SimpleNamespace(on=lambda *_: None), lambda data: failed.set() if data is not None else None)
        counts.request({}, after_paint=lambda: asyncio.sleep(0))
        assert _count_text(counts.data, "equipment", "truck") == "…"
        await asyncio.wait_for(failed.wait(), 2)
        assert _count_text(counts.data, "equipment", "truck") == "—"
        assert _count_text({"equipment": {}}, "equipment", "truck") == "0"

    asyncio.run(exercise())
