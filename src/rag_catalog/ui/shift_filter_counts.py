"""Deferred, page-local counts for journal filters and unapplied dialog edits."""

import asyncio
import logging

from nicegui import background_tasks

logger = logging.getLogger(__name__)


class FilterCounts:
    """Only publish the latest result. A slow query never blocks a journal refresh."""

    def __init__(self, load, active):
        self._load = load
        self._active = active
        self._revision = 0
        self._listeners = set()
        self.data = None

    def watch(self, owner, render):
        self._listeners.add(render)
        owner.on("hide", lambda: self._listeners.discard(render))
        render(self.data)

    def _publish(self, data):
        self.data = data
        for render in tuple(self._listeners):
            render(data)

    def invalidate(self):
        self._revision += 1
        self._publish(None)

    def request(self, filters, *, after_paint=None):
        self.invalidate()
        background_tasks.create_lazy(
            self._refresh(self._revision, filters, after_paint), name=f"shift filter counts {id(self)}")

    async def _refresh(self, revision, filters, after_paint):
        def current():
            return revision == self._revision and self._active()

        if not current():
            return
        try:
            if after_paint:
                await after_paint()
            else:
                # Coalesce a burst of edits in the multi-filter dialog.
                await asyncio.sleep(.2)
            if not current():
                return
            result = await self._load(filters)
        except Exception:
            if not current():
                return
            logger.warning("Could not load journal filter counts", exc_info=True)
            result = {}  # Unavailable is distinct from a successful count of zero.
        if current():
            self._publish(result)

    def preview(self, dialog, render):
        """Use committed counts until the first edit, then isolate the preview."""
        draft = FilterCounts(self._load, lambda: self._active() and not dialog.is_deleted and dialog.value)
        self.watch(dialog, render)

        def edited(filters):
            self._listeners.discard(render)
            draft._listeners.add(render)
            draft.request(filters)

        return edited
