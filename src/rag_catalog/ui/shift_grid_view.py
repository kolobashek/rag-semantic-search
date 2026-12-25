"""Spreadsheet-style entry of draft vehicle shifts; only changed rows cross the socket."""

from collections import Counter
from datetime import date

from nicegui import ui
from nicegui.element import Element

from rag_catalog.core.shift_grid import DIRECTORIES, FIELDS, MAX_ROWS, GridIssues

GRID_CSS = """
.q-dialog__inner > .rag-grid {
    display:flex; flex-direction:column; width:100%; height:100dvh; overflow:hidden;
    background:var(--rag-surface-strong); color:var(--rag-text); font-size:14px;
    font-variant-numeric:tabular-nums; user-select:text;
}
.rag-grid .sg-bar, .rag-grid .sg-plan {
    display:flex; flex-wrap:wrap; align-items:center; gap:6px 12px; padding:8px 14px;
}
.rag-grid .sg-bar > strong {font-size:18px}
.rag-grid .sg-dim {color:var(--rag-muted)}
.rag-grid .sg-common {
    display:grid; grid-template-columns:1fr 1.25fr 1.25fr 1.5fr auto; gap:8px;
    padding:0 14px 12px;
}
.rag-grid .sg-common .q-field {min-width:0}
.rag-grid .sg-plan {background:var(--rag-hover); font-size:13px}
.rag-grid .sg-plan select, .rag-grid .sg-count input {
    color:inherit; border:1px solid var(--rag-border-strong); border-radius:5px;
    padding:5px; background:var(--rag-surface-strong); margin-left:5px;
}
.rag-grid .sg-count {display:flex; align-items:center; color:var(--rag-muted)}
.rag-grid .sg-count input {width:64px; height:40px; color:var(--rag-text)}
.rag-grid .sg-scroll {
    flex:1; min-height:100px; overflow:auto; overscroll-behavior:contain;
    scroll-padding:42px 0 0 68px; border-block:1px solid var(--rag-border-strong);
}
.rag-grid table {border-spacing:0; width:100%; border-collapse:separate; text-align:left}
.rag-grid th, .rag-grid td {
    border-right:1px solid var(--rag-border); border-bottom:1px solid var(--rag-border);
    padding:0; white-space:nowrap; text-align:left;
}
.rag-grid th {
    padding:8px; position:sticky; background:var(--rag-sunken); color:var(--rag-muted);
    font-size:13px; z-index:1; font-weight:600;
}
.rag-grid thead th {top:0; z-index:2; padding:0}
.rag-grid th:first-child {left:0; text-align:right; min-width:64px; padding:0 8px}
.rag-grid .sg-heading {
    display:flex; align-items:center; justify-content:space-between; padding:0 5px 0 7px;
    border:0; font:inherit; width:100%; height:38px; color:inherit; background:none; cursor:pointer;
}
.rag-grid .sg-heading:hover, .rag-grid .sg-selected td {background:var(--rag-hover)}
.rag-grid .sg-pick {display:flex; align-items:center; justify-content:space-between; gap:4px; cursor:pointer; height:36px}
.rag-grid .sg-pick input {accent-color:var(--rag-accent); margin:0; width:16px; height:16px; cursor:pointer}
.rag-grid thead th:first-child {z-index:3}
.rag-grid .sg-box {display:flex; align-items:center}
.rag-grid .sg-input {
    width:0; flex:1; min-width:0; height:36px; border:none; font:inherit; outline:none;
    color:inherit; background:transparent; padding:5px 7px; text-overflow:ellipsis;
}
.rag-grid .sg-date {position:relative; cursor:pointer; color:var(--rag-muted)}
.rag-grid .sg-date input {position:absolute; inset:0; opacity:0; width:100%; cursor:pointer}
.rag-grid .sg-date input::-webkit-calendar-picker-indicator {position:absolute; inset:0; width:100%; height:100%; cursor:pointer}
.rag-grid tr:focus-within td, .rag-grid tr:hover td {background:var(--rag-hover)}
.rag-grid .sg-box:focus-within {box-shadow:inset 0 0 0 2px var(--rag-accent);background:var(--rag-surface-strong)}
.rag-grid .sg-assigned {padding:0 8px; color:var(--rag-muted)}
.rag-grid .sg-invalid td {border-bottom:1px solid var(--rag-danger)}
.rag-grid .sg-alert, .rag-grid .sg-error {color:var(--rag-danger); padding:6px 14px; white-space:normal}
.rag-grid .sg-bottom {font-size:14px}
@media (max-width:900px) {
    .rag-grid .sg-common {grid-template-columns:repeat(2,minmax(0,1fr))}
    .rag-grid .sg-common .q-field__native {text-overflow:ellipsis}
    .rag-grid thead th.sg-meter {min-width:100px !important; font-size:12px}
    .rag-grid .sg-meter .sg-heading {white-space:normal; line-height:1.15; text-align:left}
    .rag-grid .sg-bar, .rag-grid .sg-plan {padding:5px 8px; gap:4px 8px}
    .rag-grid .sg-bar > strong {font-size:15px}
    .q-dialog__inner > .rag-grid {overflow:auto}
    .rag-grid .sg-scroll {min-height:180px}
}
"""


class ShiftGrid(Element, component="static/shift_grid.js"):
    """Local cell editing keeps keyboard navigation independent of server latency."""


def _duration(minutes):
    return f"{minutes // 60}:{minutes % 60:02}" if minutes % 60 else str(minutes // 60)


def _draft(row, labels):
    fields = {k: str(row.get(k) or "") for k in FIELDS}
    fields.update(
        id=row["id"], revision=row["revision"], employee=labels.get(row["employee"], row["employee_name"]),
        work_date=date.fromisoformat(row["work_date"]).strftime("%d.%m.%Y"),
        hours=_duration(row["work_minutes"]), repair_hours=_duration(row["repair_minutes"]),
        breaks=_duration(row["break_minutes"]), assigned_employee=row["assigned_employee_name"],
        assigned_equipment=row["assigned_equipment"],
        meter_locked=row.get("meter_locked", False),
    )
    return fields


def grid_recovery(username, resume):
    """The browser keeps the cells. Only draft references are sent to reopen a grid."""
    inbox = ShiftGrid()
    inbox.props.update(inbox=True, owner=username, organizations={}, choices={}, initial=[], limit=MAX_ROWS)
    inbox.on("resume", resume)
    return inbox


async def show_shift_grid(journal, call, managed_orgs, refresh, error, username, selected=None, recovery=None):
    if not managed_orgs:
        return
    if recovery is not None:
        org = recovery.get("org")
        refs = recovery.get("refs")
        if (not isinstance(org, str) or org not in managed_orgs or not isinstance(refs, list)
                or len(refs) > MAX_ROWS or not isinstance(recovery.get("key"), str)
                or not all(isinstance(pair, list) and len(pair) == 2 and all(type(n) is int for n in pair)
                           for pair in refs)):
            error(ValueError("Проверьте доступ к организации и состав таблицы"))
            return
        selected = [dict(id=key, revision=revision) for key, revision in refs]
    elif not selected and len(managed_orgs) > 1:
        with ui.dialog() as picker, ui.card():
            ui.label("Табличный ввод").classes("text-lg font-semibold")
            for key, name in managed_orgs.items():
                ui.button(name, on_click=lambda _, value=key: picker.submit(value)).props("flat no-caps")
        org = await picker
        if not org:
            return
    else:
        org = selected[0]["organization_id"] if selected else next(iter(managed_orgs))
    try:
        originals = await call(journal.grid_drafts, [(r["id"], r["revision"]) for r in selected]) if selected else []
        if any(row["organization_id"] != org for row in originals):
            raise ValueError("Выберите смены одной организации")
        names = await call(journal.users, organization_id=org)
        refs = await call(journal.references)
    except Exception as exc:
        error(exc)
        return
    names = {k: s.removesuffix(" (без входа)") for k, s in names.items()}
    counts = Counter(s.casefold() for s in names.values())
    labels = {k: s if counts[s.casefold()] == 1 else f"{s} ({k})" for k, s in names.items()}
    lookup = {s.casefold(): k for k, s in labels.items()}
    choices = {k: sorted([r["name"] for r in refs if r["kind"] == k and r["organization_id"] == org],
                         key=str.casefold) for k in DIRECTORIES}
    choices["organization"] = choices["organization"] or [managed_orgs[org]]
    choices["employee"] = sorted(labels.values(), key=str.casefold)
    working_names = {r["name"]: r["working_name"] for r in refs
                     if r["kind"] == "equipment" and r["organization_id"] == org and r.get("working_name")}
    originals.sort(key=lambda r: (r["work_date"], r["shift_number"], r["id"]))
    initial = [_draft(row, labels) for row in originals]
    busy = False

    async def previous(event):
        serial = event.args["serial"]
        try:
            readings = await call(journal.grid_previous, org, event.args["queries"], [r["id"] for r in originals])
        except Exception as exc:
            grid.run_method("previous", serial, None)
            error(exc)
        else:
            grid.run_method("previous", serial, readings)

    async def save(event):
        nonlocal busy
        if busy:
            return
        busy = True
        try:
            rows = event.args["rows"]
            if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_ROWS:
                raise ValueError("Проверьте количество строк")
            payload, issues = [], {}
            for row in rows:
                pos = row["position"]
                if type(pos) is not int or not 1 <= pos <= (len(originals) or MAX_ROWS):
                    raise ValueError("Неверный номер строки")
                data = {k: row[k].strip() for k in FIELDS}
                if originals:
                    old = originals[pos - 1]
                    data.update(id=old["id"], revision=old["revision"])
                if originals and data["employee"] == initial[pos - 1]["employee"]:
                    data["employee"] = old["employee"]
                elif data["employee"].casefold() in lookup:
                    data["employee"] = lookup[data["employee"].casefold()]
                else:
                    issues[pos] = "Выберите сотрудника из списка по ФИО"
                payload.append(dict(data, position=pos, carry=bool(row.get("carry"))))
            if issues:
                raise GridIssues(issues)
            count = await call(journal.save_grid, org, payload)
        except GridIssues as exc:
            grid.run_method("failed", {str(k): v for k, v in exc.issues.items()})
        except Exception as exc:
            grid.run_method("failed", {})
            error(exc)
        else:
            # Delete only the browser snapshot that was acknowledged by the journal.
            try:
                await grid.run_method("acknowledge", timeout=5)
            except TimeoutError:
                pass  # A disconnected client keeps its copy for manual reconciliation.
            dialog.close()
            ui.notify(f"Сохранено черновиков: {count}", type="positive", position="top")
            await refresh(True)
        finally:
            busy = False

    with ui.dialog().props("maximized persistent") as dialog:
        grid = ShiftGrid()
        grid.props.update(choices=choices, aliases=working_names, initial=initial, limit=MAX_ROWS, owner=username, org=org,
                          restore=recovery["key"] if recovery else "")
        grid.on("save", save)
        grid.on("history", previous)
        grid.on("cancel", lambda: dialog.close() if not busy else None)
    dialog.on("hide", dialog.delete)
    dialog.open()
