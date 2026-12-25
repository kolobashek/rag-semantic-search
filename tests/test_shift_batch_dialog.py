import asyncio
from types import SimpleNamespace

import pytest

from rag_catalog.ui.shift_batch_dialog import _affected, _options, show_batch_edit


def test_batch_choices_are_scoped_and_exclude_incomplete_machinery():
    valid = dict(kind="equipment", organization_id="north", name="Самосвал", equipment_category="truck",
                 licence_kind="road", licence_mark="C")
    choices = _options("north", [
        valid, dict(valid, name="Самосвал 2", working_name="Запасной"), dict(valid, name="Без допуска", licence_mark=""),
        dict(valid, name="Архив", archived=1), dict(valid, name="Чужой", organization_id="south"),
        dict(kind="partner", name="Заказчик", organization_id="north"),
        dict(kind="organization", name="Север", organization_id="north"),
    ], {"one": "Иванов И.", "two": "Иванов И."})
    assert choices["equipment"] == {"Самосвал": "Самосвал", "Самосвал 2": "Запасной · Самосвал 2"}
    assert choices["partner"] == {"Заказчик": "Заказчик"}
    assert "organization" not in choices
    assert len(set(choices["employee"].values())) == 2


def test_batch_preview_counts_each_changed_shift_once():
    rows = [dict(employee="a", partner="Первый"), dict(employee="b", partner="Второй")]
    assert _affected(rows, {}) == []
    assert _affected(rows, dict(employee="a", partner="Первый")) == [rows[1]]
    assert _affected(rows, dict(employee="a", partner="Второй")) == rows


@pytest.mark.parametrize("ids", [[], [1, 1], list(range(51)), [1, 2]])
def test_batch_dialog_rejects_empty_duplicate_large_and_mixed_scopes(ids):
    errors = []
    rows = [dict(id=i, organization_id=str(i)) for i in ids]
    asyncio.run(show_batch_edit(SimpleNamespace(), None, rows, None, errors.append))
    assert len(errors) == 1 and isinstance(errors[0], ValueError)
