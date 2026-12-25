"""Old waybills keep their printed caption. Resolve it to the same equipment ID."""

import json
from datetime import datetime, timezone


def migrate(conn):
    conn.execute("""CREATE TABLE IF NOT EXISTS shift_equipment_names(
        id INTEGER PRIMARY KEY, equipment_id INTEGER NOT NULL REFERENCES shift_references(id),
        organization_id TEXT NOT NULL, name TEXT NOT NULL, name_key TEXT NOT NULL,
        actor TEXT NOT NULL, changed_at TEXT NOT NULL)""")
    conn.execute("""CREATE INDEX IF NOT EXISTS equipment_previous_name
                    ON shift_equipment_names(organization_id,name_key)""")
    conn.execute("""CREATE INDEX IF NOT EXISTS equipment_previous_id
                    ON shift_equipment_names(equipment_id)""")


def previous_id(conn, org, key):
    row = conn.execute("""SELECT equipment_id FROM shift_equipment_names
                          WHERE organization_id=? AND name_key=? LIMIT 1""", (org, key)).fetchone()
    return row[0] if row else None


def before_save(conn, org, name, record_id, actor):
    previous = previous_id(conn, org, name.casefold())
    if previous and previous != record_id:
        raise ValueError(f"Это название уже использовалось в карточке техники №{previous}. "
                         "Уточните модель, госномер или бортовой номер.")
    if record_id is None:
        return
    row = conn.execute("""SELECT name,name_key FROM shift_references
                         WHERE organization_id=? AND id=? AND kind='equipment'""", (org, record_id)).fetchone()
    if row and row["name"] != name:
        conn.execute("""INSERT INTO shift_equipment_names
                        (equipment_id,organization_id,name,name_key,actor,changed_at) VALUES(?,?,?,?,?,?)""",
                     (record_id, org, row["name"], row["name_key"], actor, datetime.now(timezone.utc).isoformat()))


def current_key(conn, org, key):
    row = conn.execute("""SELECT r.name_key FROM shift_equipment_names h JOIN shift_references r
                          ON r.id=h.equipment_id AND r.organization_id=h.organization_id
                          WHERE h.organization_id=? AND h.name_key=? LIMIT 1""", (org, key)).fetchone()
    return row[0] if row else key


def stable_key(conn, org, key):
    # Keep the original key for the shift uniqueness index, trash and waybill template preferences.
    row = conn.execute("""SELECT h.name_key FROM shift_equipment_names h JOIN shift_references r
                          ON r.id=h.equipment_id AND r.organization_id=h.organization_id
                          WHERE r.organization_id=? AND r.kind='equipment' AND r.name_key=?
                          ORDER BY h.id LIMIT 1""", (org, current_key(conn, org, key))).fetchone()
    return row[0] if row else key


def names_json(conn, org, name):
    """Expand only an exact caption within its own organization, never a plate alone."""
    names = {name or ""}
    if name:
        names.update(r[0] for r in conn.execute("""
            WITH machine AS (
                SELECT id FROM shift_references WHERE organization_id=? AND kind='equipment' AND name_key=?
                UNION SELECT equipment_id FROM shift_equipment_names WHERE organization_id=? AND name_key=?
            )
            SELECT name FROM shift_references WHERE id IN machine
            UNION SELECT name FROM shift_equipment_names WHERE equipment_id IN machine""",
            (org, name.casefold(), org, name.casefold())))
    return json.dumps(sorted(names), ensure_ascii=False)


def rate_scope(conn, org, equipment, workplace):
    """Validate both rate tables against the current card, including a locked historic caption."""
    for kind, value in (("equipment", equipment), ("workplace", workplace)):
        if not value:
            continue
        old_id = previous_id(conn, org, value.casefold()) if kind == "equipment" else None
        if not conn.execute("""SELECT 1 FROM shift_references WHERE organization_id=? AND kind=?
                               AND (name=? OR id=?) AND archived=0""", (org, kind, value, old_id)).fetchone():
            raise ValueError("Техника или объект отсутствуют в справочнике организации")
    return names_json(conn, org, equipment)
