"""Bind a supplier's crew to specific issuer, machine and named waybill driver."""

from datetime import datetime, timezone

from . import shift_equipment


def migrate(conn):
    if "provider_id" not in {r[1] for r in conn.execute("PRAGMA table_info(shift_crew_rentals)")}:
        conn.execute("ALTER TABLE shift_crew_rentals ADD COLUMN provider_id INTEGER REFERENCES shift_references(id)")


def active(conn, org, company, day, equipment=""):
    """Legacy individual agreements have no provider; bulk agreements require its dated roster."""
    result = {}
    requested = equipment.strip().casefold()
    current = shift_equipment.current_key(conn, org, requested) if requested else ""
    for machine, employee, key in conn.execute("""
        SELECT e.name_key,l.employee,l.id FROM shift_crew_rentals l
        JOIN shift_references e ON e.id=l.equipment_id
        JOIN shift_references c ON c.id=l.company_id
        WHERE e.kind='equipment' AND e.organization_id=? AND e.archived=0
          AND (?='' OR e.name_key=?) AND c.kind='organization' AND c.organization_id=?
          AND c.name_key=? AND c.archived=0 AND l.closed_at=''
          AND (l.provider_id IS NULL OR EXISTS(
              SELECT 1 FROM shift_employment_periods p JOIN shift_references r ON r.id=p.employer_id
              WHERE r.id=l.provider_id AND r.kind='organization' AND r.organization_id=e.organization_id
              AND r.archived=0 AND p.employee=l.employee AND p.hired_on<=?
              AND (p.dismissed_on='' OR p.dismissed_on>=?)))""",
            (org, equipment, current, org, company.strip().casefold(), day, day)):
        result.setdefault(requested or machine, {})[employee] = key
    if not equipment and result:
        for alias, current in conn.execute("""SELECT h.name_key,r.name_key FROM shift_equipment_names h
            JOIN shift_references r ON r.id=h.equipment_id WHERE h.organization_id=?""", (org,)):
            if current in result:
                result[alias] = result[current]
    return result


def inspect_row(conn, row, check_assignment):
    """Only waybill identities participate; no changes to the payroll employee."""
    org, machine, issuer = row["organization_id"], row["equipment"], row["organization"]
    employee = row["assigned_employee"] or row["employee"]
    day = row["work_date"]
    if row["entry_type"] != "vehicle" or row["status"] != "draft" or row["deleted"]:
        raise ValueError("Выберите черновики с техникой")
    if row["assigned_equipment"] and row["assigned_equipment"] != machine:
        raise ValueError("Для заказчика указана другая машина. Сверьте технику в карточке смены")
    if not employee or employee.startswith("unresolved:"):
        raise ValueError("Не определён водитель для путевого листа")
    keys = dict(conn.execute("""SELECT kind,id FROM shift_references WHERE organization_id=? AND archived=0
        AND ((kind='equipment' AND name_key=?) OR (kind='organization' AND name_key=?))""",
                             (org, shift_equipment.current_key(conn, org, machine.casefold()), issuer.casefold())))
    if len(keys) != 2:
        raise ValueError("Проверьте технику и организацию путевого в справочниках")
    providers = dict(conn.execute("""SELECT r.id,r.name FROM shift_employment_periods p
        JOIN shift_references r ON r.id=p.employer_id WHERE r.kind='organization' AND r.organization_id=?
        AND r.archived=0 AND p.employee=? AND p.hired_on<=? AND (p.dismissed_on='' OR p.dismissed_on>=?)""",
                                  (org, employee, day, day)))
    if keys["organization"] in providers:
        raise ValueError("Водитель уже оформлен у организации путевого листа на дату смены")
    if not providers:
        raise ValueError("Не указан работодатель водителя на дату смены. Проверьте периоды работы")
    issues = []
    if row["employee"].startswith("unresolved:"):
        issues.append("Не определён фактический исполнитель")
    try:
        check_assignment(conn, org, employee, machine.casefold(), day, True)
    except ValueError as exc:
        issues.append(str(exc))
    return dict(id=row["id"], revision=row["revision"], day=day, employee=employee,
                driver=row["assigned_employee_name"] or row["employee_name"], organization=issuer,
                equipment=machine, equipment_id=keys["equipment"], company_id=keys["organization"],
                providers=providers, issues=issues, current=row["crew_rental_id"])


def bind(conn, org, entries, provider_id, actor, record_event):
    """Caller owns the write transaction, access checks and revision-checked preview."""
    now = datetime.now(timezone.utc).isoformat()
    created, changed = set(), []
    for item in entries:
        if type(provider_id) is not int or provider_id not in item["providers"]:
            raise ValueError(f'Смена №{item["id"]}: выберите работодателя водителя на дату работы')
        equipment = item["equipment_id"]
        key = (equipment, item["company_id"], item["employee"])
        link = conn.execute("""SELECT id,provider_id FROM shift_crew_rentals
            WHERE equipment_id=? AND company_id=? AND employee=? AND closed_at=''""", key).fetchone()
        if link:
            if link[1] is not None and link[1] != provider_id:
                raise ValueError(f'Смена №{item["id"]}: у этой привязки другой арендодатель')
            rental_id = link[0]
        else:
            rental_id = conn.execute("""INSERT INTO shift_crew_rentals(
                equipment_id,company_id,employee,provider_id,created_by,created_at) VALUES(?,?,?,?,?,?)""",
                (*key, provider_id, actor["username"], now)).lastrowid
            created.add(equipment)
        if item["current"] == rental_id:
            continue
        changed_row = conn.execute("""UPDATE shifts SET crew_rental_id=?,revision=revision+1,updated_at=?
              WHERE id=? AND organization_id=? AND revision=? AND deleted=0 AND status='draft'
              AND crew_rental_id IS ?""",
              (rental_id, now, item["id"], org, item["revision"], item["current"]))
        if changed_row.rowcount != 1:
            raise ValueError(f'Смена №{item["id"]} изменилась. Обновите журнал.')
        record_event(conn, item["id"], actor, "edit",
                     f'Аренда с экипажем: {item["providers"][provider_id]} → {item["organization"]}')
        changed.append(item["id"])
    # An already open equipment editor must not overwrite newly added drivers.
    for equipment in created:
        conn.execute("UPDATE shift_references SET revision=revision+1 WHERE id=? AND organization_id=?", (equipment, org))
    return dict(changed=changed, machines=len(created),
                review=sum(bool(item["issues"]) for item in entries))
