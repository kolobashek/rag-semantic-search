"""Application capabilities; legacy role remains a compatibility projection."""

import json

ROLE_LABELS = {"user": "Пользователь облака", "driver": "Водитель", "dispatcher": "Диспетчер",
               "fleet": "Оформление техники", "admin": "Администратор"}
DEFAULT_EMPLOYEE_ROLE = "driver"


def manages_employees(user):
    if not user:
        return False
    return bool(user.get("is_platform_admin") or any(
        "admin" in roles for roles in user.get("organization_roles", {}).values()
    ))


def normalize_roles(roles):
    if not isinstance(roles, (list, tuple, set)) or not roles or any(r not in ROLE_LABELS for r in roles):
        raise ValueError("Выберите хотя бы одну допустимую роль")
    return sorted(set(roles))


def user_roles(user):
    if not user:
        return set()
    if "roles" in user:
        values = user["roles"]
    elif user.get("roles_json"):
        try:
            values = json.loads(user["roles_json"])
        except (TypeError, ValueError):
            return set()
    else:
        values = [user.get("role")]
    if not isinstance(values, (list, tuple, set)):
        return set()
    return {r for r in values if isinstance(r, str) and r in ROLE_LABELS}


def primary_role(roles):
    return next(role for role in ("admin", "user", "dispatcher", "driver", "fleet") if role in roles)


def can_manage_shifts(user):
    return bool(user_roles(user) & {"admin", "dispatcher"}) or manages_employees(user)


def can_use_shifts(user):
    return bool(user_roles(user) & {"admin", "dispatcher", "driver"}) or manages_employees(user)


def can_use_catalog(user):
    return bool(user_roles(user) & {"admin", "user"})


def can_use_payroll(user, organization_id=None):
    if not user or user.get("status") != "active" or user.get("must_change_password"):
        return False
    if user.get("is_payroll_owner") or (user.get("is_payroll_admin") and user.get("is_platform_admin")):
        return True
    memberships = user.get("organization_roles", {})
    return any("dispatcher" in memberships.get(org, ()) for org in user.get("payroll_scopes", ())
               if organization_id is None or org == organization_id)


def can_open_screen(user, screen):
    if screen == "fleet":
        return bool(user and (manages_employees(user) or any(
            set(roles) & {"fleet", "dispatcher"} for roles in user.get("organization_roles", {}).values()
        )))
    if screen == "shifts":
        return can_use_shifts(user)
    if screen == "payroll":
        return can_use_payroll(user)
    if screen in {"jobs", "index", "stats"}:
        return "admin" in user_roles(user)
    return can_use_catalog(user)
