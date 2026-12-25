"""Optional technical specifications, separate from the public shift directory."""

import re
from datetime import date
from decimal import Decimal

MAX_CUSTOM = 50
PASSPORT_LABEL = "VIN / заводской номер"
GROUPS = {
    "Основные данные": (
        ("year", "Год выпуска", ""),
        ("maker", "Изготовитель", ""),
        ("color", "Цвет", ""),
        ("chassis", "Ходовая часть / колёсная формула", ""),
    ),
    "Габариты": (
        ("length_mm", "Длина", "мм"),
        ("width_mm", "Ширина", "мм"),
        ("height_mm", "Высота", "мм"),
        ("wheelbase_mm", "Колёсная база", "мм"),
        ("clearance_mm", "Дорожный просвет", "мм"),
    ),
    "Масса и нагрузка": (
        ("unladen_kg", "Масса без нагрузки", "кг"),
        ("maximum_kg", "Разрешённая максимальная масса", "кг"),
        ("operating_kg", "Эксплуатационная масса", "кг"),
        ("payload_kg", "Грузоподъёмность", "кг"),
    ),
    "Двигатель и топливо": (
        ("engine", "Модель двигателя", ""),
        ("fuel", "Вид топлива", ""),
        ("power_kw", "Мощность двигателя", "кВт"),
        ("power_hp", "Мощность", "л. с."),
        ("displacement_l", "Рабочий объём двигателя", "л"),
        ("tank_l", "Объём топливного бака", "л"),
    ),
    "Рабочее оборудование": (
        ("bucket_m3", "Объём ковша", "м³"),
        ("body_m3", "Объём кузова", "м³"),
        ("blade_mm", "Ширина отвала", "мм"),
        ("depth_m", "Глубина копания", "м"),
        ("reach_m", "Вылет стрелы", "м"),
        ("lift_m", "Высота подъёма", "м"),
    ),
}
FIELDS = {key: (label, unit) for group in GROUPS.values() for key, label, unit in group}


def _text(value, label, limit):
    if value is None:
        return ""
    if not isinstance(value, (str, int, float, Decimal)) or isinstance(value, bool):
        raise ValueError(f"{label}: недопустимое значение.")
    value = " ".join(str(value).split())
    if len(value) > limit:
        raise ValueError(f"{label}: не более {limit} символов.")
    return value


def _key(label):
    return label.casefold().replace("ё", "е")


def normalize(data):
    if not isinstance(data, dict) or data.keys() - FIELDS.keys() - {"custom"}:
        raise ValueError("Проверьте перечень характеристик.")
    result = {}
    for key, (label, unit) in FIELDS.items():
        value = _text(data.get(key), label, 120)
        if not value:
            continue
        if key == "year":
            if not re.fullmatch(r"[0-9]{4}", value) or not 1800 <= int(value) <= date.today().year + 1:
                raise ValueError("Проверьте год выпуска.")
        elif unit:
            value = value.replace(",", ".")
            if not re.fullmatch(r"(?:[0-9]{1,10}|[0-9]{1,3}(?: [0-9]{3}){1,3})(?:\.[0-9]{1,4})?", value):
                raise ValueError(f"{label}: укажите число в {unit}, до четырёх знаков после запятой.")
            number = Decimal(value.replace(" ", ""))
            if number <= 0:
                raise ValueError(f"{label}: укажите число больше нуля или оставьте поле пустым.")
            value = format(number.normalize(), "f")
        result[key] = value
    if "maximum_kg" in result and "unladen_kg" in result and Decimal(result["maximum_kg"]) < Decimal(result["unladen_kg"]):
        raise ValueError("Разрешённая максимальная масса меньше массы без нагрузки.")

    custom = data.get("custom", [])
    if not isinstance(custom, list) or len(custom) > MAX_CUSTOM:
        raise ValueError(f"Допускается до {MAX_CUSTOM} своих характеристик.")
    used = {_key(label) for label, _ in FIELDS.values()} | {_key(PASSPORT_LABEL)}
    for index, row in enumerate(custom, 1):
        label = f"Своя характеристика №{index}"
        if not isinstance(row, dict) or row.keys() - {"name", "value", "unit"}:
            raise ValueError(f"{label}: проверьте строку.")
        name = _text(row.get("name"), label, 80)
        value = _text(row.get("value"), label, 200)
        unit = _text(row.get("unit"), label, 24)
        if not (name or value or unit):
            continue
        if not name or not value:
            raise ValueError(f"{label}: заполните название и значение.")
        if _key(name) in used:
            raise ValueError(f"Характеристика «{name}» уже есть в карточке.")
        used.add(_key(name))
        result.setdefault("custom", []).append(dict(name=name, value=value, unit=unit))
    return result
