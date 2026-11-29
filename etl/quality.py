"""Business validation and exact conversion of raw source values."""

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, getcontext
import json

getcontext().prec = 50

MESSAGES = {
    "FRACTIONAL_PIECES":"Дробное количество штучного товара",
    "MISSING_OR_INVALID_PRICE":"Для закупки или продажи отсутствует допустимая положительная цена",
    "UNEXPECTED_PRICE":"Цена указана у перемещения или корректировки",
    "LINE_MOVEMENT_QUANTITY_MISMATCH":"Количество строки не совпадает с суммой её движений",
    "DOCUMENT_MOVEMENT_TYPE_MISMATCH":"Тип движения не соответствует типу документа",
    "INVALID_QUANTITY":"Количество движения не является положительным Decimal(14,3)",
    "INVALID_LINE_QUANTITY":"Количество строки не является положительным Decimal(14,3)",
    "INVALID_ROUTE":"Маршрут не соответствует типу движения",
    "INVALID_DATE":"Дата отсутствует, некорректна или выходит за поддерживаемый диапазон",
    "DATE_AFTER_AS_OF":"Движение находится после выбранной даты среза",
    "IMPLAUSIBLE_FUTURE_DATE":"Время движения более чем на сутки опережает снимок источника",
    "UNKNOWN_DOCUMENT":"Не найден документ движения",
    "UNKNOWN_DOCUMENT_LINE":"Не найдена строка документа движения",
    "INVALID_PRODUCT":"Товар отсутствует или не прошёл проверку справочника",
    "INVALID_SUPPLIER":"Поставщик отсутствует или не прошёл проверку справочника",
    "UNKNOWN_FROM_LOCATION":"Не определено место или склад отправления",
    "UNKNOWN_TO_LOCATION":"Не определено место или склад назначения",
    "DOCUMENT_NOT_POSTED":"Документ не проведён",
    "MISSING_ADJUSTMENT_REASON":"Не указана причина корректировки",
    "UNEXPECTED_SUPPLIER":"Поставщик указан у документа, не являющегося закупкой",
    "IMMUTABLE_SKU_CHANGED":"Изменён SKU существующего товара",
    "IMMUTABLE_UNIT_CHANGED":"Изменена единица учёта существующего товара",
    "MOVEMENT_TIME_CHANGED":"Изменено время существующего движения",
    "DUPLICATE_BUSINESS_KEY":"Неоднозначный бизнес-ключ справочника",
    "UNKNOWN_CATEGORY":"Категория отсутствует или не имеет названия",
    "INVALID_UNIT":"Неизвестная единица учёта",
    "INVALID_ACTIVE_FLAG":"Признак активности должен быть логическим значением",
    "MISSING_NAME":"Отсутствует наименование",
    "MISSING_SKU":"Отсутствует SKU",
    "MISSING_WAREHOUSE_CODE":"Отсутствует код склада",
    "INVALID_IDENTIFIER":"Некорректный идентификатор справочника",
    "INVALID_MOVEMENT_ID":"Некорректный идентификатор движения",
    "INVALID_BALANCE_REFERENCE":"Некорректный контрольный остаток или его ссылки",
}


def number(value, scale, *, zero=False):
    try:
        result = Decimal(str(value))
        if not result.is_finite() or result < 0 or (not zero and result == 0):
            return None
        if result >= Decimal(10) ** (14-scale) or result != result.quantize(Decimal(1).scaleb(-scale)):
            return None
        return result
    except (InvalidOperation, ValueError, TypeError):
        return None


def key(value):
    return value if type(value) is int and 0 < value < 2**64 else None


def text(value):
    return value.strip() if isinstance(value, str) else ""


def instant(value):
    try:
        result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        result = result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result.astimezone(timezone.utc)
        return result if 1970 <= result.year <= 2148 else None
    except (ValueError, TypeError):
        return None


def stamp(value):
    return value.strftime("%Y-%m-%d %H:%M:%S.%f") if value else None


def references(db):
    result = {}
    for kind in ("product_category", "product", "supplier", "warehouse", "storage_location"):
        result[kind] = {int(row[0]): json.loads(row[1]) for row in db.execute(
            "SELECT source_id,payload FROM raw WHERE source_table=?", (kind,))}
    return result


def dimension_errors(kind, row, refs):
    errors = []
    id_field = {"product": "product_id", "supplier": "supplier_id", "warehouse": "warehouse_id"}[kind]
    if not key(row.get(id_field)):
        errors.append("INVALID_IDENTIFIER")
    if not text(row.get("name")):
        errors.append("MISSING_NAME")
    if type(row.get("is_active")) is not bool:
        errors.append("INVALID_ACTIVE_FLAG")
    if kind == "product":
        if not text(row.get("sku")):
            errors.append("MISSING_SKU")
        if row.get("unit_of_measure") not in ("pcs", "kg", "l"):
            errors.append("INVALID_UNIT")
        category = refs["product_category"].get(row.get("category_id"))
        if not category or not text(category.get("name")):
            errors.append("UNKNOWN_CATEGORY")
    elif kind == "warehouse" and not text(row.get("code")):
        errors.append("MISSING_WAREHOUSE_CODE")
    return errors


def validate_movement(m, line, document, refs, invalid, total, old):
    errors = []
    pid = line.get("product_id") if line else None
    product = refs["product"].get(pid)
    qty = number(m.get("quantity"), 3)
    line_qty = number(line.get("quantity"), 3) if line else None
    when = instant(m.get("occurred_at"))
    kind = m.get("movement_type")
    source = m.get("from_location_id")
    target = m.get("to_location_id")
    if not key(m.get("movement_id")):
        errors.append("INVALID_MOVEMENT_ID")
    if not line:
        errors.append("UNKNOWN_DOCUMENT_LINE")
    if not document:
        errors.append("UNKNOWN_DOCUMENT")
    if not product or pid in invalid["product"]:
        errors.append("INVALID_PRODUCT")
    if qty is None:
        errors.append("INVALID_QUANTITY")
    if line_qty is None:
        errors.append("INVALID_LINE_QUANTITY")
    if product and product.get("unit_of_measure") == "pcs":
        if (qty is not None and qty != qty.to_integral_value()) or (
                line_qty is not None and line_qty != line_qty.to_integral_value()):
            errors.append("FRACTIONAL_PIECES")
    if line_qty is not None and (total is None or total == "INVALID" or Decimal(total) != line_qty):
        errors.append("LINE_MOVEMENT_QUANTITY_MISMATCH")
    if when is None or (document and instant(document.get("occurred_at")) is None):
        errors.append("INVALID_DATE")
    if old and when and stamp(when) != stamp(instant(old["occurred_at"])):
        errors.append("MOVEMENT_TIME_CHANGED")
    from_wh = to_wh = None
    for label, location_id in (("FROM", source), ("TO", target)):
        if location_id is None:
            continue
        location = refs["storage_location"].get(location_id)
        wh = location.get("warehouse_id") if location else None
        if not key(location_id) or location is None or wh not in refs["warehouse"] or wh in invalid["warehouse"]:
            errors.append("UNKNOWN_" + label + "_LOCATION")
        elif label == "FROM":
            from_wh = wh
        else:
            to_wh = wh
    route_ok = ((kind in ("RECEIPT", "ADJUSTMENT_IN") and source is None and target is not None)
                or (kind in ("SHIPMENT", "ADJUSTMENT_OUT") and source is not None and target is None)
                or (kind == "TRANSFER" and source is not None and target is not None and source != target))
    if not route_ok:
        errors.append("INVALID_ROUTE")
    price = number(line.get("unit_price"), 2) if line and line.get("unit_price") is not None else None
    supplier_id = document.get("supplier_id") if document else None
    if document:
        doc_kind = document.get("document_type")
        consistent = (kind in ("ADJUSTMENT_IN", "ADJUSTMENT_OUT") if doc_kind == "ADJUSTMENT" else kind == doc_kind)
        if not consistent:
            errors.append("DOCUMENT_MOVEMENT_TYPE_MISMATCH")
        if document.get("status") not in ("POSTED", "REVERSED"):
            errors.append("DOCUMENT_NOT_POSTED")
        if doc_kind == "ADJUSTMENT" and not text(document.get("reason")):
            errors.append("MISSING_ADJUSTMENT_REASON")
        if doc_kind in ("RECEIPT", "SHIPMENT"):
            if price is None:
                errors.append("MISSING_OR_INVALID_PRICE")
        elif line and line.get("unit_price") is not None:
            errors.append("UNEXPECTED_PRICE")
        if doc_kind == "RECEIPT":
            if supplier_id not in refs["supplier"] or supplier_id in invalid["supplier"]:
                errors.append("INVALID_SUPPLIER")
        elif supplier_id is not None:
            errors.append("UNEXPECTED_SUPPLIER")
    delta_known = (qty is not None and product is not None and route_ok
                   and (source is None or from_wh is not None) and (target is None or to_wh is not None))
    return sorted(set(errors)), dict(product_id=pid if key(pid) else None, quantity=qty,
        occurred_at=stamp(when), from_warehouse_id=from_wh, to_warehouse_id=to_wh,
        unit_price=price, supplier_id=supplier_id, delta_known=delta_known)
