"""Validate a captured package and persist an immutable load plan before DWH writes."""

from collections import Counter, defaultdict
from datetime import timedelta
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
import logging
import sqlite3
from tempfile import TemporaryDirectory

from quality import MESSAGES, dimension_errors, instant, key, number, references, stamp, text, validate_movement
from storage import Digest, MODULUS, encode
from runlog import read_input, rejected_rows, checkpoint

LOG = logging.getLogger("warehouse_transform")
TARGETS = ("dim_product", "dim_supplier", "dim_warehouse", "fact_movement", "source_balances", "quarantine")


def hash_row(key_value, payload):
    return int.from_bytes(hashlib.sha256((str(key_value) + "\0" + payload).encode()).digest(), "big")


class Writer:
    def __init__(self, ch, batch):
        self.ch, self.batch = ch, batch
        self.buffers = defaultdict(list)
        self.stats = {name: {"rows": 0, "checksum": 0} for name in TARGETS}

    def add(self, target, source_key, value):
        payload = encode(value)
        stats = self.stats[target]
        stats["rows"] += 1
        stats["checksum"] = (stats["checksum"] + hash_row(source_key, payload)) % MODULUS
        self.buffers[target].append(dict(batch_id=self.batch, target_table=target,
                                         source_key=str(source_key), payload=payload))
        if len(self.buffers[target]) >= 5000:
            self.flush(target)

    def flush(self, target):
        self.ch.insert(f"{self.ch.etl}.prepared_rows", self.buffers[target])
        self.buffers[target].clear()

    def finish(self):
        for target in TARGETS:
            self.flush(target)
        return {name: {"rows": stats["rows"], "checksum": f"{stats['checksum']:064x}"}
                for name, stats in self.stats.items()}


class DecimalSum:
    def __init__(self):
        self.total = Decimal(0)
        self.valid = True

    def step(self, value):
        parsed = number(value, 3)
        if parsed is None:
            self.valid = False
        else:
            self.total += parsed

    def finalize(self):
        return str(self.total) if self.valid else "INVALID"


def cache_source(ch, state, db):
    db.execute("PRAGMA journal_mode=OFF")
    db.execute("PRAGMA synchronous=OFF")
    db.execute("PRAGMA cache_size=-32000")
    db.execute("CREATE TABLE raw(source_table TEXT,source_id TEXT,payload TEXT,PRIMARY KEY(source_table,source_id)) WITHOUT ROWID")
    expected = json.loads(state["manifest"])
    digests = {name: Digest() for name in expected}
    buf = []
    read = 0
    for row in ch.source_rows(state["batch_id"]):
        digests[row["source_table"]].add(row)
        buf.append((row["source_table"], row["source_id"], row["payload"]))
        read += 1
        read_input(state["batch_id"],read)
        if len(buf) >= 5000:
            db.executemany("INSERT INTO raw VALUES(?,?,?)", buf)
            buf.clear()
        if read % 250000 == 0:
            LOG.info("source_integrity checked_rows=%s", read)
    db.executemany("INSERT INTO raw VALUES(?,?,?)", buf)
    if {name: digest.result() for name, digest in digests.items()} != expected:
        raise RuntimeError("Raw package does not match its captured manifest")
    LOG.info("source_integrity checked_rows=%s verified=true",read)
    checkpoint()
    db.create_aggregate("decimal_sum", 1, DecimalSum)
    db.execute("""CREATE TABLE totals AS SELECT json_extract(payload,'$.document_id') AS doc,
        json_extract(payload,'$.line_number') AS line,decimal_sum(json_extract(payload,'$.quantity')) AS total
        FROM raw WHERE source_table='stock_movement' GROUP BY doc,line""")
    db.execute("CREATE UNIQUE INDEX totals_key ON totals(doc,line)")
    db.execute("CREATE TABLE old_facts(id TEXT PRIMARY KEY,payload TEXT) WITHOUT ROWID")


def old_facts(ch, ids):
    if not ids:
        return []
    values = ",".join(str(int(value)) for value in ids)
    return ch.query(f"SELECT * FROM {ch.dwh}.fact_movement WHERE movement_id IN ({values}) "
                    "ORDER BY batch_id DESC LIMIT 1 BY movement_id")


def capture_old_facts(ch, db):
    if int(ch.query(f"SELECT count() AS n FROM {ch.dwh}.fact_movement")[0]["n"]) == 0:
        return
    cur = db.execute("SELECT source_id FROM raw WHERE source_table='stock_movement'")
    while values := cur.fetchmany(5000):
        ids = [int(row[0]) for row in values if row[0].isdigit()]
        rows = old_facts(ch, ids)
        db.executemany("INSERT INTO old_facts VALUES(?,?)", [(str(row["movement_id"]), encode(row)) for row in rows])


def quarantine(writer, state, entity, source_id, errors, raw, values=None):
    values = values or {}
    record = dict(batch_id=state["batch_id"], entity_type=entity, source_id=str(source_id),
        error_codes=sorted(set(errors)), error_details="; ".join(MESSAGES.get(code,code) for code in sorted(set(errors))),
        raw_payload=encode(raw), detected_at=stamp(instant(state["upper_bound"])),
        movement_id=key(raw.get("movement", {}).get("movement_id")) or 0,
        occurred_at=values.get("occurred_at"), product_id=values.get("product_id"),
        from_warehouse_id=values.get("from_warehouse_id"), to_warehouse_id=values.get("to_warehouse_id"),
        quantity=values.get("quantity"), delta_known=values.get("delta_known", False))
    writer.add("quarantine", f"{entity}:{source_id}", record)


def dimensions(ch, state, refs, writer):
    batch = state["batch_id"]
    observed = stamp(instant(state["upper_bound"]))
    existing = {
        "product": ch.query(f"SELECT * FROM {ch.dwh}.v_product_versions"),
        "supplier": ch.query(f"SELECT * FROM {ch.dwh}.v_supplier_versions"),
        "warehouse": ch.query(f"SELECT * FROM {ch.dwh}.v_warehouse_current"),
    }
    invalid = {kind: set() for kind in existing}
    current = {}
    versions = {}
    next_keys = {}
    for kind, rows in existing.items():
        id_name = kind + "_id"
        current[kind] = {int(row[id_name]): row for row in rows if kind == "warehouse" or row["observed_to"] is None}
        if kind != "warehouse":
            versions[kind] = {int(row[kind + "_key"]): row for row in rows}
            next_keys[kind] = max(versions[kind], default=0)
    for kind in existing:
        business = defaultdict(list)
        field = "sku" if kind == "product" else "code"
        for entity_id, row in refs[kind].items():
            if text(row.get(field)):
                business[text(row[field])].append(entity_id)
        duplicate = {i for ids in business.values() if len(ids)>1 for i in ids}
        for entity_id, row in sorted(refs[kind].items()):
            errors = dimension_errors(kind, row, refs)
            if entity_id in duplicate:
                errors.append("DUPLICATE_BUSINESS_KEY")
            old = current[kind].get(entity_id)
            if kind == "product" and old:
                if text(row.get("sku")) != old["sku"]:
                    errors.append("IMMUTABLE_SKU_CHANGED")
                if row.get("unit_of_measure") != old["unit_of_measure"]:
                    errors.append("IMMUTABLE_UNIT_CHANGED")
            if errors:
                invalid[kind].add(entity_id)
                quarantine(writer, state, kind, entity_id, errors, {kind: row,"previous_dwh":old,
                    "category":refs["product_category"].get(row.get("category_id")) if kind=="product" else None})
                continue
            if kind == "product":
                attrs = dict(product_id=entity_id, sku=text(row["sku"]), name=text(row["name"]),
                    category_name=text(refs["product_category"][row["category_id"]]["name"]),
                    unit_of_measure=row["unit_of_measure"], is_active=row["is_active"])
            else:
                attrs = {kind+"_id":entity_id,"code":text(row.get("code")) or None,
                         "name":text(row["name"]),"is_active":row["is_active"]}
            if old and all(old[name] == value for name,value in attrs.items()):
                continue
            if kind == "warehouse":
                value = dict(attrs,batch_id=batch)
            else:
                if old:
                    if instant(old["observed_from"]) >= instant(observed):
                        raise RuntimeError("SCD observation times must strictly increase")
                    closed = dict(old,observed_to=observed,batch_id=batch)
                    writer.add("dim_"+kind,old[kind+"_key"],closed)
                next_keys[kind] += 1
                if next_keys[kind] >= 2**64:
                    raise RuntimeError("Dimension key space exhausted")
                value = dict(attrs,**{kind+"_key":next_keys[kind]},observed_from=observed,
                             observed_to=None,batch_id=batch)
                versions[kind][next_keys[kind]] = value
            current[kind][entity_id] = value
            writer.add("dim_"+kind,value.get(kind+"_key",entity_id),value)
    return current, versions, invalid


def totals(ch):
    rows = ch.query(f"""SELECT movement_type,p.unit_of_measure AS unit,count() AS n,
        toString(sum(f.quantity)) AS quantity,
        toString(sum(round(toDecimal128(f.quantity,3)*toDecimal128(ifNull(f.unit_price,0),2),2))) AS amount,
        toString(sum(toDecimal128(f.quantity,3)*toDecimal128(ifNull(f.unit_price,0),2))) AS exact
        FROM {ch.dwh}.v_movement_current f
        INNER JOIN {ch.dwh}.v_product_versions p USING(product_key)
        GROUP BY movement_type,unit""")
    return {row["movement_type"]+":"+row["unit"]:{"n":int(row["n"]),"quantity":Decimal(row["quantity"]),
            "amount":Decimal(row["amount"]),"exact":Decimal(row["exact"])} for row in rows}


def shift(stats, fact, unit, sign):
    name = fact["movement_type"]+":"+unit
    item = stats.setdefault(name,dict(n=0,quantity=Decimal(0),amount=Decimal(0),exact=Decimal(0)))
    qty = Decimal(str(fact["quantity"]))
    amount = qty*Decimal(str(fact["unit_price"])) if fact["unit_price"] is not None else Decimal(0)
    item["n"] += sign
    item["quantity"] += sign*qty
    item["amount"] += sign*amount.quantize(Decimal("0.01"),rounding=ROUND_HALF_UP)
    item["exact"] += sign*amount


def prepare(ch, state, as_of):
    writer = Writer(ch,state["batch_id"])
    with TemporaryDirectory(prefix="warehouse-prepare-") as directory:
        with sqlite3.connect(directory+"/work.sqlite") as db:
            cache_source(ch,state,db)
            refs = references(db)
            current, versions, invalid = dimensions(ch,state,refs,writer)
            capture_old_facts(ch,db)
            expected = totals(ch)
            counters = Counter()
            query = """SELECT m.source_id,m.payload,l.payload,d.payload,t.total,o.payload
                FROM raw m
                LEFT JOIN raw l ON l.source_table='stock_document_line'
                  AND l.source_id=CAST(json_extract(m.payload,'$.document_id') AS TEXT)||':'||CAST(json_extract(m.payload,'$.line_number') AS TEXT)
                LEFT JOIN raw d ON d.source_table='stock_document'
                  AND d.source_id=CAST(json_extract(m.payload,'$.document_id') AS TEXT)
                LEFT JOIN totals t ON t.doc=json_extract(m.payload,'$.document_id') AND t.line=json_extract(m.payload,'$.line_number')
                LEFT JOIN old_facts o ON o.id=m.source_id
                WHERE m.source_table='stock_movement'"""
            for source_id,mp,lp,dp,total,op in db.execute(query):
                counters["checked"] += 1
                m=json.loads(mp);line=json.loads(lp) if lp else None;doc=json.loads(dp) if dp else None
                old=json.loads(op) if op else None
                errors, values=validate_movement(m,line,doc,refs,invalid,total,old)
                when=instant(values["occurred_at"])
                if when and when > instant(state["upper_bound"])+timedelta(days=1):
                    errors.append("IMPLAUSIBLE_FUTURE_DATE")
                if when and when.date()>as_of:
                    errors.append("DATE_AFTER_AS_OF")
                if errors:
                    raw=dict(movement=m,line=line,document=doc,
                             product=refs["product"].get(values["product_id"]),
                             supplier=refs["supplier"].get(values["supplier_id"]),
                             from_location=refs["storage_location"].get(m.get("from_location_id")),
                             to_location=refs["storage_location"].get(m.get("to_location_id")))
                    quarantine(writer,state,"movement",source_id,errors,raw,values)
                    counters["rejected"] += 1
                    rejected_rows(state["batch_id"],counters["rejected"])
                    progress(counters)
                    if old and not old["is_deleted"]:
                        tombstone=dict(old,batch_id=state["batch_id"],is_deleted=1)
                        writer.add("fact_movement",source_id,tombstone)
                        shift(expected,old,versions["product"][old["product_key"]]["unit_of_measure"],-1)
                        counters["tombstones"] += 1
                    continue
                pid=values["product_id"]
                product=current["product"][pid]
                product_key=product["product_key"]
                if old and versions["product"][old["product_key"]]["product_id"] == pid:
                    product_key=old["product_key"]
                supplier_key=None
                if values["supplier_id"] is not None:
                    supplier_key=current["supplier"][values["supplier_id"]]["supplier_key"]
                    if old and old["supplier_key"] is not None and versions["supplier"][old["supplier_key"]]["supplier_id"] == values["supplier_id"]:
                        supplier_key=old["supplier_key"]
                fact=dict(movement_id=m["movement_id"],occurred_at=values["occurred_at"],
                    product_key=product_key,movement_type=m["movement_type"],
                    from_warehouse_id=values["from_warehouse_id"],to_warehouse_id=values["to_warehouse_id"],
                    supplier_key=supplier_key,quantity=values["quantity"],unit_price=values["unit_price"],
                    batch_id=state["batch_id"],is_deleted=0)
                counters["accepted"] += 1
                progress(counters)
                comparable=lambda r:{name:(stamp(instant(value)) if name=="occurred_at" else
                    Decimal(str(value)) if name in ("quantity","unit_price") and value is not None else value)
                    for name,value in r.items() if name!="batch_id"}
                if old and comparable(old)==comparable(fact):
                    continue
                if old and not old["is_deleted"]:
                    shift(expected,old,versions["product"][old["product_key"]]["unit_of_measure"],-1)
                shift(expected,fact,product["unit_of_measure"],1)
                writer.add("fact_movement",source_id,fact)
            for source_id,payload in db.execute("SELECT source_id,payload FROM raw WHERE source_table='stock_balance'"):
                row=json.loads(payload)
                qty=number(row.get("quantity"),3,zero=True)
                loc=refs["storage_location"].get(row.get("location_id"))
                if (qty is None or not key(row.get("product_id")) or row["product_id"] not in refs["product"]
                        or not key(row.get("location_id")) or not loc or not key(loc.get("warehouse_id"))
                        or loc["warehouse_id"] not in refs["warehouse"]):
                    quarantine(writer,state,"stock_balance",source_id,["INVALID_BALANCE_REFERENCE"],{"stock_balance":row})
                    continue
                writer.add("source_balances",source_id,dict(product_id=row["product_id"],location_id=row["location_id"],
                    warehouse_id=loc["warehouse_id"],quantity=qty,batch_id=state["batch_id"]))
        manifest=writer.finish()
        checkpoint()
    return dict(prepared=manifest,counters=dict(counters),
                expected_totals={name:{key:str(value) if isinstance(value,Decimal) else value for key,value in item.items()}
                                 for name,item in expected.items() if item["n"]})


def progress(counters):
    if counters["checked"]%100000==0:
        LOG.info("validation checked=%s accepted=%s rejected=%s",counters["checked"],counters["accepted"],counters["rejected"])
