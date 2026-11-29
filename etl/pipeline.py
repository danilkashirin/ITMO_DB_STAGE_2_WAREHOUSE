"""Retryable loading of prepared packages and reconciliation of DWH and marts."""

from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import logging

from prepare import TARGETS, hash_row, old_facts, prepare, totals
from runlog import CURRENT, bind_batch, clock, read_input, loaded_rows, rejected_rows, checkpoint
from storage import MODULUS, encode, literal

LOG = logging.getLogger("warehouse_pipeline")


def event(ch, state, **changes):
    state.update(changes)
    state["event_no"] += 1
    ch.insert(f"{ch.etl}.load_log", [state.copy()])


def check_plan(ch, batch, expected):
    stats = {name:{"rows":0,"checksum":0} for name in TARGETS}
    for row in ch.rows(f"SELECT target_table,source_key,payload FROM {ch.etl}.prepared_rows WHERE batch_id={batch}"):
        item=stats[row["target_table"]]
        item["rows"] += 1
        item["checksum"] = (item["checksum"]+hash_row(row["source_key"],row["payload"]))%MODULUS
    actual={name:{"rows":s["rows"],"checksum":f"{s['checksum']:064x}"} for name,s in stats.items()}
    unique=ch.query(f"SELECT count() AS n,uniqExact(tuple(target_table,source_key)) AS u "
                    f"FROM {ch.etl}.prepared_rows WHERE batch_id={batch}")[0]
    if actual!=expected or unique["n"]!=unique["u"]:
        raise RuntimeError("Prepared package count, checksum or unique keys mismatch")


def pause(ch):
    for view in ("rmv_stock_daily","rmv_turnover_daily"):
        ch.execute(f"SYSTEM STOP VIEW {ch.dwh}.{view}")


def refresh(ch,batch,as_of):
    pause(ch)
    previous=ch.query(f"SELECT * FROM {ch.etl}.refresh_context FINAL")
    if previous and (int(previous[0]["batch_id"])>batch or str(previous[0]["as_of"])>as_of):
        raise RuntimeError("Mart package and date cannot move backwards")
    ch.insert(f"{ch.etl}.refresh_context",[dict(batch_id=batch,as_of=as_of)])
    try:
        for view in ("rmv_turnover_daily","rmv_stock_daily"):
            ch.execute(f"SYSTEM START VIEW {ch.dwh}.{view}")
            ch.execute(f"SYSTEM REFRESH VIEW {ch.dwh}.{view}")
            ch.execute(f"SYSTEM WAIT VIEW {ch.dwh}.{view}")
            state=ch.query(f"SELECT status,exception,last_success_time FROM system.view_refreshes "
                           f"WHERE database={literal(ch.dwh)} AND view={literal(view)}")[0]
            if state["exception"] or state["last_success_time"] is None:
                raise RuntimeError(f"Refresh {view} failed: {state['exception']}")
            LOG.info("refresh view=%s completed",view)
    finally:
        pause(ch)


def stock_totals(ch):
    rows=ch.query(f"""SELECT p.product_id,warehouse_id,toString(sum(delta)) AS quantity FROM (
        SELECT product_key,ifNull(from_warehouse_id,0) AS warehouse_id,-toDecimal128(quantity,3) AS delta
        FROM {ch.dwh}.v_movement_current
        UNION ALL
        SELECT product_key,ifNull(to_warehouse_id,0) AS warehouse_id,toDecimal128(quantity,3) AS delta
        FROM {ch.dwh}.v_movement_current
        ) f INNER JOIN {ch.dwh}.v_product_versions p USING(product_key)
        WHERE warehouse_id>0 GROUP BY p.product_id,warehouse_id""")
    return {(int(r["product_id"]),int(r["warehouse_id"])):Decimal(r["quantity"]) for r in rows}


def verify_results(ch,manifest,as_of):
    actual=totals(ch)
    expected={name:{key:Decimal(value) if key!="n" else int(value) for key,value in row.items()}
              for name,row in manifest["expected_totals"].items()}
    if actual!=expected:
        raise RuntimeError("DWH count, quantities or money do not match the prepared package")
    facts=ch.query(f"SELECT count() AS n,uniqExact(movement_id) AS u FROM {ch.dwh}.v_movement_current")[0]
    if facts["n"]!=facts["u"]:
        raise RuntimeError("Duplicate logical movement IDs")
    for kind in ("product","supplier"):
        check=ch.query(f"SELECT count() AS n,uniqExact({kind}_key) AS u "
                       f"FROM {ch.dwh}.v_{kind}_versions")[0]
        if check["n"]!=check["u"]:
            raise RuntimeError("Duplicate dimension version keys")
        duplicate=ch.query(f"SELECT count() AS n FROM (SELECT {kind}_id,countIf(isNull(observed_to)) AS n "
            f"FROM {ch.dwh}.v_{kind}_versions GROUP BY {kind}_id HAVING n!=1)")[0]["n"]
        if duplicate:
            raise RuntimeError("Multiple current dimension versions")
        from quality import instant
        groups=defaultdict(list)
        for row in ch.query(f"SELECT {kind}_id,observed_from,observed_to FROM {ch.dwh}.v_{kind}_versions"):
            groups[row[kind+"_id"]].append(row)
        for rows in groups.values():
            ordered=sorted(rows,key=lambda r:instant(r["observed_from"]))
            for left,right in zip(ordered,ordered[1:]):
                if left["observed_to"] is None or instant(left["observed_to"])!=instant(right["observed_from"]):
                    raise RuntimeError("Dimension history intervals overlap or have a gap")
    source={ (int(r["product_id"]),int(r["warehouse_id"])):Decimal(r["quantity"])
            for r in ch.query(f"SELECT product_id,warehouse_id,toString(sum(quantity)) AS quantity "
                              f"FROM {ch.etl}.source_balances FINAL GROUP BY product_id,warehouse_id") }
    latest={}
    for row in ch.rows(f"SELECT * FROM {ch.etl}.quarantine FINAL WHERE entity_type='movement'"):
        if row["movement_id"] not in latest or row["batch_id"]>latest[row["movement_id"]]["batch_id"]:
            latest[row["movement_id"]]=row
    records=old_facts(ch,[key for key in latest if key])
    last={row["movement_id"]:row for row in records}
    unknown=0
    for movement_id,row in latest.items():
        fact=last.get(movement_id)
        if fact and not fact["is_deleted"] and fact["batch_id"]>=row["batch_id"]:
            continue
        if not row["delta_known"]:
            unknown+=1
            continue
        pid=row["product_id"];qty=Decimal(str(row["quantity"]))
        if row["from_warehouse_id"] is not None:
            pair=(pid,row["from_warehouse_id"])
            source[pair]=source.get(pair,Decimal(0))+qty
        if row["to_warehouse_id"] is not None:
            pair=(pid,row["to_warehouse_id"])
            source[pair]=source.get(pair,Decimal(0))-qty
    balance_versions={f"{row['product_id']}:{row['location_id']}":int(row['batch_id'])
                      for row in ch.query(f"SELECT product_id,location_id,batch_id FROM {ch.etl}.source_balances FINAL")}
    invalid_balances=ch.query(f"SELECT source_id,max(batch_id) AS batch_id FROM {ch.etl}.quarantine FINAL "
                              "WHERE entity_type='stock_balance' GROUP BY source_id")
    invalid_balance_count=sum(int(row["batch_id"])>=balance_versions.get(row["source_id"],0) for row in invalid_balances)
    net=stock_totals(ch)
    if not unknown and not invalid_balance_count and any(source.get(pair,0)!=net.get(pair,0) for pair in source.keys()|net.keys()):
        raise RuntimeError("Source stock minus excluded movements differs from DWH")
    stocks={(int(r["product_id"]),int(r["warehouse_id"])):Decimal(r["quantity"])
            for r in ch.query(f"SELECT product_id,warehouse_id,toString(closing_quantity) AS quantity "
                              f"FROM {ch.dwh}.mart_stock_daily WHERE day={literal(as_of)}")}
    if any(stocks.get(pair,0)!=net.get(pair,0) for pair in stocks.keys()|net.keys()):
        raise RuntimeError("Daily closing stock differs from DWH")
    mart=ch.query(f"""SELECT toString(sum(receipt_quantity)) AS receipt,
        toString(sum(shipment_quantity)) AS shipment,toString(sum(purchase_amount)) AS purchase,
        toString(sum(sales_amount)) AS sales,toString(sum(purchase_amount_exact)) AS purchase_exact,
        toString(sum(sales_amount_exact)) AS sales_exact,sum(movement_count) AS movements
        FROM {ch.dwh}.mart_turnover_daily""")[0]
    def total(prefix,field):
        return sum((row[field] for name,row in actual.items() if name.startswith(prefix+":")),Decimal(0))
    checks={"receipt":total("RECEIPT","quantity"),"shipment":total("SHIPMENT","quantity"),
            "purchase":total("RECEIPT","amount"),"sales":total("SHIPMENT","amount"),
            "purchase_exact":total("RECEIPT","exact"),"sales_exact":total("SHIPMENT","exact")}
    if any(Decimal(mart[name])!=value for name,value in checks.items()):
        raise RuntimeError("Daily turnover quantities or money differ from DWH")
    transfer=ch.query(f"SELECT toString(sumIf(quantity,movement_type='TRANSFER' "
                      f"AND from_warehouse_id!=to_warehouse_id)) AS n FROM {ch.dwh}.v_movement_current")[0]["n"]
    flows=ch.query(f"SELECT toString(sum(transfer_in_quantity)) AS ti,toString(sum(transfer_out_quantity)) AS tx,"
                   f"toString(sum(adjustment_in_quantity)) AS ai,toString(sum(adjustment_out_quantity)) AS ax "
                   f"FROM {ch.dwh}.mart_turnover_daily")[0]
    if (Decimal(flows["ti"])!=Decimal(transfer) or Decimal(flows["tx"])!=Decimal(transfer)
            or Decimal(flows["ai"])!=total("ADJUSTMENT_IN","quantity")
            or Decimal(flows["ax"])!=total("ADJUSTMENT_OUT","quantity")):
        raise RuntimeError("Daily transfer or adjustment flows differ from DWH")
    count=ch.query(f"SELECT sum(if(movement_type='TRANSFER' AND from_warehouse_id!=to_warehouse_id,2,1)) AS n "
                   f"FROM {ch.dwh}.v_movement_current")[0]["n"] or 0
    if int(mart["movements"] or 0)!=int(count):
        raise RuntimeError("Daily movement count differs from warehouse participation count")
    return dict(logical_facts=int(facts["n"]),stock_pairs=len(net),unknown_excluded_deltas=unknown,
                invalid_balance_references=invalid_balance_count,
                source_balance_check="complete" if not unknown and not invalid_balance_count else "partial",mart_checks="passed")


def quarantine_summary(ch,batch):
    counts=ch.query(f"SELECT arrayJoin(error_codes) AS code,count() AS n "
                    f"FROM {ch.etl}.quarantine FINAL WHERE batch_id={batch} GROUP BY code ORDER BY code")
    return {row["code"]:int(row["n"]) for row in counts}


def load(ch,source_name,batch=None,as_of=None):
    pending=ch.query(f"SELECT batch_id FROM {ch.etl}.batch_current WHERE source_name={literal(source_name)} "
                     "AND status='EXTRACTED' ORDER BY batch_id")
    if batch is None:
        if not pending:
            return {"status":"NO_PENDING_PACKAGES"}
        batch=int(pending[0]["batch_id"])
    bind_batch(batch)
    raw=ch.current(batch)
    if raw["source_name"]!=source_name or raw["status"] not in ("EXTRACTED","SUCCEEDED","CLEANED"):
        raise RuntimeError("Only a complete extracted package of this source can be loaded")
    if pending and int(pending[0]["batch_id"])<batch:
        raise RuntimeError("Load earlier pending packages before this one")
    previous=ch.query(f"SELECT * FROM {ch.etl}.load_current WHERE batch_id={batch}")
    run=CURRENT.get()
    as_of=as_of or (str(previous[0]["as_of"]) if previous else raw["upper_bound"][:10])
    if previous and str(previous[0]["as_of"])!=as_of:
        raise RuntimeError("Replay must retain the package's original as-of date")
    state=dict(batch_id=batch,event_no=int(previous[0]["event_no"]) if previous else 0,
        run_id=run.run_id if run else "direct",attempt=int(previous[0]["attempt"])+1 if previous else 1,
        status="RUNNING",phase="START",started_at=clock(),finished_at=None,as_of=as_of,
        rows_loaded=0,rows_rejected=0,manifest=previous[0]["manifest"] if previous else "{}",error_message="")
    if previous and previous[0]["status"]=="SUCCEEDED":
        if raw["status"]=="EXTRACTED":
            ch.log(raw,status="SUCCEEDED",finished_at=previous[0]["finished_at"],
                   rows_loaded=previous[0]["rows_loaded"],rows_rejected=previous[0]["rows_rejected"],error_message="")
        event(ch,state,status="SUCCEEDED",phase="REPLAY",finished_at=clock(),
              rows_loaded=0,rows_rejected=0)
        LOG.info("replay batch=%s already_succeeded no_business_writes=true",batch)
        return dict(batch_id=batch,status="SUCCEEDED",replayed=True)
    if not previous and raw["mode"]=="initial":
        if int(ch.query(f"SELECT count() AS n FROM {ch.dwh}.fact_movement")[0]["n"]):
            raise RuntimeError("Initial package cannot overwrite an unmanaged nonempty DWH")
    try:
        pause(ch)
        manifest=json.loads(state["manifest"])
        if "prepared" not in manifest:
            event(ch,state,phase="PREPARING")
            ch.execute(f"ALTER TABLE {ch.etl}.prepared_rows DELETE WHERE batch_id={batch} SETTINGS mutations_sync=1")
            manifest=prepare(ch,raw,date.fromisoformat(as_of))
            check_plan(ch,batch,manifest["prepared"])
            event(ch,state,phase="PREPARED",manifest=encode(manifest))
        else:
            check_plan(ch,batch,manifest["prepared"])
            read_input(batch,sum(item["rows"] for item in manifest["prepared"].values()))
            rejected_rows(batch,manifest["counters"].get("rejected",0))
            LOG.info("retry reusing_prepared_package=true attempt=%s",state["attempt"])
        event(ch,state,phase="LOADING")
        state["rows_rejected"]=manifest["counters"].get("rejected",0)
        for target in ("quarantine","dim_product","dim_supplier","dim_warehouse","source_balances","fact_movement"):
            database=ch.etl if target in ("quarantine","source_balances") else ch.dwh
            buf=[];written=0
            for row in ch.rows(f"SELECT payload FROM {ch.etl}.prepared_rows WHERE batch_id={batch} "
                               f"AND target_table={literal(target)}"):
                buf.append(json.loads(row["payload"]))
                if len(buf)>=5000:
                    ch.insert(f"{database}.{target}",buf);written+=len(buf)
                    if target=="fact_movement":loaded_rows(len(buf))
                    if target=="fact_movement":state["rows_loaded"]=written
                    buf.clear()
                    if written%100000==0:
                        LOG.info("load target=%s written=%s",target,written)
                        checkpoint()
            ch.insert(f"{database}.{target}",buf);written+=len(buf)
            if target=="fact_movement":loaded_rows(len(buf))
            LOG.info("load target=%s written=%s",target,written)
            checkpoint()
        state["rows_loaded"]=manifest["prepared"]["fact_movement"]["rows"]
        state["rows_rejected"]=manifest["counters"].get("rejected",0)
        reasons=quarantine_summary(ch,batch)
        LOG.info("quality accepted_movements=%s rejected_movements=%s quarantine_records=%s reason_counts=%s",
                 manifest["counters"].get("accepted",0),state["rows_rejected"],
                 manifest["prepared"]["quarantine"]["rows"],reasons)
        context=ch.query(f"SELECT * FROM {ch.etl}.refresh_context FINAL")
        changed=any(manifest["prepared"][name]["rows"] for name in ("dim_product","dim_supplier","dim_warehouse","fact_movement"))
        # The context is published before both views finish. A matching date
        # cannot prove completion after a failure, so unfinished retries refresh.
        if changed or not context or str(context[0]["as_of"])!=as_of or bool(previous):
            event(ch,state,phase="REFRESHING")
            refresh(ch,batch,as_of)
        report=verify_results(ch,manifest,as_of)
        LOG.info("reconciliation=%s",report)
        manifest["reconciliation"]=report
        event(ch,state,status="SUCCEEDED",phase="COMPLETE",finished_at=clock(),manifest=encode(manifest))
        ch.log(raw,status="SUCCEEDED",finished_at=clock(),rows_loaded=state["rows_loaded"],
               rows_rejected=state["rows_rejected"],error_message="")
        return dict(batch_id=batch,status="SUCCEEDED",as_of=as_of,rows_loaded=state["rows_loaded"],
                    rows_rejected=state["rows_rejected"],reason_counts=reasons,reconciliation=report)
    except BaseException as exc:
        try:
            event(ch,state,status="FAILED",finished_at=clock(),error_message=f"{type(exc).__name__}: {str(exc)[:2000]}")
        except Exception:
            LOG.exception("Could not record load failure; durable prepared package is retained")
        raise


def view_quarantine(ch,batch=None,code=None,limit=20,export=None):
    where=[]
    if batch is not None:where.append(f"batch_id={int(batch)}")
    if code:where.append(f"has(error_codes,{literal(code)})")
    query=f"SELECT * FROM {ch.etl}.quarantine FINAL"
    if where:query+=" WHERE "+" AND ".join(where)
    query+=" ORDER BY batch_id,entity_type,source_id"
    if export:
        from pathlib import Path
        path=Path(export)
        with path.open("x",encoding="utf-8") as file:
            count=0
            for row in ch.rows(query):
                file.write(encode(row)+"\n");count+=1
        return {"exported_rows":count,"path":str(path.resolve())}
    return ch.query(query+f" LIMIT {int(limit)}")
