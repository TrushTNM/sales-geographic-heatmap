"""
Sync Sales Geographic Heatmap directly from BigQuery:
  salesdata-498810.sales_db.vw_sales_complete

Usage:
  python sync_from_bq.py
"""
import collections
import datetime
import gzip
import json
import os
import shutil
import statistics
import subprocess
import sys

PROJECT_ID = os.environ.get("BQ_PROJECT_ID", "salesdata-498810")
VIEW_FQN = os.environ.get("BQ_VIEW", "salesdata-498810.sales_db.vw_sales_complete")
BQ_LABEL = os.environ.get("BQ_LABEL", "datacloud:antigravity")

REPO_DIR = os.path.dirname(os.path.abspath(__file__))
ASSETS_DIR = os.path.join(REPO_DIR, "assets")
TEMPLATE_PATH = os.path.join(REPO_DIR, "template.html")
OUT_INDEX = os.path.join(REPO_DIR, "index.html")
PARENT_MIRROR = os.path.join(os.path.dirname(REPO_DIR), "Sales_Geographic_Heatmap.html")


def run_bq_query(sql: str, max_rows: int = 200000):
    """Execute BigQuery Standard SQL via google-cloud-bigquery (CI) or bq CLI (local)."""
    try:
        from google.cloud import bigquery  # type: ignore
        client = bigquery.Client(project=PROJECT_ID)
        k, v = BQ_LABEL.split(":", 1) if ":" in BQ_LABEL else ("datacloud", "ai-agent")
        job_config = bigquery.QueryJobConfig(labels={k: v})
        rows = client.query(sql, job_config=job_config).result()
        return [dict(r.items()) for r in rows]
    except ImportError:
        pass

    bq_exe = shutil.which("bq") or shutil.which("bq.cmd") or "bq"
    cmd = [
        bq_exe, "query",
        f"--project_id={PROJECT_ID}",
        "--use_legacy_sql=false",
        "--label", BQ_LABEL,
        "--format=json",
        f"--max_rows={max_rows}",
        "--quiet",
    ]
    proc = subprocess.run(
        cmd,
        input=sql.encode("utf-8"),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace")
        out = proc.stdout.decode("utf-8", errors="replace")
        raise RuntimeError(f"bq query failed (rc={proc.returncode}):\n{err}\n{out}")
    raw = proc.stdout.decode("utf-8", errors="replace").strip()
    if not raw:
        return []
    return json.loads(raw)


ORDERS_CTE = f"""
WITH raw_lines AS (
  SELECT
    data_source,
    invoice_date,
    FORMAT_DATE('%Y-%m', invoice_date) AS ym,
    FORMAT_DATE('%b-%y', invoice_date) AS mon_lbl,
    CONCAT('FY', CAST(IF(EXTRACT(MONTH FROM invoice_date) >= 4, EXTRACT(YEAR FROM invoice_date) + 1, EXTRACT(YEAR FROM invoice_date)) - 2000 AS STRING)) AS fy,
    s_no,
    TRIM(COALESCE(voucher_type, '')) AS voucher_type,
    NULLIF(TRIM(COALESCE(voucher_no, '')), '') AS raw_voucher_no,
    LAST_VALUE(NULLIF(TRIM(COALESCE(voucher_no, '')), '') IGNORE NULLS) OVER (
      PARTITION BY data_source, FORMAT_DATE('%Y-%m', invoice_date)
      ORDER BY s_no
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS ff_voucher_no,
    REGEXP_EXTRACT(REGEXP_REPLACE(COALESCE(pincode, ''), r'\\s+', ''), r'(?:^|\\D)([1-9]\\d{{5}})(?:\\D|$)') AS pin,
    COALESCE(NULLIF(TRIM(city), ''), 'Other City') AS hub,
    TRIM(COALESCE(category_segment, '')) AS cat_seg,
    TRIM(COALESCE(product_segment, '')) AS veh_raw,
    TRIM(COALESCE(vehicle_category, '')) AS prod_raw,
    UPPER(TRIM(COALESCE(brand, ''))) AS brand,
    CAST(COALESCE(invoice_total, 0) AS FLOAT64) AS inv,
    CAST(COALESCE(quantity, 0) AS FLOAT64) AS qty,
    CAST(COALESCE(gross_margin, 0) AS FLOAT64) AS gm
  FROM `{VIEW_FQN}`
  WHERE invoice_date IS NOT NULL
),
orders AS (
  SELECT
    fy,
    ym,
    ANY_VALUE(mon_lbl) AS mon_lbl,
    voucher_type,
    COALESCE(ff_voucher_no, CONCAT('ROW-', CAST(MIN(s_no) AS STRING))) AS voucher_no,
    MIN(invoice_date) AS order_date,
    MAX(pin) AS pin,
    ANY_VALUE(hub) AS hub,
    CASE
      WHEN LOWER(voucher_type) LIKE '%credit note%' THEN 'Credit Note'
      WHEN LOWER(voucher_type) LIKE '%inter branch%' OR LOWER(voucher_type) LIKE '%intra branch%' OR LOWER(ANY_VALUE(cat_seg)) LIKE 'inter%' THEN 'Inter-Branch'
      WHEN LOWER(voucher_type) LIKE '%scrap%' OR LOWER(voucher_type) LIKE '%old %' OR LOWER(ANY_VALUE(cat_seg)) LIKE '%old%' THEN 'Scrap/Old'
      WHEN LOWER(ANY_VALUE(cat_seg)) LIKE '%claim%' OR LOWER(voucher_type) LIKE '%jrnl%' THEN 'Other/Adj'
      WHEN UPPER(ANY_VALUE(cat_seg)) IN ('B2C', 'B2B') THEN UPPER(ANY_VALUE(cat_seg))
      ELSE 'Other/Adj'
    END AS seg,
    CASE
      WHEN LOWER(voucher_type) LIKE '%flipkart%' THEN 'Flipkart'
      WHEN LOWER(voucher_type) LIKE '%amazon%' THEN 'Amazon'
      WHEN LOWER(voucher_type) LIKE '%ceat.com%' THEN 'Ceat.com'
      WHEN LOWER(voucher_type) LIKE '%retail store%' THEN 'Retail Store'
      ELSE 'Direct Online/B2B'
    END AS channel,
    ARRAY_AGG(
      CASE WHEN UPPER(veh_raw) = 'PCR' THEN 'PCR' WHEN UPPER(veh_raw) = '2W' THEN '2W' ELSE 'Other' END
      ORDER BY IF(brand IN ('NOZZLES', ''), 0, 1) DESC, ABS(inv) DESC
      LIMIT 1
    )[OFFSET(0)] AS veh,
    ARRAY_AGG(
      CASE WHEN UPPER(prod_raw) = 'TYRE' THEN 'Tyre' WHEN UPPER(prod_raw) = 'BATTERY' THEN 'Battery' WHEN UPPER(prod_raw) = 'ALLOYS' THEN 'Alloys' ELSE 'Other' END
      ORDER BY IF(brand IN ('NOZZLES', ''), 0, 1) DESC, ABS(inv) DESC
      LIMIT 1
    )[OFFSET(0)] AS prod,
    ARRAY_AGG(
      brand
      ORDER BY IF(brand IN ('NOZZLES', ''), 0, 1) DESC, ABS(inv) DESC
      LIMIT 1
    )[OFFSET(0)] AS main_brand,
    SUM(inv) AS inv,
    SUM(qty) AS qty,
    SUM(gm) AS gm,
    COUNT(*) AS lines_cnt
  FROM raw_lines
  GROUP BY fy, ym, voucher_type, COALESCE(ff_voucher_no, CONCAT('ROW-', CAST(s_no AS STRING)))
)
"""

# Note: In BigQuery, grouping by COALESCE(ff_voucher_no, ...) cleanly keeps multi-line vouchers together because ff_voucher_no is non-null on all 100% of rows!
ORDERS_CTE_CLEAN = f"""
WITH raw_lines AS (
  SELECT
    data_source,
    invoice_date,
    FORMAT_DATE('%Y-%m', invoice_date) AS ym,
    FORMAT_DATE('%b-%y', invoice_date) AS mon_lbl,
    CONCAT('FY', CAST(IF(EXTRACT(MONTH FROM invoice_date) >= 4, EXTRACT(YEAR FROM invoice_date) + 1, EXTRACT(YEAR FROM invoice_date)) - 2000 AS STRING)) AS fy,
    s_no,
    TRIM(COALESCE(voucher_type, '')) AS voucher_type,
    NULLIF(TRIM(COALESCE(voucher_no, '')), '') AS raw_voucher_no,
    LAST_VALUE(NULLIF(TRIM(COALESCE(voucher_no, '')), '') IGNORE NULLS) OVER (
      PARTITION BY data_source, FORMAT_DATE('%Y-%m', invoice_date)
      ORDER BY s_no
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS ff_voucher_no,
    REGEXP_EXTRACT(REGEXP_REPLACE(COALESCE(pincode, ''), r'\\s+', ''), r'(?:^|\\D)([1-9]\\d{{5}})(?:\\D|$)') AS pin,
    COALESCE(NULLIF(TRIM(city), ''), 'Other City') AS hub,
    TRIM(COALESCE(category_segment, '')) AS cat_seg,
    TRIM(COALESCE(product_segment, '')) AS veh_raw,
    TRIM(COALESCE(vehicle_category, '')) AS prod_raw,
    UPPER(TRIM(COALESCE(brand, ''))) AS brand,
    CAST(COALESCE(invoice_total, 0) AS FLOAT64) AS inv,
    CAST(COALESCE(quantity, 0) AS FLOAT64) AS qty,
    CAST(COALESCE(gross_margin, 0) AS FLOAT64) AS gm
  FROM `{VIEW_FQN}`
  WHERE invoice_date IS NOT NULL
),
orders AS (
  SELECT
    fy,
    ym,
    ANY_VALUE(mon_lbl) AS mon_lbl,
    voucher_type,
    COALESCE(ff_voucher_no, CONCAT('ROW-', CAST(s_no AS STRING))) AS voucher_no,
    MIN(invoice_date) AS order_date,
    MAX(pin) AS pin,
    ANY_VALUE(hub) AS hub,
    CASE
      WHEN LOWER(voucher_type) LIKE '%credit note%' THEN 'Credit Note'
      WHEN LOWER(voucher_type) LIKE '%inter branch%' OR LOWER(voucher_type) LIKE '%intra branch%' OR LOWER(ANY_VALUE(cat_seg)) LIKE 'inter%' THEN 'Inter-Branch'
      WHEN LOWER(voucher_type) LIKE '%scrap%' OR LOWER(voucher_type) LIKE '%old %' OR LOWER(ANY_VALUE(cat_seg)) LIKE '%old%' THEN 'Scrap/Old'
      WHEN LOWER(ANY_VALUE(cat_seg)) LIKE '%claim%' OR LOWER(voucher_type) LIKE '%jrnl%' THEN 'Other/Adj'
      WHEN UPPER(ANY_VALUE(cat_seg)) IN ('B2C', 'B2B') THEN UPPER(ANY_VALUE(cat_seg))
      ELSE 'Other/Adj'
    END AS seg,
    CASE
      WHEN LOWER(voucher_type) LIKE '%flipkart%' THEN 'Flipkart'
      WHEN LOWER(voucher_type) LIKE '%amazon%' THEN 'Amazon'
      WHEN LOWER(voucher_type) LIKE '%ceat.com%' THEN 'Ceat.com'
      WHEN LOWER(voucher_type) LIKE '%retail store%' THEN 'Retail Store'
      ELSE 'Direct Online/B2B'
    END AS channel,
    ARRAY_AGG(
      CASE WHEN UPPER(veh_raw) = 'PCR' THEN 'PCR' WHEN UPPER(veh_raw) = '2W' THEN '2W' ELSE 'Other' END
      ORDER BY IF(brand IN ('NOZZLES', ''), 0, 1) DESC, ABS(inv) DESC
      LIMIT 1
    )[OFFSET(0)] AS veh,
    ARRAY_AGG(
      CASE WHEN UPPER(prod_raw) = 'TYRE' THEN 'Tyre' WHEN UPPER(prod_raw) = 'BATTERY' THEN 'Battery' WHEN UPPER(prod_raw) = 'ALLOYS' THEN 'Alloys' ELSE 'Other' END
      ORDER BY IF(brand IN ('NOZZLES', ''), 0, 1) DESC, ABS(inv) DESC
      LIMIT 1
    )[OFFSET(0)] AS prod,
    ARRAY_AGG(
      brand
      ORDER BY IF(brand IN ('NOZZLES', ''), 0, 1) DESC, ABS(inv) DESC
      LIMIT 1
    )[OFFSET(0)] AS main_brand,
    SUM(inv) AS inv,
    SUM(qty) AS qty,
    SUM(gm) AS gm,
    COUNT(*) AS lines_cnt
  FROM raw_lines
  GROUP BY fy, ym, voucher_type, voucher_no
)
"""


def load_geocoder():
    geo_path = os.path.join(ASSETS_DIR, "india_pincode_geo.json.gz")
    with gzip.open(geo_path, "rt", encoding="utf-8") as f:
        exact_geo = json.load(f)

    p5 = collections.defaultdict(list)
    p4 = collections.defaultdict(list)
    p3 = collections.defaultdict(list)
    for pin, v in exact_geo.items():
        p5[pin[:5]].append(v)
        p4[pin[:4]].append(v)
        p3[pin[:3]].append(v)

    def lookup(pin):
        if pin in exact_geo:
            return exact_geo[pin], 1
        for idx, k in ((p5, pin[:5]), (p4, pin[:4]), (p3, pin[:3])):
            if k in idx:
                arr = idx[k]
                lat = round(statistics.median(x[0] for x in arr), 5)
                lon = round(statistics.median(x[1] for x in arr), 5)
                dist = collections.Counter(x[3] for x in arr).most_common(1)[0][0]
                state = collections.Counter(x[4] for x in arr).most_common(1)[0][0]
                return [lat, lon, f"Area {pin}", dist, state], 0
        return None, 0

    p3_compact = {}
    for k, arr in p3.items():
        p3_compact[k] = [
            round(statistics.median(x[0] for x in arr), 4),
            round(statistics.median(x[1] for x in arr), 4),
            collections.Counter(x[3] for x in arr).most_common(1)[0][0],
            collections.Counter(x[4] for x in arr).most_common(1)[0][0],
        ]
    return lookup, p3_compact


def main():
    print(f"[1/4] Querying BigQuery summary from {VIEW_FQN}...")
    sql_meta = ORDERS_CTE_CLEAN + """
    SELECT
      (SELECT COUNT(*) FROM raw_lines) AS total_lines,
      (SELECT COUNTIF(raw_voucher_no IS NULL) FROM raw_lines) AS ff_lines,
      COUNT(*) AS total_orders,
      COUNTIF(pin IS NULL) AS no_pin_orders,
      ROUND(SUM(IF(pin IS NULL, inv, 0)), 0) AS no_pin_rev,
      CAST(MIN(order_date) AS STRING) AS min_date,
      CAST(MAX(order_date) AS STRING) AS max_date
    FROM orders
    """
    meta_row = run_bq_query(sql_meta, max_rows=10)[0]
    print("  Summary:", meta_row)

    sql_unmapped_hubs = ORDERS_CTE_CLEAN + """
    SELECT hub, COUNT(*) AS cnt
    FROM orders
    WHERE pin IS NULL
    GROUP BY hub
    ORDER BY cnt DESC
    LIMIT 6
    """
    unmapped_hubs_rows = run_bq_query(sql_unmapped_hubs, max_rows=10)

    print("[2/4] Querying order-level cube (Pin x FY x Month x Seg x Channel x Veh x Prod x Hub)...")
    sql_cube = ORDERS_CTE_CLEAN + """
    SELECT
      pin, fy, ym, ANY_VALUE(mon_lbl) AS mon_lbl,
      seg, channel, veh, prod, hub,
      COUNT(*) AS orders_cnt,
      ROUND(SUM(inv), 1) AS rev,
      ROUND(SUM(qty), 1) AS qty,
      ROUND(SUM(gm), 1) AS gm
    FROM orders
    WHERE pin IS NOT NULL
    GROUP BY pin, fy, ym, seg, channel, veh, prod, hub
    """
    cube_rows = run_bq_query(sql_cube, max_rows=200000)
    print(f"  Retrieved {len(cube_rows):,} cube rows.")

    print("[3/4] Querying top brands and sample voucher-level orders per pincode...")
    sql_brands = ORDERS_CTE_CLEAN + """
    , bc AS (
      SELECT pin, main_brand AS br, COUNT(*) AS cnt
      FROM orders
      WHERE pin IS NOT NULL AND main_brand NOT IN ('', 'NOZZLES')
      GROUP BY pin, main_brand
    )
    SELECT pin, STRING_AGG(CONCAT(br, ' (', CAST(cnt AS STRING), ')'), ', ' ORDER BY cnt DESC LIMIT 4) AS top_brands
    FROM bc
    GROUP BY pin
    """
    brand_rows = run_bq_query(sql_brands, max_rows=50000)
    pin_brands = {r["pin"]: r["top_brands"] for r in brand_rows}

    sql_samples = ORDERS_CTE_CLEAN + """
    , ranked AS (
      SELECT
        pin, fy, ym, voucher_no, FORMAT_DATE('%d-%m-%Y', order_date) AS dt,
        seg, channel, prod, main_brand, ROUND(qty, 1) AS qty, ROUND(inv, 0) AS inv, lines_cnt,
        IF(seg IN ('B2C', 'B2B'), 1, 0) AS is_sales,
        ROW_NUMBER() OVER (PARTITION BY pin, fy, IF(seg IN ('B2C', 'B2B'), 1, 0) ORDER BY ABS(inv) DESC, order_date DESC) AS rn
      FROM orders
      WHERE pin IS NOT NULL
    )
    SELECT pin, fy, ym, voucher_no, dt, seg, channel, prod, main_brand, qty, inv, lines_cnt
    FROM ranked
    WHERE (is_sales = 1 AND rn <= 4) OR (is_sales = 0 AND rn <= 1)
    """
    sample_rows = run_bq_query(sql_samples, max_rows=100000)
    print(f"  Retrieved {len(brand_rows):,} brand profiles & {len(sample_rows):,} sample orders.")

    print("[4/4] Geocoding pincodes & assembling standalone index.html...")
    lookup_pin, p3_compact = load_geocoder()

    # Build ordered month & FY tables dynamically from data
    ym_to_meta = {}
    for r in cube_rows:
        ym_to_meta[r["ym"]] = (r["fy"], r["mon_lbl"])
    sorted_yms = sorted(ym_to_meta.keys())
    max_date_str = str(meta_row["max_date"])
    # Determine if latest month is MTD (not the last day of its month)
    max_dt = datetime.date.fromisoformat(max_date_str)
    next_day = max_dt + datetime.timedelta(days=1)
    is_latest_mtd = (next_day.month == max_dt.month)

    MONTHS = []
    MONTH_FYS = []
    FYS_ORDER = []
    fy_ranges = collections.defaultdict(list)
    for idx_m, ym in enumerate(sorted_yms):
        fy, lbl = ym_to_meta[ym]
        if idx_m == len(sorted_yms) - 1 and is_latest_mtd:
            lbl_disp = f"{lbl}*"
        else:
            lbl_disp = lbl
        MONTHS.append(lbl_disp)
        MONTH_FYS.append(fy)
        if fy not in FYS_ORDER:
            FYS_ORDER.append(fy)
        fy_ranges[fy].append(lbl)

    FY_META = []
    for fy in FYS_ORDER:
        ms = fy_ranges[fy]
        end_lbl = "MTD" if (fy == FYS_ORDER[-1] and is_latest_mtd) else ms[-1]
        FY_META.append({"id": fy, "label": fy, "range": f"{ms[0]} – {end_lbl}"})

    SEGS = ["B2C", "B2B", "Credit Note", "Inter-Branch", "Scrap/Old", "Other/Adj"]
    CHANNELS = ["Direct Online/B2B", "Flipkart", "Amazon", "Retail Store", "Ceat.com"]
    VEHS = ["PCR", "2W", "Other"]
    PRODS = ["Tyre", "Battery", "Alloys", "Other"]
    hub_counter = collections.Counter()
    for r in cube_rows:
        hub_counter[r["hub"]] += int(r["orders_cnt"])
    HUBS = [h for h, _ in hub_counter.most_common()]

    ym_idx = {ym: i for i, ym in enumerate(sorted_yms)}
    s_idx = {x: i for i, x in enumerate(SEGS)}
    c_idx = {x: i for i, x in enumerate(CHANNELS)}
    v_idx = {x: i for i, x in enumerate(VEHS)}
    p_idx = {x: i for i, x in enumerate(PRODS)}
    h_idx = {x: i for i, x in enumerate(HUBS)}

    pin_geo = {}
    pin_totals = collections.Counter()
    unmatched_pin_orders = 0
    unmatched_pin_rev = 0.0
    exact_orders = 0
    approx_orders = 0

    valid_cube_rows = []
    for r in cube_rows:
        pin = r["pin"]
        oc = int(r["orders_cnt"])
        rev = float(r["rev"])
        if pin not in pin_geo:
            res, ex = lookup_pin(pin)
            pin_geo[pin] = (res, ex) if res is not None else None
        g = pin_geo[pin]
        if g is None:
            unmatched_pin_orders += oc
            unmatched_pin_rev += rev
            continue
        if g[1] == 1:
            exact_orders += oc
        else:
            approx_orders += oc
        pin_totals[pin] += oc
        valid_cube_rows.append(r)

    sorted_pins = [p for p, _ in pin_totals.most_common()]
    pin_to_id = {p: i for i, p in enumerate(sorted_pins)}

    pins_arr = []
    for p in sorted_pins:
        g, ex = pin_geo[p]
        pins_arr.append([p, g[0], g[1], g[2], g[3], g[4], ex, pin_brands.get(p, "")])

    cube_arr = []
    for r in valid_cube_rows:
        cube_arr.append([
            pin_to_id[r["pin"]],
            ym_idx[r["ym"]],
            s_idx.get(r["seg"], 5),
            c_idx.get(r["channel"], 0),
            v_idx.get(r["veh"], 2),
            p_idx.get(r["prod"], 3),
            h_idx.get(r["hub"], 0),
            int(r["orders_cnt"]),
            round(float(r["rev"]), 1),
            round(float(r["qty"]), 1),
            round(float(r["gm"]), 1),
        ])

    # Group samples by pin_id (include month index so inspector filters by FY/month cleanly!)
    samples_by_id = collections.defaultdict(list)
    for r in sample_rows:
        pid = pin_to_id.get(r["pin"])
        if pid is None:
            continue
        limit = 10 if pid < 1500 else 4
        if len(samples_by_id[pid]) >= limit:
            continue
        samples_by_id[pid].append([
            r["voucher_no"],
            r["dt"],
            s_idx.get(r["seg"], 5),
            c_idx.get(r["channel"], 0),
            f"{r['prod']} · {r['main_brand'] or 'N/A'}",
            round(float(r["qty"]), 1),
            round(float(r["inv"]), 0),
            int(r["lines_cnt"]),
            ym_idx.get(r["ym"], 0),
        ])

    synced_at = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30))).strftime("%d %b %Y, %H:%M IST")
    max_date_disp = max_dt.strftime("%d %b %Y")

    payload = {
        "meta": {
            "source": f"BigQuery · {VIEW_FQN}",
            "syncedAt": synced_at,
            "minDate": str(meta_row["min_date"]),
            "maxDate": max_date_str,
            "maxDateDisp": max_date_disp,
            "isLatestMtd": is_latest_mtd,
            "totalLineItems": int(meta_row["total_lines"]),
            "forwardFilledLines": int(meta_row["ff_lines"]),
            "totalUniqueOrders": int(meta_row["total_orders"]),
            "mappedOrders": exact_orders + approx_orders,
            "exactGeoOrders": exact_orders,
            "approxGeoOrders": approx_orders,
            "uniqueMappedPins": len(sorted_pins),
            "unmappedNoPin": int(meta_row["no_pin_orders"]),
            "unmappedInvalidPin": unmatched_pin_orders,
            "unmappedRev": round(float(meta_row["no_pin_rev"]) + unmatched_pin_rev, 0),
            "unmappedTopHubs": [[r["hub"], int(r["cnt"])] for r in unmapped_hubs_rows],
            "fys": FY_META,
            "months": MONTHS,
            "monthFys": MONTH_FYS,
            "segs": SEGS,
            "channels": CHANNELS,
            "vehs": VEHS,
            "prods": PRODS,
            "hubs": HUBS,
        },
        "pins": pins_arr,
        "cube": cube_arr,
        "samples": dict(samples_by_id),
        "p3": p3_compact,
    }

    payload_json = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    print(f"  Payload size: {len(payload_json)/1024:.1f} KB | Mapped orders: {exact_orders + approx_orders:,} / {int(meta_row['total_orders']):,} ({(exact_orders+approx_orders)/int(meta_row['total_orders'])*100:.2f}%) across {len(sorted_pins):,} pincodes")

    # === [5/5] FY27 Plan vs Actual (Marketplace & Non-Marketplace) ===
    print("[5/5] Querying FY27 Marketplace & Non-Marketplace Actuals for Plan vs Actual dashboard...")
    sql_mp_act = f"""
    WITH mp_lines AS (
      SELECT
        FORMAT_DATE('%Y-%m', invoice_date) AS month_key,
        CASE
          WHEN TRIM(city) IN ('Bangalore', 'Hyderabad', 'Chennai', 'Mumbai', 'Pune', 'Delhi') THEN TRIM(city)
          ELSE 'Rest of India'
        END AS city,
        IF(REGEXP_CONTAINS(UPPER(TRIM(lead_source)), r'^FLIPKART'), 'Flipkart', 'Amazon') AS platform,
        LAST_VALUE(NULLIF(TRIM(COALESCE(voucher_no, '')), '') IGNORE NULLS) OVER (
          PARTITION BY data_source, FORMAT_DATE('%Y-%m', invoice_date)
          ORDER BY s_no
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS ff_voucher_no,
        TRIM(COALESCE(voucher_type, '')) AS voucher_type,
        CAST(COALESCE(invoice_total, 0) AS FLOAT64) AS inv
      FROM `{VIEW_FQN}`
      WHERE invoice_date BETWEEN DATE '2026-04-01' AND DATE '2027-03-31'
        AND UPPER(TRIM(COALESCE(lead_source, ''))) IN ('AMAZON', 'FLIPKART', 'FLIPKART OLD BATTERY')
    )
    SELECT
      month_key, city, platform,
      ROUND(SUM(inv), 2) AS gmv,
      COUNT(DISTINCT CONCAT(voucher_type, '||', COALESCE(ff_voucher_no, ''))) AS orders
    FROM mp_lines
    GROUP BY 1, 2, 3
    ORDER BY 1, 2, 3
    """
    mp_act_rows = run_bq_query(sql_mp_act, max_rows=5000)

    sql_nonmp_act = f"""
    WITH base AS (
      SELECT
        FORMAT_DATE('%Y-%m', invoice_date) AS month_key,
        CASE
          WHEN TRIM(city) = 'Bangalore Store' THEN 'Bangalore'
          WHEN TRIM(city) IN ('Bangalore', 'Hyderabad', 'Chennai', 'Mumbai', 'Pune', 'Delhi') THEN TRIM(city)
          ELSE 'Rest of India'
        END AS city,
        CASE
          WHEN TRIM(city) = 'Bangalore Store' THEN 'Store'
          WHEN LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%old%' AND LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%b2b%' THEN 'B2B'
          WHEN LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%old%' THEN 'B2C'
          WHEN UPPER(TRIM(COALESCE(category_segment,''))) = 'B2B' THEN 'B2B'
          WHEN UPPER(TRIM(COALESCE(category_segment,''))) = 'B2C' THEN 'B2C'
          ELSE 'Other'
        END AS seg,
        CASE
          WHEN TRIM(city) = 'Bangalore Store' THEN 'Store'
          WHEN LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%old%' AND LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%battery%' THEN 'Old Battery'
          WHEN LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%old%' AND LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%tyre%' THEN 'Old Tyre'
          WHEN LOWER(TRIM(COALESCE(category_segment,''))) LIKE '%old%' THEN 'Others'
          WHEN UPPER(TRIM(COALESCE(vehicle_category,''))) = 'TYRE' THEN 'Tyre'
          WHEN UPPER(TRIM(COALESCE(vehicle_category,''))) = 'BATTERY' THEN 'Battery'
          WHEN UPPER(TRIM(COALESCE(vehicle_category,''))) = 'ALLOYS' THEN 'Alloy'
          ELSE 'Others'
        END AS prod,
        CASE
          WHEN UPPER(TRIM(COALESCE(product_segment,''))) = '2W' THEN '2W'
          WHEN UPPER(TRIM(COALESCE(product_segment,''))) = 'PCR' THEN 'PCR'
          ELSE 'Other'
        END AS veh,
        LAST_VALUE(NULLIF(TRIM(COALESCE(voucher_no, '')), '') IGNORE NULLS) OVER (
          PARTITION BY data_source, FORMAT_DATE('%Y-%m', invoice_date)
          ORDER BY s_no
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS ff_voucher_no,
        TRIM(COALESCE(voucher_type, '')) AS voucher_type,
        CAST(COALESCE(invoice_total, 0) AS FLOAT64) AS inv
      FROM `{VIEW_FQN}`
      WHERE invoice_date BETWEEN DATE '2026-04-01' AND DATE '2027-03-31'
        AND UPPER(TRIM(COALESCE(lead_source, ''))) NOT IN ('AMAZON', 'FLIPKART', 'FLIPKART OLD BATTERY')
        AND LOWER(COALESCE(voucher_type, '')) NOT LIKE '%inter branch%'
        AND LOWER(COALESCE(voucher_type, '')) NOT LIKE '%intra branch%'
        AND LOWER(COALESCE(category_segment, '')) NOT LIKE 'inter%'
        AND LOWER(COALESCE(category_segment, '')) NOT LIKE '%claim%'
        AND LOWER(COALESCE(voucher_type, '')) NOT LIKE '%jrnl%'
    ),
    classified AS (
      SELECT
        month_key, city, seg, prod,
        CASE
          WHEN seg = 'Store' THEN 'Store'
          WHEN seg = 'B2C' AND prod = 'Tyre' AND veh = '2W' THEN 'B2C 2W Tyre'
          WHEN seg = 'B2C' AND prod = 'Tyre' THEN 'B2C PCR Tyre'
          WHEN seg = 'B2C' AND prod = 'Battery' AND veh = '2W' THEN 'B2C 2W Battery'
          WHEN seg = 'B2C' AND prod = 'Battery' THEN 'B2C PCR Battery'
          WHEN seg = 'B2C' AND prod = 'Alloy' THEN 'B2C Alloys'
          WHEN seg = 'B2C' AND prod = 'Old Tyre' THEN 'B2C OLD Tyre'
          WHEN seg = 'B2C' AND prod = 'Old Battery' THEN 'B2C OLD Battery'
          WHEN seg = 'B2B' AND prod = 'Tyre' AND veh = '2W' THEN 'B2B 2W Tyre'
          WHEN seg = 'B2B' AND prod = 'Tyre' THEN 'B2B PCR Tyre'
          WHEN seg = 'B2B' AND prod = 'Battery' AND veh = '2W' THEN 'B2B 2W Battery'
          WHEN seg = 'B2B' AND prod = 'Battery' THEN 'B2B PCR Battery'
          WHEN seg = 'B2B' AND prod = 'Old Battery' THEN 'B2B OLD Battery'
          ELSE 'Others'
        END AS subline,
        voucher_type, ff_voucher_no, inv
      FROM base
    )
    SELECT
      month_key, city, seg, prod, subline,
      ROUND(SUM(inv), 2) AS gmv,
      COUNT(DISTINCT CONCAT(voucher_type, '||', COALESCE(ff_voucher_no, ''))) AS orders
    FROM classified
    GROUP BY 1, 2, 3, 4, 5
    ORDER BY 1, 2, 3, 5
    """
    nonmp_act_rows = run_bq_query(sql_nonmp_act, max_rows=20000)

    # Also pull distinct Pan-India / City B2C & Store Orders (to avoid double counting vouchers across products)
    sql_orders_rollup = f"""
    WITH base AS (
      SELECT
        FORMAT_DATE('%Y-%m', invoice_date) AS month_key,
        CASE
          WHEN TRIM(city) = 'Bangalore Store' THEN 'Bangalore'
          WHEN TRIM(city) IN ('Bangalore', 'Hyderabad', 'Chennai', 'Mumbai', 'Pune', 'Delhi') THEN TRIM(city)
          ELSE 'Rest of India'
        END AS city,
        IF(UPPER(TRIM(COALESCE(lead_source, ''))) IN ('AMAZON', 'FLIPKART', 'FLIPKART OLD BATTERY'), 'Marketplace', 'Non-Marketplace') AS ch_grp,
        CASE
          WHEN TRIM(city) = 'Bangalore Store' THEN 'Store'
          WHEN UPPER(TRIM(COALESCE(category_segment,''))) = 'B2B' THEN 'B2B'
          WHEN UPPER(TRIM(COALESCE(category_segment,''))) = 'B2C' THEN 'B2C'
          ELSE 'Other'
        END AS seg,
        LAST_VALUE(NULLIF(TRIM(COALESCE(voucher_no, '')), '') IGNORE NULLS) OVER (
          PARTITION BY data_source, FORMAT_DATE('%Y-%m', invoice_date)
          ORDER BY s_no
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS ff_voucher_no,
        TRIM(COALESCE(voucher_type, '')) AS voucher_type
      FROM `{VIEW_FQN}`
      WHERE invoice_date BETWEEN DATE '2026-04-01' AND DATE '2027-03-31'
        AND LOWER(COALESCE(voucher_type, '')) NOT LIKE '%inter branch%'
        AND LOWER(COALESCE(voucher_type, '')) NOT LIKE '%intra branch%'
        AND LOWER(COALESCE(category_segment, '')) NOT LIKE 'inter%'
        AND LOWER(COALESCE(category_segment, '')) NOT LIKE '%claim%'
        AND LOWER(COALESCE(voucher_type, '')) NOT LIKE '%jrnl%'
        AND LOWER(COALESCE(voucher_type, '')) NOT LIKE '%credit note%'
    )
    SELECT
      month_key, city, ch_grp, seg,
      COUNT(DISTINCT CONCAT(voucher_type, '||', COALESCE(ff_voucher_no, ''))) AS orders
    FROM base
    GROUP BY 1, 2, 3, 4
    """
    orders_rollup_rows = run_bq_query(sql_orders_rollup, max_rows=5000)

    aop_path = os.path.join(ASSETS_DIR, "aop_fy27.json")
    with open(aop_path, "r", encoding="utf-8") as f:
        aop_cfg = json.load(f)

    mp_ytd = sum(float(r["gmv"]) for r in mp_act_rows)
    nonmp_ytd = sum(float(r["gmv"]) for r in nonmp_act_rows)
    print(f"  FY27 YTD Actuals thru {max_date_str} -> Marketplace: ₹{mp_ytd:,.0f} ({len(mp_act_rows)} rows) | Non-Marketplace: ₹{nonmp_ytd:,.0f} ({len(nonmp_act_rows)} rows)")

    aop_payload = {
        "dataThrough": max_date_str,
        "dataThroughDisp": max_date_disp,
        "syncedAt": synced_at,
        "source": f"BigQuery · {VIEW_FQN}",
        "aop": aop_cfg,
        "mpActuals": [
            [r["month_key"], r["city"], r["platform"], round(float(r["gmv"]), 2), int(r["orders"])]
            for r in mp_act_rows
        ],
        "nonMpActuals": [
            [r["month_key"], r["city"], r["seg"], r["prod"], r["subline"], round(float(r["gmv"]), 2), int(r["orders"])]
            for r in nonmp_act_rows
        ],
        "orderCounts": [
            [r["month_key"], r["city"], r["ch_grp"], r["seg"], int(r["orders"])]
            for r in orders_rollup_rows
        ]
    }
    aop_payload_json = json.dumps(aop_payload, separators=(",", ":"), ensure_ascii=False)
    print(f"  AOP dashboard payload size: {len(aop_payload_json)/1024:.1f} KB")

    with open(os.path.join(ASSETS_DIR, "leaflet.css"), "r", encoding="utf-8") as f:
        leaflet_css = f.read()
    with open(os.path.join(ASSETS_DIR, "leaflet.js"), "r", encoding="utf-8") as f:
        leaflet_js = f.read()
    with open(os.path.join(ASSETS_DIR, "leaflet-heat.js"), "r", encoding="utf-8") as f:
        leaflet_heat_js = f.read()
    with open(os.path.join(ASSETS_DIR, "Leaflet.GoogleMutant.js"), "r", encoding="utf-8") as f:
        google_mutant_js = f.read()
    with open(TEMPLATE_PATH, "r", encoding="utf-8") as f:
        tpl = f.read()

    html = (
        tpl
        .replace("__LEAFLET_CSS__", leaflet_css)
        .replace("__LEAFLET_JS__", leaflet_js)
        .replace("__LEAFLET_HEAT_JS__", leaflet_heat_js)
        .replace("__GOOGLE_MUTANT_JS__", google_mutant_js)
        .replace("__PAYLOAD_JSON__", payload_json)
        .replace("__AOP_PAYLOAD_JSON__", aop_payload_json)
    )

    with open(OUT_INDEX, "w", encoding="utf-8") as f:
        f.write(html)
    print(f"  Wrote {OUT_INDEX} ({os.path.getsize(OUT_INDEX)/1024/1024:.2f} MB)")

    if os.path.isdir(os.path.dirname(PARENT_MIRROR)) and not os.environ.get("CI"):
        shutil.copy2(OUT_INDEX, PARENT_MIRROR)
        print(f"  Mirrored to {PARENT_MIRROR}")


if __name__ == "__main__":
    main()
