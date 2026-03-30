"""
Mintegral Advertiser → BigQuery  ·  COMPLETE PIPELINE
======================================================
Pulls everything from Mintegral Advertiser API (adv.mintegral.com)

Auth: Headers — access-key, token=md5(api_key+md5(timestamp)), timestamp
API: Two-step for reporting — type=1 to generate, type=2 to download
     Direct GET for structure endpoints

Tables:
  REPORTING (7):
  1. adv_performance_daily     — daily totals
  2. adv_by_campaign           — by campaign
  3. adv_by_offer              — by offer
  4. adv_by_location           — by country
  5. adv_by_creative           — by creative
  6. adv_by_adtype             — by ad type
  7. adv_by_package            — by publisher app

  STRUCTURE (5):
  8.  campaigns                — all campaigns + settings
  9.  offers                   — all offers + bids + budgets
  10. creatives                — all uploaded creatives
  11. audiences                — custom audience lists
  12. account_balance          — account balance history
"""

import os, json, logging, hashlib, requests, time, io, csv
from datetime import datetime, timedelta
from google.cloud import bigquery
from google.oauth2 import service_account

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

MINTEGRAL_ADV_API_KEY    = os.environ["MINTEGRAL_ADV_API_KEY"]
MINTEGRAL_ADV_ACCESS_KEY = os.environ["MINTEGRAL_ADV_ACCESS_KEY"]
GCP_PROJECT              = os.environ["GCP_PROJECT"]
BQ_DATASET               = os.environ.get("BQ_DATASET", "mintegral_adv_data")
GCP_CREDENTIALS_JSON     = os.environ["GCP_CREDENTIALS_JSON"]
LOOKBACK_DAYS            = int(os.environ.get("LOOKBACK_DAYS", "7"))

REPORT_BASE_URL    = "https://ss-api.mintegral.com/api/v2/reports/data"
STRUCTURE_BASE_URL = "https://ss-api.mintegral.com"

# ─── BQ SCHEMAS ───────────────────────────────────────────────────────────────
def base_kpi():
    return [
        bigquery.SchemaField("impression",   "INTEGER"),
        bigquery.SchemaField("click",        "INTEGER"),
        bigquery.SchemaField("conversion",   "INTEGER"),
        bigquery.SchemaField("spend",        "FLOAT"),
        bigquery.SchemaField("ecpm",         "FLOAT"),
        bigquery.SchemaField("cpc",          "FLOAT"),
        bigquery.SchemaField("ctr",          "FLOAT"),
        bigquery.SchemaField("cvr",          "FLOAT"),
        bigquery.SchemaField("ivr",          "FLOAT"),
        bigquery.SchemaField("cpi",          "FLOAT"),
    ]

SCHEMAS = {
    "adv_performance_daily": [
        bigquery.SchemaField("date",         "DATE"),
        *base_kpi(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    "adv_by_campaign": [
        bigquery.SchemaField("date",             "DATE"),
        bigquery.SchemaField("campaign_id",      "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi(),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "adv_by_offer": [
        bigquery.SchemaField("date",             "DATE"),
        bigquery.SchemaField("offer_id",         "STRING"),
        bigquery.SchemaField("offer_name",       "STRING"),
        bigquery.SchemaField("offer_uuid",       "STRING"),
        bigquery.SchemaField("campaign_id",      "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi(),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "adv_by_location": [
        bigquery.SchemaField("date",             "DATE"),
        bigquery.SchemaField("location",         "STRING"),
        bigquery.SchemaField("campaign_id",      "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi(),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "adv_by_creative": [
        bigquery.SchemaField("date",             "DATE"),
        bigquery.SchemaField("creative_id",      "STRING"),
        bigquery.SchemaField("creative_name",    "STRING"),
        bigquery.SchemaField("campaign_id",      "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi(),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "adv_by_adtype": [
        bigquery.SchemaField("date",             "DATE"),
        bigquery.SchemaField("ad_type",          "STRING"),
        bigquery.SchemaField("campaign_id",      "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi(),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "adv_by_package": [
        bigquery.SchemaField("date",         "DATE"),
        bigquery.SchemaField("package_name", "STRING"),
        bigquery.SchemaField("sub_id",       "STRING"),
        bigquery.SchemaField("campaign_id",  "STRING"),
        *base_kpi(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    # ── Structure Tables ──────────────────────────────────────────────────────
    "campaigns": [
        bigquery.SchemaField("campaign_id",      "STRING"),
        bigquery.SchemaField("campaign_name",    "STRING"),
        bigquery.SchemaField("status",           "STRING"),
        bigquery.SchemaField("budget",           "FLOAT"),
        bigquery.SchemaField("daily_budget",     "FLOAT"),
        bigquery.SchemaField("bid_type",         "STRING"),
        bigquery.SchemaField("target_goal",      "STRING"),
        bigquery.SchemaField("created_time",     "STRING"),
        bigquery.SchemaField("updated_time",     "STRING"),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "offers": [
        bigquery.SchemaField("offer_id",         "STRING"),
        bigquery.SchemaField("offer_name",       "STRING"),
        bigquery.SchemaField("campaign_id",      "STRING"),
        bigquery.SchemaField("package_name",     "STRING"),
        bigquery.SchemaField("platform",         "STRING"),
        bigquery.SchemaField("status",           "STRING"),
        bigquery.SchemaField("bid",              "FLOAT"),
        bigquery.SchemaField("budget",           "FLOAT"),
        bigquery.SchemaField("daily_budget",     "FLOAT"),
        bigquery.SchemaField("target_countries", "STRING"),
        bigquery.SchemaField("bid_type",         "STRING"),
        bigquery.SchemaField("optimization_goal","STRING"),
        bigquery.SchemaField("tracking_url",     "STRING"),
        bigquery.SchemaField("preview_url",      "STRING"),
        bigquery.SchemaField("created_time",     "STRING"),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "creatives": [
        bigquery.SchemaField("creative_id",      "STRING"),
        bigquery.SchemaField("creative_name",    "STRING"),
        bigquery.SchemaField("creative_type",    "STRING"),
        bigquery.SchemaField("width",            "INTEGER"),
        bigquery.SchemaField("height",           "INTEGER"),
        bigquery.SchemaField("duration",         "INTEGER"),
        bigquery.SchemaField("file_size",        "INTEGER"),
        bigquery.SchemaField("status",           "STRING"),
        bigquery.SchemaField("url",              "STRING"),
        bigquery.SchemaField("created_time",     "STRING"),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "audiences": [
        bigquery.SchemaField("audience_id",      "STRING"),
        bigquery.SchemaField("audience_name",    "STRING"),
        bigquery.SchemaField("audience_type",    "STRING"),
        bigquery.SchemaField("status",           "STRING"),
        bigquery.SchemaField("user_count",       "INTEGER"),
        bigquery.SchemaField("created_time",     "STRING"),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
    "account_balance": [
        bigquery.SchemaField("date",             "DATE"),
        bigquery.SchemaField("balance",          "FLOAT"),
        bigquery.SchemaField("currency",         "STRING"),
        bigquery.SchemaField("credit_limit",     "FLOAT"),
        bigquery.SchemaField("_ingested_at",     "TIMESTAMP"),
    ],
}

# ─── AUTH HELPERS ─────────────────────────────────────────────────────────────
def safe_float(v):
    try: return float(v) if v not in (None,"","-","N/A") else None
    except: return None

def safe_int(v):
    try: return int(float(v)) if v not in (None,"","-","N/A") else None
    except: return None

def now_ts(): return datetime.utcnow().isoformat()

def make_token(ts):
    inner = hashlib.md5(str(ts).encode()).hexdigest()
    return hashlib.md5((MINTEGRAL_ADV_API_KEY + inner).encode()).hexdigest()

def get_headers():
    ts    = int(time.time())
    return {
        "access-key": MINTEGRAL_ADV_ACCESS_KEY,
        "token":      make_token(ts),
        "timestamp":  str(ts),
    }

def parse_date(d):
    s = str(d)
    if len(s) == 8:
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s

def build_kpi(r):
    spend = safe_float(r.get("Spend")) or 0.0
    convs = safe_int(r.get("Conversion")) or 0
    return {
        "impression":  safe_int(r.get("Impression")),
        "click":       safe_int(r.get("Click")),
        "conversion":  convs,
        "spend":       spend,
        "ecpm":        safe_float(r.get("Ecpm")),
        "cpc":         safe_float(r.get("Cpc")),
        "ctr":         safe_float(r.get("Ctr")),
        "cvr":         safe_float(r.get("Cvr")),
        "ivr":         safe_float(r.get("Ivr")),
        "cpi":         round(spend/convs, 4) if convs else None,
    }

# ─── REPORTING API (two-step async) ───────────────────────────────────────────
def fetch_adv_report(start_date, end_date, dimension_option):
    params = {
        "start_time":       str(start_date),
        "end_time":         str(end_date),
        "dimension_option": dimension_option,
        "time_granularity": "daily",
        "timezone":         "+0",
        "type":             1,
    }
    log.info(f"  Generating: {dimension_option or 'daily'} {start_date}→{end_date}")
    max_wait = 300  # 5 minutes — large datasets take longer
    waited   = 0
    while waited < max_wait:
        headers = get_headers()
        resp    = requests.get(REPORT_BASE_URL, params=params, headers=headers, timeout=60)
        data    = resp.json()
        code    = data.get("code")
        if code == 200:
            break
        elif code in (201, 202):
            log.info(f"  Waiting for data generation (code={code})...")
            time.sleep(10)
            waited += 10
        else:
            log.warning(f"  API error: {data}")
            return []
    if waited >= max_wait:
        log.warning(f"  Timeout waiting for data")
        return []
    params["type"] = 2
    headers = get_headers()
    resp    = requests.get(REPORT_BASE_URL, params=params, headers=headers, timeout=120)
    if resp.status_code != 200:
        log.warning(f"  Download failed: {resp.status_code}")
        return []
    text = resp.text.strip()
    if not text: return []
    try:
        rows = list(csv.DictReader(io.StringIO(text)))
        log.info(f"  Downloaded {len(rows)} rows")
        return rows
    except Exception as e:
        log.warning(f"  CSV parse error: {e}")
        return []

def fetch_in_chunks(dimension_option, start_date, end_date):
    all_rows = []
    current  = start_date
    while current <= end_date:
        chunk_end = min(current + timedelta(days=6), end_date)
        rows = fetch_adv_report(current, chunk_end, dimension_option)
        all_rows.extend(rows)
        current = chunk_end + timedelta(days=1)
    return all_rows

def get_date_range():
    end   = datetime.utcnow().date() - timedelta(days=1)
    start = end - timedelta(days=LOOKBACK_DAYS - 1)
    return start, end

# ─── STRUCTURE API (direct GET) ───────────────────────────────────────────────
def structure_get(path, params=None):
    """Direct GET for structure endpoints."""
    url     = f"{STRUCTURE_BASE_URL}{path}"
    headers = get_headers()
    p       = {"page": 1, "per_page": 500}
    if params: p.update(params)
    all_data = []
    while True:
        try:
            resp = requests.get(url, params=p, headers=headers, timeout=60)
            data = resp.json()
            if data.get("code") not in (200, "200"):
                log.warning(f"  API error on {path}: {data.get('msg')}")
                break
            items = data.get("data", {})
            if isinstance(items, dict):
                items = items.get("list") or items.get("data") or items.get("lists") or []
            if not items: break
            all_data.extend(items)
            page_count = data.get("data", {}).get("page_count", 1) if isinstance(data.get("data"), dict) else 1
            if p["page"] >= page_count: break
            p["page"] += 1
            time.sleep(0.5)
        except Exception as e:
            log.warning(f"  Request error: {e}")
            break
    return all_data

# ─── REPORTING FETCH FUNCTIONS ────────────────────────────────────────────────
def fetch_adv_performance_daily():
    log.info("Fetching Advertiser Performance Daily...")
    start, end = get_date_range()
    rows = []
    # Daily total has no dimension — Date field comes back empty
    # Fetch day by day instead to get proper dates
    current = start
    while current <= end:
        chunk_end = min(current + timedelta(days=6), end)
        for r in fetch_adv_report(current, chunk_end, ""):
            date_val = r.get("Date") or r.get("date") or str(current)
            if not date_val or date_val == "":
                date_val = str(current)
            rows.append({
                "date": parse_date(date_val),
                **build_kpi(r),
                "_ingested_at": now_ts(),
            })
        current = chunk_end + timedelta(days=1)
    return rows

def fetch_adv_by_campaign():
    log.info("Fetching Advertiser by Campaign...")
    start, end = get_date_range()
    rows = []
    for r in fetch_in_chunks("Campaign,CampaignPackage", start, end):
        rows.append({
            "date":             parse_date(r.get("Date", "")),
            "campaign_id":      str(r.get("Campaign Id", "")),
            "campaign_package": r.get("Campaign Package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_offer():
    log.info("Fetching Advertiser by Offer...")
    start, end = get_date_range()
    rows = []
    for r in fetch_in_chunks("Offer,Campaign,CampaignPackage", start, end):
        rows.append({
            "date":             parse_date(r.get("Date", "")),
            "offer_id":         str(r.get("Offer Id", "")),
            "offer_name":       r.get("Offer Name"),
            "offer_uuid":       r.get("Offer Uuid"),
            "campaign_id":      str(r.get("Campaign Id", "")),
            "campaign_package": r.get("Campaign Package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_location():
    log.info("Fetching Advertiser by Location...")
    start, end = get_date_range()
    rows = []
    for r in fetch_in_chunks("Location,Campaign,CampaignPackage", start, end):
        rows.append({
            "date":             parse_date(r.get("Date", "")),
            "location":         r.get("Location"),
            "campaign_id":      str(r.get("Campaign Id", "")),
            "campaign_package": r.get("Campaign Package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_creative():
    log.info("Fetching Advertiser by Creative...")
    start, end = get_date_range()
    rows = []
    for r in fetch_in_chunks("Creative,Campaign,CampaignPackage", start, end):
        rows.append({
            "date":             parse_date(r.get("Date", "")),
            "creative_id":      str(r.get("Creative Id", "")),
            "creative_name":    r.get("Creative Name"),
            "campaign_id":      str(r.get("Campaign Id", "")),
            "campaign_package": r.get("Campaign Package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_adtype():
    log.info("Fetching Advertiser by Ad Type...")
    start, end = get_date_range()
    rows = []
    for r in fetch_in_chunks("AdType,Campaign,CampaignPackage", start, end):
        rows.append({
            "date":             parse_date(r.get("Date", "")),
            "ad_type":          r.get("Ad Type"),
            "campaign_id":      str(r.get("Campaign Id", "")),
            "campaign_package": r.get("Campaign Package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_package():
    log.info("Fetching Advertiser by Publisher Package...")
    start, end = get_date_range()
    rows = []
    for r in fetch_in_chunks("Package,Sub,Campaign", start, end):
        rows.append({
            "date":         parse_date(r.get("Date", "")),
            "package_name": r.get("Package Name"),
            "sub_id":       r.get("Sub Id"),
            "campaign_id":  str(r.get("Campaign Id", "")),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

# ─── STRUCTURE FETCH FUNCTIONS ────────────────────────────────────────────────
def fetch_campaigns():
    log.info("Fetching Campaign List...")
    items = structure_get("/api/open/v1/campaigns")
    rows  = []
    for c in items:
        rows.append({
            "campaign_id":   str(c.get("id", "")),
            "campaign_name": c.get("name"),
            "status":        str(c.get("status", "")),
            "budget":        safe_float(c.get("budget")),
            "daily_budget":  safe_float(c.get("daily_budget")),
            "bid_type":      str(c.get("bid_type", "")),
            "target_goal":   str(c.get("target_goal", "")),
            "created_time":  str(c.get("created_time", "")),
            "updated_time":  str(c.get("updated_time", "")),
            "_ingested_at":  now_ts(),
        })
    log.info(f"  Fetched {len(rows)} campaigns")
    return rows

def fetch_offers():
    log.info("Fetching Offer List...")
    items = structure_get("/api/open/v1/offers")
    rows  = []
    for o in items:
        geo = o.get("geo") or []
        rows.append({
            "offer_id":          str(o.get("id", "")),
            "offer_name":        o.get("name"),
            "campaign_id":       str(o.get("campaign_id", "")),
            "package_name":      o.get("package_name"),
            "platform":          o.get("platform"),
            "status":            str(o.get("status", "")),
            "bid":               safe_float(o.get("bid")),
            "budget":            safe_float(o.get("budget")),
            "daily_budget":      safe_float(o.get("daily_budget")),
            "target_countries":  ",".join(geo) if isinstance(geo, list) else str(geo),
            "bid_type":          str(o.get("bid_type", "")),
            "optimization_goal": str(o.get("opt_target_type", "")),
            "tracking_url":      o.get("tracking_url"),
            "preview_url":       o.get("preview_url"),
            "created_time":      str(o.get("created_time", "")),
            "_ingested_at":      now_ts(),
        })
    log.info(f"  Fetched {len(rows)} offers")
    return rows

def fetch_creatives():
    log.info("Fetching Creative List...")
    items = structure_get("/api/open/v1/creatives")
    rows  = []
    for c in items:
        rows.append({
            "creative_id":   str(c.get("id", "")),
            "creative_name": c.get("name"),
            "creative_type": str(c.get("type", "")),
            "width":         safe_int(c.get("width")),
            "height":        safe_int(c.get("height")),
            "duration":      safe_int(c.get("duration")),
            "file_size":     safe_int(c.get("file_size")),
            "status":        str(c.get("status", "")),
            "url":           c.get("url"),
            "created_time":  str(c.get("created_time", "")),
            "_ingested_at":  now_ts(),
        })
    log.info(f"  Fetched {len(rows)} creatives")
    return rows

def fetch_audiences():
    log.info("Fetching Audience List...")
    items = structure_get("/api/open/v1/audience/list")
    rows  = []
    for a in items:
        rows.append({
            "audience_id":   str(a.get("id", "")),
            "audience_name": a.get("name"),
            "audience_type": str(a.get("type", "")),
            "status":        str(a.get("status", "")),
            "user_count":    safe_int(a.get("user_count")),
            "created_time":  str(a.get("created_time", "")),
            "_ingested_at":  now_ts(),
        })
    log.info(f"  Fetched {len(rows)} audiences")
    return rows

def fetch_account_balance():
    log.info("Fetching Account Balance...")
    headers = get_headers()
    rows    = []
    try:
        resp = requests.get(
            f"{STRUCTURE_BASE_URL}/api/open/v1/account/balance",
            headers=headers, timeout=30
        ).json()
        if resp.get("code") in (200, "200"):
            data = resp.get("data", {})
            rows.append({
                "date":         str(datetime.utcnow().date()),
                "balance":      safe_float(data.get("balance")),
                "currency":     data.get("currency", "USD"),
                "credit_limit": safe_float(data.get("credit_limit")),
                "_ingested_at": now_ts(),
            })
    except Exception as e:
        log.warning(f"  Balance error: {e}")
    return rows

# ─── BQ HELPERS ───────────────────────────────────────────────────────────────
def get_bq_client():
    creds = service_account.Credentials.from_service_account_info(
        json.loads(GCP_CREDENTIALS_JSON),
        scopes=["https://www.googleapis.com/auth/cloud-platform"])
    return bigquery.Client(project=GCP_PROJECT, credentials=creds)

def ensure_dataset(client):
    try: client.get_dataset(BQ_DATASET)
    except Exception:
        log.info(f"Creating dataset {BQ_DATASET}")
        client.create_dataset(bigquery.Dataset(f"{GCP_PROJECT}.{BQ_DATASET}"))

def ensure_table(client, name):
    ref = client.dataset(BQ_DATASET).table(name)
    try: client.get_table(ref)
    except Exception:
        log.info(f"Creating table {name}")
        client.create_table(bigquery.Table(ref, schema=SCHEMAS[name]))

def load_to_bq(client, name, rows):
    if not rows: log.info(f"  No rows for {name}"); return
    table_ref    = f"{GCP_PROJECT}.{BQ_DATASET}.{name}"
    BATCH_SIZE   = 200
    total_errors = []
    for i in range(0, len(rows), BATCH_SIZE):
        batch = rows[i:i+BATCH_SIZE]
        try:
            errs = client.insert_rows_json(table_ref, batch)
            if errs: total_errors.extend(errs[:2])
        except Exception as e:
            log.error(f"  Batch {i} failed: {e}")
    if total_errors: log.error(f"BQ errors [{name}]: {total_errors[:2]}")
    else: log.info(f"  ✅ {len(rows):,} rows → {name}")

# ─── MAIN ──────────────────────────────────────────────────────────────────────
def main():
    log.info("🚀 Mintegral Advertiser → BigQuery COMPLETE sync")
    log.info(f"   Lookback: {LOOKBACK_DAYS} days")

    bq = get_bq_client()
    ensure_dataset(bq)
    for t in SCHEMAS:
        ensure_table(bq, t)

    log.info("── Reporting (parallel) ──")
    from concurrent.futures import ThreadPoolExecutor, as_completed

    report_tasks = {
        "adv_performance_daily": fetch_adv_performance_daily,
        "adv_by_campaign":       fetch_adv_by_campaign,
        "adv_by_offer":          fetch_adv_by_offer,
        "adv_by_location":       fetch_adv_by_location,
        "adv_by_creative":       fetch_adv_by_creative,
        "adv_by_adtype":         fetch_adv_by_adtype,
        "adv_by_package":        fetch_adv_by_package,
    }

    results = {}
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(fn): name for name, fn in report_tasks.items()}
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = future.result()
                log.info(f"  Finished fetching {name}: {len(results[name])} rows")
            except Exception as e:
                log.error(f"  Failed {name}: {e}")
                results[name] = []

    for name, rows in results.items():
        load_to_bq(bq, name, rows)

    log.info("── Structure ──")
    load_to_bq(bq, "campaigns",       fetch_campaigns())
    load_to_bq(bq, "offers",          fetch_offers())
    load_to_bq(bq, "creatives",       fetch_creatives())
    load_to_bq(bq, "audiences",       fetch_audiences())
    load_to_bq(bq, "account_balance", fetch_account_balance())

    log.info("✅ Mintegral Advertiser sync complete! 12 tables loaded.")

if __name__ == "__main__":
    main()
