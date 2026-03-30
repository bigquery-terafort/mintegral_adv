"""
Mintegral Advertiser → BigQuery  ·  COMPLETE PIPELINE
======================================================
Pulls everything from Mintegral Advertiser API (adv.mintegral.com)

Auth: Headers — access-key, token=md5(api_key+md5(timestamp)), timestamp
API: Two-step — type=1 to generate data, type=2 to download
Limit: max 7 days per request, max 180 days back

Tables:
  1. adv_performance_daily        — daily spend/installs/conversions
  2. adv_by_campaign              — performance by campaign
  3. adv_by_offer                 — performance by offer (most granular campaign unit)
  4. adv_by_location              — performance by country
  5. adv_by_creative              — performance by creative
  6. adv_by_adtype                — performance by ad type
  7. adv_by_package               — performance by publisher app (source app)
"""

import os, json, logging, hashlib, requests, time, io, csv
from datetime import datetime, timedelta
from google.cloud import bigquery
from google.oauth2 import service_account

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

MINTEGRAL_ADV_API_KEY    = os.environ["MINTEGRAL_ADV_API_KEY"]    # Account → Basic Information → API Key
MINTEGRAL_ADV_ACCESS_KEY = os.environ["MINTEGRAL_ADV_ACCESS_KEY"] # Account → Basic Information → Access Key
GCP_PROJECT              = os.environ["GCP_PROJECT"]
BQ_DATASET               = os.environ.get("BQ_DATASET", "mintegral_adv_data")
GCP_CREDENTIALS_JSON     = os.environ["GCP_CREDENTIALS_JSON"]
LOOKBACK_DAYS            = int(os.environ.get("LOOKBACK_DAYS", "30"))

BASE_URL = "https://ss-api.mintegral.com/api/v2/reports/data"

# ─── BQ SCHEMAS ───────────────────────────────────────────────────────────────
def base_kpi_fields():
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
        *base_kpi_fields(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    "adv_by_campaign": [
        bigquery.SchemaField("date",         "DATE"),
        bigquery.SchemaField("campaign_id",  "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi_fields(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    "adv_by_offer": [
        bigquery.SchemaField("date",         "DATE"),
        bigquery.SchemaField("offer_id",     "STRING"),
        bigquery.SchemaField("offer_name",   "STRING"),
        bigquery.SchemaField("offer_uuid",   "STRING"),
        bigquery.SchemaField("campaign_id",  "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi_fields(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    "adv_by_location": [
        bigquery.SchemaField("date",         "DATE"),
        bigquery.SchemaField("location",     "STRING"),
        bigquery.SchemaField("campaign_id",  "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi_fields(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    "adv_by_creative": [
        bigquery.SchemaField("date",         "DATE"),
        bigquery.SchemaField("creative_id",  "STRING"),
        bigquery.SchemaField("creative_name","STRING"),
        bigquery.SchemaField("campaign_id",  "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi_fields(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    "adv_by_adtype": [
        bigquery.SchemaField("date",         "DATE"),
        bigquery.SchemaField("ad_type",      "STRING"),
        bigquery.SchemaField("campaign_id",  "STRING"),
        bigquery.SchemaField("campaign_package", "STRING"),
        *base_kpi_fields(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
    "adv_by_package": [
        bigquery.SchemaField("date",         "DATE"),
        bigquery.SchemaField("package_name", "STRING"),
        bigquery.SchemaField("sub_id",       "STRING"),
        bigquery.SchemaField("campaign_id",  "STRING"),
        *base_kpi_fields(),
        bigquery.SchemaField("_ingested_at", "TIMESTAMP"),
    ],
}

# ─── HELPERS ──────────────────────────────────────────────────────────────────
def safe_float(v):
    try: return float(v) if v not in (None, "", "N/A", "-") else None
    except: return None

def safe_int(v):
    try: return int(float(v)) if v not in (None, "", "N/A", "-") else None
    except: return None

def now_ts(): return datetime.utcnow().isoformat()

def make_token(api_key, ts):
    """Token = md5(api_key + md5(timestamp))"""
    inner = hashlib.md5(str(ts).encode()).hexdigest()
    return hashlib.md5((api_key + inner).encode()).hexdigest()

def get_headers():
    ts    = int(time.time())
    token = make_token(MINTEGRAL_ADV_API_KEY, ts)
    return {
        "access-key": MINTEGRAL_ADV_ACCESS_KEY,
        "token":      token,
        "timestamp":  str(ts),
    }

def parse_date(d):
    s = str(d)
    if len(s) == 8:
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s

def build_kpi(r):
    spend   = safe_float(r.get("Spend")) or 0.0
    convs   = safe_int(r.get("Conversion")) or 0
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
        "cpi":         round(spend / convs, 4) if convs else None,
    }

# ─── MINTEGRAL ADVERTISER API ─────────────────────────────────────────────────
def fetch_adv_report(start_date, end_date, dimension_option):
    """
    Two-step API:
    1. POST type=1 to trigger data generation
    2. Poll until code=200, then GET type=2 to download CSV
    """
    params = {
        "start_time":       str(start_date),
        "end_time":         str(end_date),
        "dimension_option": dimension_option,
        "time_granularity": "daily",
        "timezone":         "+0",
        "type":             1,
    }

    log.info(f"  Generating report: {dimension_option} {start_date}→{end_date}")

    # Step 1 — trigger generation with retries
    max_wait = 120
    waited   = 0
    while waited < max_wait:
        headers = get_headers()
        resp    = requests.get(BASE_URL, params=params, headers=headers, timeout=60)
        data    = resp.json()
        code    = data.get("code")

        if code == 200:
            log.info(f"  Data ready! Downloading...")
            break
        elif code in (201, 202):
            log.info(f"  Waiting for data generation (code={code})...")
            time.sleep(10)
            waited += 10
        else:
            log.warning(f"  API error: {data}")
            return []

    if waited >= max_wait:
        log.warning(f"  Timeout waiting for data generation")
        return []

    # Step 2 — download CSV
    params["type"] = 2
    headers = get_headers()
    resp    = requests.get(BASE_URL, params=params, headers=headers, timeout=120)

    if resp.status_code != 200:
        log.warning(f"  Download failed: {resp.status_code} {resp.text[:200]}")
        return []

    text = resp.text.strip()
    if not text:
        return []

    try:
        rows = list(csv.DictReader(io.StringIO(text)))
        log.info(f"  Downloaded {len(rows)} rows")
        return rows
    except Exception as e:
        log.warning(f"  CSV parse error: {e}")
        return []

def fetch_in_chunks(dimension_option, start_date, end_date):
    """Chunk requests into 7-day windows per API limit."""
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
        batch = rows[i:i + BATCH_SIZE]
        try:
            errs = client.insert_rows_json(table_ref, batch)
            if errs: total_errors.extend(errs[:2])
        except Exception as e:
            log.error(f"  Batch {i} failed: {e}")
    if total_errors: log.error(f"BQ errors [{name}]: {total_errors[:2]}")
    else: log.info(f"  ✅ {len(rows):,} rows → {name}")

# ─── FETCH FUNCTIONS ──────────────────────────────────────────────────────────
def fetch_adv_performance_daily():
    log.info("Fetching Advertiser Performance Daily...")
    start, end = get_date_range()
    rows = []
    for r in fetch_in_chunks("", start, end):  # no dimension = just daily totals
        rows.append({
            "date": parse_date(r.get("Date", "")),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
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
    log.info("Fetching Advertiser by Location (Country)...")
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
    log.info("Fetching Advertiser by Publisher Package (source app)...")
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

# ─── MAIN ──────────────────────────────────────────────────────────────────────
def main():
    log.info("🚀 Mintegral Advertiser → BigQuery COMPLETE sync")
    log.info(f"   Lookback: {LOOKBACK_DAYS} days")

    bq = get_bq_client()
    ensure_dataset(bq)
    for t in SCHEMAS:
        ensure_table(bq, t)

    load_to_bq(bq, "adv_performance_daily", fetch_adv_performance_daily())
    load_to_bq(bq, "adv_by_campaign",       fetch_adv_by_campaign())
    load_to_bq(bq, "adv_by_offer",          fetch_adv_by_offer())
    load_to_bq(bq, "adv_by_location",       fetch_adv_by_location())
    load_to_bq(bq, "adv_by_creative",       fetch_adv_by_creative())
    load_to_bq(bq, "adv_by_adtype",         fetch_adv_by_adtype())
    load_to_bq(bq, "adv_by_package",        fetch_adv_by_package())

    log.info("✅ Mintegral Advertiser sync complete! 7 tables loaded.")

if __name__ == "__main__":
    main()
