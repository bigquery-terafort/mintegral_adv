"""
Mintegral Advertiser → BigQuery  ·  COMPLETE PIPELINE v2
=========================================================
Fixes vs v1:
  1. Replaced insert_rows_json (streaming) with load_table_from_json (batch load jobs)
     → No more streaming buffer — DELETE works immediately on next run
  2. Delete-before-insert for all reporting tables (date-based dedup)
  3. Truncate-before-load for all structure tables (current state replacement)
  4. account_balance truncated before each load (single-row table)

Auth: Headers — access-key, token=md5(api_key+md5(timestamp)), timestamp
Reporting API: Two-step async (type=1 generate, type=2 download CSV)
Structure API: Direct GET with pagination (limit 50 per page)

Tables (14 total):
  REPORTING (7):  adv_performance_daily, adv_by_campaign, adv_by_offer,
                  adv_by_location, adv_by_creative, adv_by_adtype, adv_by_package
  STRUCTURE (5):  campaigns, offers, creatives, audiences, account_balance
  EXTRA (2):      creative_sets, app_names
"""

import os, json, logging, hashlib, requests, time, io, csv
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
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

REPORT_URL = "https://ss-api.mintegral.com/api/v2/reports/data"
API_URL    = "https://ss-api.mintegral.com"

# ─── SCHEMAS ─────────────────────────────────────────────────────────────────
def kpi():
    return [
        bigquery.SchemaField("impression",  "INTEGER"),
        bigquery.SchemaField("click",       "INTEGER"),
        bigquery.SchemaField("conversion",  "INTEGER"),
        bigquery.SchemaField("spend",       "FLOAT"),
        bigquery.SchemaField("ecpm",        "FLOAT"),
        bigquery.SchemaField("cpc",         "FLOAT"),
        bigquery.SchemaField("ctr",         "FLOAT"),
        bigquery.SchemaField("cvr",         "FLOAT"),
        bigquery.SchemaField("ivr",         "FLOAT"),
        bigquery.SchemaField("cpi",         "FLOAT"),
    ]

SCHEMAS = {
    "adv_performance_daily": [
        bigquery.SchemaField("date",            "DATE"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_campaign": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_package","STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_offer": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("offer_id",        "STRING"),
        bigquery.SchemaField("offer_name",      "STRING"),
        bigquery.SchemaField("offer_uuid",      "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_package","STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_location": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("location",        "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_package","STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_creative": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("creative_id",     "STRING"),
        bigquery.SchemaField("creative_name",   "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_package","STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_adtype": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("ad_type",         "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_package","STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_package": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("package_name",    "STRING"),
        bigquery.SchemaField("sub_id",          "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "campaigns": [
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_name",   "STRING"),
        bigquery.SchemaField("package_name",    "STRING"),
        bigquery.SchemaField("platform",        "STRING"),
        bigquery.SchemaField("status",          "STRING"),
        bigquery.SchemaField("promotion_type",  "STRING"),
        bigquery.SchemaField("category",        "STRING"),
        bigquery.SchemaField("preview_url",     "STRING"),
        bigquery.SchemaField("maintain_by",     "STRING"),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "offers": [
        bigquery.SchemaField("offer_id",        "STRING"),
        bigquery.SchemaField("offer_name",      "STRING"),
        bigquery.SchemaField("offer_uuid",      "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_name",   "STRING"),
        bigquery.SchemaField("status",          "STRING"),
        bigquery.SchemaField("bid_type",        "STRING"),
        bigquery.SchemaField("bid_rate",        "FLOAT"),
        bigquery.SchemaField("country_code",    "STRING"),
        bigquery.SchemaField("start_time",      "STRING"),
        bigquery.SchemaField("end_time",        "STRING"),
        bigquery.SchemaField("tracking_method", "STRING"),
        bigquery.SchemaField("click_url",       "STRING"),
        bigquery.SchemaField("target_ad_type",  "STRING"),
        bigquery.SchemaField("currency",        "STRING"),
        bigquery.SchemaField("maintain_by",     "STRING"),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "creatives": [
        bigquery.SchemaField("creative_id",     "STRING"),
        bigquery.SchemaField("creative_name",   "STRING"),
        bigquery.SchemaField("creative_type",   "STRING"),
        bigquery.SchemaField("width",           "INTEGER"),
        bigquery.SchemaField("height",          "INTEGER"),
        bigquery.SchemaField("duration",        "INTEGER"),
        bigquery.SchemaField("file_size",       "INTEGER"),
        bigquery.SchemaField("status",          "STRING"),
        bigquery.SchemaField("url",             "STRING"),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "audiences": [
        bigquery.SchemaField("audience_id",     "STRING"),
        bigquery.SchemaField("audience_name",   "STRING"),
        bigquery.SchemaField("audience_type",   "STRING"),
        bigquery.SchemaField("status",          "STRING"),
        bigquery.SchemaField("user_count",      "INTEGER"),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "account_balance": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("balance",         "FLOAT"),
        bigquery.SchemaField("currency",        "STRING"),
        bigquery.SchemaField("credit_limit",    "FLOAT"),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "creative_sets": [
        bigquery.SchemaField("creative_set_id", "STRING"),
        bigquery.SchemaField("name",            "STRING"),
        bigquery.SchemaField("offer_id",        "STRING"),
        bigquery.SchemaField("status",          "STRING"),
        bigquery.SchemaField("creative_ids",    "STRING"),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "app_names": [
        bigquery.SchemaField("package_name",    "STRING"),
        bigquery.SchemaField("app_name",        "STRING"),
        bigquery.SchemaField("platform",        "STRING"),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_os": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("os",              "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_package","STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
    "adv_by_network": [
        bigquery.SchemaField("date",            "DATE"),
        bigquery.SchemaField("network",         "STRING"),
        bigquery.SchemaField("campaign_id",     "STRING"),
        bigquery.SchemaField("campaign_package","STRING"),
        *kpi(),
        bigquery.SchemaField("_ingested_at",    "TIMESTAMP"),
    ],
}

# Reporting tables — date-based delete-before-insert
REPORTING_TABLES = {
    "adv_performance_daily", "adv_by_campaign", "adv_by_offer",
    "adv_by_location", "adv_by_creative", "adv_by_adtype", "adv_by_package",
    "adv_by_os", "adv_by_network",
}

# Structure tables — full truncate on every run (current state)
STRUCTURE_TABLES = {
    "campaigns", "offers", "creatives", "audiences",
    "account_balance", "creative_sets", "app_names",
}

# ─── HELPERS ─────────────────────────────────────────────────────────────────
def safe_float(v):
    try: return float(v) if v not in (None, "", "-", "N/A", "OPEN") else None
    except: return None

def safe_int(v):
    try: return int(float(v)) if v not in (None, "", "-", "N/A") else None
    except: return None

def now_ts():
    return datetime.utcnow().isoformat()

def make_token(ts):
    inner = hashlib.md5(str(ts).encode()).hexdigest()
    return hashlib.md5((MINTEGRAL_ADV_API_KEY + inner).encode()).hexdigest()

def get_headers():
    ts = int(time.time())
    return {
        "access-key": MINTEGRAL_ADV_ACCESS_KEY,
        "token":      make_token(ts),
        "timestamp":  str(ts),
    }

def get_date_range():
    end   = datetime.utcnow().date() - timedelta(days=1)
    start = end - timedelta(days=LOOKBACK_DAYS - 1)
    return start, end

def parse_date(d):
    s = str(d).strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s if s else None

def gf(r, *keys):
    """Get field — try multiple key names."""
    for k in keys:
        v = r.get(k)
        if v is not None and str(v).strip() not in ("", "-", "null", "None"):
            return v
    return None

def build_kpi(r):
    spend  = safe_float(gf(r, "Spend", "spend", "cost")) or 0.0
    convs  = safe_int(gf(r, "Conversion", "conversion", "Install", "install")) or 0
    imps   = safe_int(gf(r, "Impression", "impression", "impressions")) or 0
    clicks = safe_int(gf(r, "Click", "click", "clicks")) or 0
    return {
        "impression": imps,
        "click":      clicks,
        "conversion": convs,
        "spend":      spend,
        "ecpm":       safe_float(gf(r, "Ecpm", "ecpm", "eCPM")),
        "cpc":        safe_float(gf(r, "Cpc", "cpc")),
        "ctr":        safe_float(gf(r, "Ctr", "ctr")),
        "cvr":        safe_float(gf(r, "Cvr", "cvr")),
        "ivr":        safe_float(gf(r, "Ivr", "ivr")),
        "cpi":        round(spend / convs, 4) if convs else None,
    }

# ─── REPORTING API ────────────────────────────────────────────────────────────
def fetch_report_chunk(start_date, end_date, dimension_option):
    """Two-step: type=1 to generate/poll, type=2 to download CSV."""
    params = {
        "start_time":       str(start_date),
        "end_time":         str(end_date),
        "time_granularity": "daily",
        "timezone":         "+0",
        "type":             1,
    }
    if dimension_option:
        params["dimension_option"] = dimension_option

    log.info(f"  Generating: [{dimension_option or 'daily'}] {start_date}→{end_date}")

    # Poll until ready (max 5 minutes)
    for _ in range(30):
        resp = requests.get(REPORT_URL, params=params, headers=get_headers(), timeout=60)
        data = resp.json()
        code = data.get("code")
        if code == 200:
            log.info(f"  Data ready!")
            break
        elif code in (201, 202):
            time.sleep(10)
        else:
            log.warning(f"  API error: code={code} msg={data.get('msg')}")
            return []
    else:
        log.warning(f"  Timeout after 5 minutes")
        return []

    # Download CSV
    params["type"] = 2
    resp = requests.get(REPORT_URL, params=params, headers=get_headers(), timeout=120)
    if resp.status_code != 200:
        log.warning(f"  Download failed: {resp.status_code}")
        return []

    text = resp.text.strip()
    if not text:
        return []

    # Mintegral returns TSV (tab-separated), not CSV
    rows = list(csv.DictReader(io.StringIO(text), delimiter="\t"))
    if rows:
        log.info(f"  Downloaded {len(rows)} rows | cols: {list(rows[0].keys())}")
    return rows

def fetch_reporting(dimension_option):
    """Fetch across full date range in 7-day chunks."""
    start, end = get_date_range()
    all_rows   = []
    current    = start
    while current <= end:
        chunk_end = min(current + timedelta(days=6), end)
        rows = fetch_report_chunk(current, chunk_end, dimension_option)
        for r in rows:
            r["_chunk_start"] = str(current)
        all_rows.extend(rows)
        current = chunk_end + timedelta(days=1)
    return all_rows

def safe_date_from_row(r):
    d = gf(r, "Date", "date", "Day")
    if d and str(d).strip():
        return parse_date(str(d).strip())
    return r.get("_chunk_start", "")

# ─── REPORTING FETCH FUNCTIONS ───────────────────────────────────────────────
def fetch_adv_performance_daily():
    log.info("Fetching Advertiser Performance Daily...")
    rows = []
    for r in fetch_reporting(""):
        rows.append({
            "date":         safe_date_from_row(r),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_campaign():
    log.info("Fetching by Campaign...")
    rows = []
    for r in fetch_reporting("Campaign,CampaignPackage"):
        rows.append({
            "date":             safe_date_from_row(r),
            "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
            "campaign_package": gf(r, "Campaign Package", "campaign_package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_offer():
    log.info("Fetching by Offer...")
    rows = []
    for r in fetch_reporting("Offer,Campaign,CampaignPackage"):
        rows.append({
            "date":             safe_date_from_row(r),
            "offer_id":         str(gf(r, "Offer Id", "offer_id") or ""),
            "offer_name":       gf(r, "Offer Name", "offer_name"),
            "offer_uuid":       gf(r, "Offer Uuid", "offer_uuid", "uuid"),
            "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
            "campaign_package": gf(r, "Campaign Package", "campaign_package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_location():
    log.info("Fetching by Location...")
    rows = []
    for r in fetch_reporting("Location,Campaign,CampaignPackage"):
        rows.append({
            "date":             safe_date_from_row(r),
            "location":         gf(r, "Location", "location"),
            "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
            "campaign_package": gf(r, "Campaign Package", "campaign_package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_creative():
    log.info("Fetching by Creative...")
    rows = []
    for r in fetch_reporting("Creative,Campaign,CampaignPackage"):
        rows.append({
            "date":             safe_date_from_row(r),
            "creative_id":      str(gf(r, "Creative Id", "creative_id") or ""),
            "creative_name":    gf(r, "Creative Name", "creative_name"),
            "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
            "campaign_package": gf(r, "Campaign Package", "campaign_package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_adtype():
    log.info("Fetching by Ad Type...")
    rows = []
    for r in fetch_reporting("AdType,Campaign,CampaignPackage"):
        rows.append({
            "date":             safe_date_from_row(r),
            "ad_type":          gf(r, "Ad Type", "ad_type", "AdType"),
            "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
            "campaign_package": gf(r, "Campaign Package", "campaign_package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_package():
    log.info("Fetching by Publisher Package...")
    rows = []
    for r in fetch_reporting("Package,Sub,Campaign"):
        rows.append({
            "date":         safe_date_from_row(r),
            "package_name": gf(r, "Package Name", "package_name"),
            "sub_id":       gf(r, "Sub Id", "sub_id"),
            "campaign_id":  str(gf(r, "Campaign Id", "campaign_id") or ""),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_os():
    log.info("Fetching by OS...")
    rows = []
    for r in fetch_reporting("OS,Campaign,CampaignPackage"):
        rows.append({
            "date":             safe_date_from_row(r),
            "os":               gf(r, "Os", "OS", "os"),
            "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
            "campaign_package": gf(r, "Campaign Package", "campaign_package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

def fetch_adv_by_network():
    log.info("Fetching by Network...")
    rows = []
    for r in fetch_reporting("Network,Campaign,CampaignPackage"):
        rows.append({
            "date":             safe_date_from_row(r),
            "network":          gf(r, "Network", "network"),
            "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
            "campaign_package": gf(r, "Campaign Package", "campaign_package"),
            **build_kpi(r),
            "_ingested_at": now_ts(),
        })
    return rows

# ─── STRUCTURE API ────────────────────────────────────────────────────────────
def structure_get_all(path, page_param="page", limit_param="limit", limit=50):
    all_items = []
    page = 1
    while True:
        headers = get_headers()
        params  = {page_param: page, limit_param: limit}
        try:
            resp = requests.get(f"{API_URL}{path}", params=params, headers=headers, timeout=60)
            data = resp.json()
            code = str(data.get("code", ""))
            if code not in ("200", "0"):
                log.warning(f"  {path} error: code={code} msg={data.get('msg')}")
                break
            inner = data.get("data", {})
            items = inner.get("list", []) if isinstance(inner, dict) else []
            if not items:
                break
            all_items.extend(items)
            total = inner.get("total", 0)
            log.info(f"  {path} page={page} got={len(items)} total={total}")
            if len(all_items) >= total or len(items) < limit:
                break
            page += 1
            time.sleep(0.3)
        except Exception as e:
            log.warning(f"  {path} error: {e}")
            break
    return all_items

def fetch_campaigns():
    log.info("Fetching Campaigns...")
    items = structure_get_all("/api/open/v1/campaign", limit=50)
    rows  = []
    for c in items:
        rows.append({
            "campaign_id":    str(c.get("campaign_id", "")),
            "campaign_name":  c.get("campaign_name"),
            "package_name":   c.get("package_name"),
            "platform":       c.get("platform"),
            "status":         c.get("status"),
            "promotion_type": c.get("promotion_type"),
            "category":       json.dumps(c.get("category")) if isinstance(c.get("category"), list) else str(c.get("category") or ""),
            "preview_url":    c.get("preview_url"),
            "maintain_by":    c.get("maintain_by"),
            "_ingested_at":   now_ts(),
        })
    log.info(f"  Fetched {len(rows)} campaigns")
    return rows

def fetch_offers():
    log.info("Fetching Offers...")
    items = structure_get_all("/api/open/v1/offers", limit=50)
    rows  = []
    for o in items:
        rows.append({
            "offer_id":        str(o.get("offer_id", "")),
            "offer_name":      o.get("offer_name"),
            "offer_uuid":      o.get("uuid"),
            "campaign_id":     str(o.get("campaign_id", "")),
            "campaign_name":   o.get("campaign_name"),
            "status":          o.get("status"),
            "bid_type":        o.get("bid_type"),
            "bid_rate":        safe_float(o.get("bid_rate")),
            "country_code":    o.get("country_code"),
            "start_time":      o.get("start_time"),
            "end_time":        o.get("end_time"),
            "tracking_method": o.get("tracking_method"),
            "click_url":       o.get("click_url"),
            "target_ad_type":  o.get("target_ad_type"),
            "currency":        o.get("currency"),
            "maintain_by":     o.get("maintain_by"),
            "_ingested_at":    now_ts(),
        })
    log.info(f"  Fetched {len(rows)} offers")
    return rows

def fetch_creatives():
    log.info("Fetching Creatives...")
    items = structure_get_all("/api/open/v1/creatives/source", limit=200)
    rows  = []
    for c in items:
        resolution = c.get("resolution") or ""
        width, height = None, None
        if "x" in str(resolution):
            parts  = str(resolution).split("x")
            width  = safe_int(parts[0])
            height = safe_int(parts[1]) if len(parts) > 1 else None
        rows.append({
            "creative_id":   c.get("creative_md5") or "",
            "creative_name": c.get("creative_name"),
            "creative_type": c.get("creative_type"),
            "width":         width,
            "height":        height,
            "duration":      None,
            "file_size":     safe_int(c.get("size")),
            "status":        None,
            "url":           None,
            "_ingested_at":  now_ts(),
        })
    log.info(f"  Fetched {len(rows)} creatives")
    return rows

def fetch_audiences():
    log.info("Fetching Audiences...")
    items = structure_get_all("/api/open/v1/audience", limit=500)
    rows  = []
    for a in items:
        rows.append({
            "audience_id":   str(a.get("ta_id") or ""),
            "audience_name": a.get("ta_name"),
            "audience_type": str(a.get("ta_type") or ""),
            "status":        str(a.get("area_type") or ""),
            "user_count":    None,
            "_ingested_at":  now_ts(),
        })
    log.info(f"  Fetched {len(rows)} audiences")
    return rows

def fetch_account_balance():
    log.info("Fetching Account Balance...")
    rows = []
    try:
        resp = requests.get(
            f"{API_URL}/api/open/v1/account/balance",
            headers=get_headers(), timeout=30
        )
        data = resp.json()
        log.info(f"  Balance response: {data}")
        if str(data.get("code")) in ("200", "0"):
            d   = data.get("data") or {}
            lst = d.get("list") or []
            item = lst[0] if lst else d
            rows.append({
                "date":         str(datetime.utcnow().date()),
                "balance":      safe_float(item.get("balance") or item.get("amount")),
                "currency":     item.get("currency", "USD"),
                "credit_limit": safe_float(item.get("credit_limit") or item.get("credit")),
                "_ingested_at": now_ts(),
            })
    except Exception as e:
        log.warning(f"  Balance error: {e}")
    return rows

def fetch_creative_sets():
    log.info("Fetching Creative Sets...")
    items = structure_get_all("/api/open/v1/creative_sets", limit=50)
    rows  = []
    for cs in items:
        creatives    = cs.get("creatives") or []
        creative_ids = [c.get("creative_md5") for c in creatives if c.get("creative_md5")]
        rows.append({
            "creative_set_id": str(cs.get("creative_set_id") or ""),
            "name":            cs.get("creative_set_name"),
            "offer_id":        str(cs.get("offer_id") or ""),
            "status":          str(cs.get("combination_method") or ""),
            "creative_ids":    json.dumps(creative_ids),
            "_ingested_at":    now_ts(),
        })
    log.info(f"  Fetched {len(rows)} creative sets")
    return rows

def fetch_app_names():
    log.info("Fetching App Names...")
    rows = []
    try:
        all_campaigns = []
        page = 1
        while True:
            camp_resp = requests.get(
                f"{API_URL}/api/open/v1/campaign",
                params={"page": page, "limit": 50},
                headers=get_headers(), timeout=60
            ).json()
            camp_list = (camp_resp.get("data") or {}).get("list") or []
            if not camp_list:
                break
            all_campaigns.extend(camp_list)
            total = (camp_resp.get("data") or {}).get("total", 0)
            if len(all_campaigns) >= total:
                break
            page += 1

        packages = list(set(
            c.get("package_name") for c in all_campaigns
            if c.get("package_name")
        ))
        log.info(f"  Found {len(packages)} unique package names")
        if not packages:
            return rows

        for i in range(0, len(packages), 50):
            chunk = packages[i:i+50]
            resp  = requests.post(
                f"{API_URL}/api/open/v1/target-apps/app-name",
                json={"package_name": ",".join(chunk)},
                headers=get_headers(), timeout=60
            ).json()
            if str(resp.get("code")) == "200":
                for a in resp.get("data") or []:
                    rows.append({
                        "package_name": a.get("package_name"),
                        "app_name":     a.get("app_name"),
                        "platform":     None,
                        "_ingested_at": now_ts(),
                    })
            else:
                log.warning(f"  App names error: {resp}")
    except Exception as e:
        log.warning(f"  App names error: {e}")
    log.info(f"  Fetched {len(rows)} app names")
    return rows

# ─── BIGQUERY ─────────────────────────────────────────────────────────────────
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
    """
    FIX v2: Use batch load jobs (not streaming inserts).
    - Reporting tables: delete date range then load
    - Structure tables: truncate then load
    Batch load jobs bypass the streaming buffer so DELETE works immediately.
    """
    if not rows:
        log.info(f"  No rows for {name}")
        return

    table_ref = f"{GCP_PROJECT}.{BQ_DATASET}.{name}"
    start, end = get_date_range()

    # Step 1: Clear existing data
    if name in REPORTING_TABLES:
        # Date-range delete for reporting tables
        try:
            client.query(
                f"DELETE FROM `{table_ref}` WHERE date BETWEEN '{start}' AND '{end}'"
            ).result()
            log.info(f"  Cleared {name} ({start} to {end})")
        except Exception as e:
            log.warning(f"  Could not clear {name}: {e}")

    elif name in STRUCTURE_TABLES:
        # Full truncate for structure tables — they represent current state
        try:
            client.query(f"TRUNCATE TABLE `{table_ref}`").result()
            log.info(f"  Truncated {name}")
        except Exception as e:
            log.warning(f"  Could not truncate {name}: {e}")

    # Step 2: Load using batch load job (bypasses streaming buffer)
    try:
        job_config = bigquery.LoadJobConfig(
            schema=SCHEMAS[name],
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        )
        load_job = client.load_table_from_json(rows, table_ref, job_config=job_config)
        load_job.result()
        log.info(f"  ✅ {len(rows):,} rows → {name}")
    except Exception as e:
        log.error(f"  Load job failed [{name}]: {e}")

# ─── MAIN ─────────────────────────────────────────────────────────────────────
def main():
    log.info("🚀 Mintegral Advertiser → BigQuery COMPLETE sync v2")
    log.info(f"   Lookback: {LOOKBACK_DAYS} days")

    bq = get_bq_client()
    ensure_dataset(bq)
    for t in SCHEMAS:
        ensure_table(bq, t)

    # Run all 7 reporting tables in parallel (4 threads)
    log.info("── Reporting (parallel) ──")
    report_tasks = {
        "adv_performance_daily": fetch_adv_performance_daily,
        "adv_by_campaign":       fetch_adv_by_campaign,
        "adv_by_offer":          fetch_adv_by_offer,
        "adv_by_location":       fetch_adv_by_location,
        "adv_by_creative":       fetch_adv_by_creative,
        "adv_by_adtype":         fetch_adv_by_adtype,
        "adv_by_package":        fetch_adv_by_package,
        "adv_by_os":             fetch_adv_by_os,
        "adv_by_network":        fetch_adv_by_network,
    }
    results = {}
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {executor.submit(fn): name for name, fn in report_tasks.items()}
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = future.result()
                log.info(f"  Finished {name}: {len(results[name])} rows")
            except Exception as e:
                log.error(f"  Failed {name}: {e}")
                results[name] = []

    for name in report_tasks:
        load_to_bq(bq, name, results.get(name, []))

    # Structure tables (sequential)
    log.info("── Structure ──")
    load_to_bq(bq, "campaigns",       fetch_campaigns())
    load_to_bq(bq, "offers",          fetch_offers())
    load_to_bq(bq, "creatives",       fetch_creatives())
    load_to_bq(bq, "audiences",       fetch_audiences())
    load_to_bq(bq, "account_balance", fetch_account_balance())
    load_to_bq(bq, "creative_sets",   fetch_creative_sets())
    load_to_bq(bq, "app_names",       fetch_app_names())

    log.info("✅ Mintegral Advertiser sync v2 complete! 16 tables loaded.")

if __name__ == "__main__":
    main()
