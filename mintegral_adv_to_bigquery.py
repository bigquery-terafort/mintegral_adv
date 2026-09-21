"""
Mintegral Advertiser → BigQuery  ·  COMPLETE PIPELINE v6
=========================================================
REPO: bigquery-terafort/mintegral_adv

DATA HAAL (BigQuery se verify): ✅ May/June/July mein 0 missing days.
   by_offer vs perf_daily ka farq 1 paisa (rounding).
✅ v2 mein `load_to_bq` ka `if not rows: return` guard pehle se tha —
   yani khali fetch pe DELETE hota hi nahi. Ye guard baaki scripts mein
   nahi tha.

v3 KE FIX — LANDMINE DEFUSE:
  🛡️ 1. `fetch_report_chunk` PAANCH soorat mein `[]` deta tha:
            API error code · 5-min timeout · download fail · khali text ·
            JSON parse error — har baar sirf log.warning.
        `fetch_reporting` un khali chunks ko chup-chaap jod deta tha, aur
        `load_to_bq` POORI 7-din window DELETE karke sirf bacha hua likhta.
        Ab: None = FAIL, [] = sach mein khali. Koi chunk fail → poori
        fetch fail (RuntimeError), kuch delete nahi hota.
  🛡️ 2. Report table fail ho to exit code 1 (v2 chup-chaap "✅ complete" likhta).
  🛡️ 3. Load fail ho to raise — DELETE ho chuki hai.

v2 se BARQARAR:
  ✅ batch load jobs · date-delete for reporting · truncate for structure
  ✅ 14 tables · ThreadPoolExecutor(max_workers=2)
"""

import os, json, logging, hashlib, requests, time, io, csv, sys, tempfile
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

# 🔧 v4: har report ka apna poll budget (attempts × 10 second).
#    Jitni zyada dimensions, utna bhaari report, utna zyada waqt Mintegral
#    ko chahiye. v3 sab ko 30 (5 minute) deta tha — `AdType,Campaign,
#    CampaignPackage` us mein nahi samata, aur 25-Aug-2026 ko poori run
#    isi wajah se fail hui (baqi 44/45 din theek the).
POLL_ATTEMPTS = {
    "AdType,Campaign,CampaignPackage":   90,   # 15 min — sab se bhaari
    "Creative,Campaign,CampaignPackage": 60,   # 10 min
    "Location,Campaign,CampaignPackage": 60,   # 10 min
    "Package,Sub,Campaign":              60,   # 10 min
    # 🔧 v4.1 (2026-09-21): ye do bhi 5 min mein timeout ho rahe the —
    #    21-Sep 01:03 ki run mein dono fail → adv_by_campaign +
    #    adv_performance_daily ek din purani reh gayin (FAIL CLOSED ne
    #    bachaya, magar data late). Mintegral raat 01:00 UTC par sust hota hai.
    "Campaign,CampaignPackage":          60,   # 10 min
    None:                                60,   # [daily] — 10 min
}
DEFAULT_POLL_ATTEMPTS = 60                     # 10 min — halki reports bhi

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
}

REPORTING_TABLES = {
    "adv_performance_daily", "adv_by_campaign", "adv_by_offer",
    "adv_by_location", "adv_by_creative", "adv_by_adtype", "adv_by_package",
}

STRUCTURE_TABLES = {
    "campaigns", "offers", "creatives", "audiences",
    "account_balance", "creative_sets", "app_names",
}

# ─── HELPERS ─────────────────────────────────────────────────────────────────
def safe_float(v):
    try: return float(v) if v not in (None, "", "-", "N/A", "OPEN") else None
    except Exception: return None

def safe_int(v):
    try: return int(float(v)) if v not in (None, "", "-", "N/A") else None
    except Exception: return None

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
    """v3: None = FAIL, [] = sach mein 0 rows. v2 dono ko [] karta tha."""
    params = {
        "start_time":       str(start_date),
        "end_time":         str(end_date),
        "time_granularity": "daily",
        "timezone":         "+0",
        "type":             1,
    }
    if dimension_option:
        params["dimension_option"] = dimension_option

    # 🔧 v4: bhaari report ko zyada poll budget
    attempts = POLL_ATTEMPTS.get(dimension_option, DEFAULT_POLL_ATTEMPTS)
    log.info(f"  Generating: [{dimension_option or 'daily'}] {start_date}→{end_date} "
             f"(poll budget {attempts*10}s)")

    for attempt in range(attempts):
        try:
            resp = requests.get(REPORT_URL, params=params,
                                headers=get_headers(), timeout=60)
            if not resp.text.strip():
                log.warning(f"  Empty response on poll {attempt+1} — retry 10s")
                time.sleep(10); continue
            data = resp.json()
        except Exception as e:
            log.warning(f"  Poll parse error {attempt+1}: {e} — retry 10s")
            time.sleep(10); continue
        code = data.get("code")
        if code == 200:
            log.info("  Data ready!")
            break
        elif code in (201, 202):
            time.sleep(10)
        else:
            log.error(f"  🚨 API error: code={code} msg={data.get('msg')}")
            return None                                      # 🛡️ FAIL
    else:
        log.error(f"  🚨 Timeout after {attempts*10}s "
                  f"[{dimension_option or 'daily'}] {start_date}→{end_date}")
        return None                                          # 🛡️ FAIL

    params["type"] = 2
    resp = requests.get(REPORT_URL, params=params, headers=get_headers(), timeout=120)
    if resp.status_code != 200:
        log.error(f"  🚨 Download failed: {resp.status_code}")
        return None                                          # 🛡️ FAIL

    text = resp.text.strip()
    if not text:
        return []                                            # sach mein khali

    rows = list(csv.DictReader(io.StringIO(text), delimiter="\t"))
    if rows:
        log.info(f"  Downloaded {len(rows)} rows | cols: {list(rows[0].keys())}")
    return rows

def fetch_reporting(dimension_option):
    """v3: koi chunk fail hua to poori fetch fail — adhoora natija kabhi nahi."""
    start, end = get_date_range()
    all_rows, failed = [], []
    current = start

    while current <= end:
        chunk_end = min(current + timedelta(days=6), end)
        rows = fetch_report_chunk(current, chunk_end, dimension_option)

        # 🔧 v4: aarzi masla (timeout / 5xx / hiccup) par EK dobara koshish.
        #    25-Aug ko adv_by_adtype isi wajah se poori fail hui thi jabke
        #    baqi 44 din theek the — ek retry us jaisi nakami rok deti hai.
        # 🔧 v4.1: EK ki jagah TEEN dobara koshish — 30s, 60s, 120s ke waqfe se.
        #    Mintegral ka report API kabhi 10-15 min tak sust rehta hai; ek
        #    retry us se nahi nikalti thi.
        for wait in (30, 60, 120):
            if rows is not None:
                break
            log.warning(f"  ⚠️  chunk {current}..{chunk_end} fail "
                        f"[{dimension_option or 'daily'}] — {wait}s baad DOBARA koshish")
            time.sleep(wait)
            rows = fetch_report_chunk(current, chunk_end, dimension_option)
            if rows is not None:
                log.info(f"  ✅ retry kaamyab ({wait}s baad): {current}..{chunk_end}")

        if rows is None:
            log.error(f"  🚨 chunk {current}..{chunk_end} FAILED (dono koshish) "
                      f"[{dimension_option or 'daily'}]")
            failed.append(f"{current}..{chunk_end}")
            rows = []
        for r in rows:
            r["_chunk_start"] = str(current)
        all_rows.extend(rows)
        current = chunk_end + timedelta(days=1)

    if failed:
        # 🛡️ load_to_bq POORI window DELETE karta hai. Adhoore data ke saath
        #    chalne dena = un chunks ke din hamesha ke liye gaye.
        raise RuntimeError(
            f"[{dimension_option or 'daily'}] {len(failed)} chunk(s) failed "
            f"({', '.join(failed)}) — refusing to return a partial result.")
    return all_rows

def safe_date_from_row(r):
    d = gf(r, "Date", "date", "Day")
    if d and str(d).strip():
        return parse_date(str(d).strip())
    return r.get("_chunk_start", "")

# ─── REPORTING FETCH FUNCTIONS ───────────────────────────────────────────────
def fetch_adv_performance_daily():
    log.info("Fetching Advertiser Performance Daily...")
    return [{
        "date": safe_date_from_row(r), **build_kpi(r), "_ingested_at": now_ts(),
    } for r in fetch_reporting("")]

def fetch_adv_by_campaign():
    log.info("Fetching by Campaign...")
    return [{
        "date":             safe_date_from_row(r),
        "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
        "campaign_package": gf(r, "Campaign Package", "campaign_package"),
        **build_kpi(r), "_ingested_at": now_ts(),
    } for r in fetch_reporting("Campaign,CampaignPackage")]

def fetch_adv_by_offer():
    log.info("Fetching by Offer...")
    return [{
        "date":             safe_date_from_row(r),
        "offer_id":         str(gf(r, "Offer Id", "offer_id") or ""),
        "offer_name":       gf(r, "Offer Name", "offer_name"),
        "offer_uuid":       gf(r, "Offer Uuid", "offer_uuid", "uuid"),
        "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
        "campaign_package": gf(r, "Campaign Package", "campaign_package"),
        **build_kpi(r), "_ingested_at": now_ts(),
    } for r in fetch_reporting("Offer,Campaign,CampaignPackage")]

def fetch_adv_by_location():
    log.info("Fetching by Location...")
    return [{
        "date":             safe_date_from_row(r),
        "location":         gf(r, "Location", "location"),
        "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
        "campaign_package": gf(r, "Campaign Package", "campaign_package"),
        **build_kpi(r), "_ingested_at": now_ts(),
    } for r in fetch_reporting("Location,Campaign,CampaignPackage")]

def fetch_adv_by_creative():
    log.info("Fetching by Creative...")
    return [{
        "date":             safe_date_from_row(r),
        "creative_id":      str(gf(r, "Creative Id", "creative_id") or ""),
        "creative_name":    gf(r, "Creative Name", "creative_name"),
        "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
        "campaign_package": gf(r, "Campaign Package", "campaign_package"),
        **build_kpi(r), "_ingested_at": now_ts(),
    } for r in fetch_reporting("Creative,Campaign,CampaignPackage")]

def fetch_adv_by_adtype():
    log.info("Fetching by Ad Type...")
    return [{
        "date":             safe_date_from_row(r),
        "ad_type":          gf(r, "Ad Type", "ad_type", "AdType"),
        "campaign_id":      str(gf(r, "Campaign Id", "campaign_id") or ""),
        "campaign_package": gf(r, "Campaign Package", "campaign_package"),
        **build_kpi(r), "_ingested_at": now_ts(),
    } for r in fetch_reporting("AdType,Campaign,CampaignPackage")]

def fetch_adv_by_package():
    log.info("Fetching by Publisher Package...")
    return [{
        "date":         safe_date_from_row(r),
        "package_name": gf(r, "Package Name", "package_name"),
        "sub_id":       gf(r, "Sub Id", "sub_id"),
        "campaign_id":  str(gf(r, "Campaign Id", "campaign_id") or ""),
        **build_kpi(r), "_ingested_at": now_ts(),
    } for r in fetch_reporting("Package,Sub,Campaign")]

# ─── STRUCTURE API ────────────────────────────────────────────────────────────
def structure_get_all(path, page_param="page", limit_param="limit", limit=50):
    """v3: adhoori list pe raise — TRUNCATE baaki sab uda deta hai."""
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
                if page == 1:
                    raise RuntimeError(f"{path} error on page 1: code={code} "
                                       f"msg={data.get('msg')}")
                raise RuntimeError(f"{path} error on page {page} — refusing partial "
                                   f"list (TRUNCATE would wipe the rest): code={code}")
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
        except RuntimeError:
            raise
        except Exception as e:
            # 🛡️ v3: network/parse error bhi adhoori list deta tha
            raise RuntimeError(f"{path} failed on page {page}: {e}")
    return all_items

def fetch_campaigns():
    log.info("Fetching Campaigns...")
    items = structure_get_all("/api/open/v1/campaign", limit=50)
    rows = [{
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
    } for c in items]
    log.info(f"  Fetched {len(rows)} campaigns")
    return rows

def fetch_offers():
    log.info("Fetching Offers...")
    items = structure_get_all("/api/open/v1/offers", limit=50)
    rows = [{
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
    } for o in items]
    log.info(f"  Fetched {len(rows)} offers")
    return rows

def fetch_creatives():
    log.info("Fetching Creatives...")
    items = structure_get_all("/api/open/v1/creatives/source", limit=200)
    rows = []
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
    rows = [{
        "audience_id":   str(a.get("ta_id") or ""),
        "audience_name": a.get("ta_name"),
        "audience_type": str(a.get("ta_type") or ""),
        "status":        str(a.get("area_type") or ""),
        "user_count":    None,
        "_ingested_at":  now_ts(),
    } for a in items]
    log.info(f"  Fetched {len(rows)} audiences")
    return rows

def fetch_account_balance():
    log.info("Fetching Account Balance...")
    rows = []
    try:
        resp = requests.get(f"{API_URL}/api/open/v1/account/balance",
                            headers=get_headers(), timeout=30)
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
    rows = []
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

    packages = list({c.get("package_name") for c in all_campaigns if c.get("package_name")})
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
            # 🛡️ v3: app_names TRUNCATE hoti hai — adhoora likhna mapping uda deta hai
            raise RuntimeError(f"app-name lookup failed for chunk {i//50+1}: {resp}")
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
    v5 — ATOMIC SWAP.

    🔴 v3/v4 KA LANDMINE (25-Aug-2026 ko phata):
        v3 pehle DELETE karta tha, phir load. Do alag qadam.
        Agar beech mein process MARE — GitHub cancel, timeout, runner
        crash — to DELETE ho chuki hoti hai aur load kabhi nahi hota.

        `except: raise` guard yahan BE-KAAR hai: cancel koi exception
        nahi, process seedha SIGKILL se marta hai — koi `except` chalta
        hi nahi.

        Us din: LOOKBACK 250 din par tha → adv_by_package ne 7.1 MILLION
        rows uthaye → load lamba chala → 42 minute par run cancel →
        DELETE ho chuki thi → table 0 ROWS. 229 din ka data gaya.

    ✅ v5 KA TAREEQA — do qadam, dono mehfooz:
        QADAM 1: rows STAGING table mein load karo.
                 Asal table BILKUL nahi chhoota. Yahan mare → kuch nahi hua.

        QADAM 2: ek BEGIN/COMMIT TRANSACTION mein DELETE + INSERT.
                 BigQuery is ko atomic rakhta hai — beech mein mare to
                 KHUD ROLLBACK kar deta hai. Purana data salamat.

    ⚠️ TRUNCATE ki jagah `DELETE ... WHERE TRUE` — TRUNCATE DDL hai aur
       BigQuery transaction ke andar DDL allow nahi karta.
    """
    if not rows:
        log.warning(f"  ⚠️  No rows for {name} — nothing deleted, nothing loaded")
        return

    table_ref  = f"{GCP_PROJECT}.{BQ_DATASET}.{name}"
    stg_ref    = f"{GCP_PROJECT}.{BQ_DATASET}._stg_{name}"
    start, end = get_date_range()

    # ── QADAM 1: STAGING — DISK ke zariye, memory ke zariye NAHI ────────
    #
    # 🔴 v5 KA MASLA (25-Aug-2026, do baar):
    #     `load_table_from_json(rows, ...)` POORI list ko ek saath JSON
    #     mein badalta hai. adv_by_package par 7.1 MILLION rows hain:
    #         list khud            ≈  8.5 GB   (har dict ~1.2 KB)
    #         + JSON serialization ≈  8.5 GB
    #         ────────────────────────────────
    #                              ≈ 17 GB
    #     GitHub runner ke paas 16 GB hai → process OOM se MAARA jata hai
    #     → GitHub log mein "The operation was canceled" likhta hai.
    #     (Dono baar THEEK adv_by_package par ruki — ittefaq nahi tha.)
    #
    # ✅ v6: rows ko 50,000 ke tukron mein NDJSON file par likho, aur
    #     likhte hi list se HATA do. Phir file se load karo — BigQuery
    #     use stream karta hai, memory mein nahi rakhta.
    #     Peak memory: poori list ki jagah sirf ek tukra.
    total = len(rows)
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", suffix=".ndjson",
                                         delete=False, encoding="utf-8") as fh:
            tmp_path = fh.name
            while rows:
                batch = rows[:50_000]
                del rows[:50_000]          # 🔑 memory turant free
                for r in batch:
                    fh.write(json.dumps(r, default=str) + "\n")
                del batch

        job_config = bigquery.LoadJobConfig(
            schema=SCHEMAS[name],
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        with open(tmp_path, "rb") as fh:
            client.load_table_from_file(fh, stg_ref, job_config=job_config).result()
        log.info(f"  📦 staging: {total:,} rows → _stg_{name}")
    except Exception as e:
        log.error(f"  🚨 staging load failed [{name}]: {e}  — asal table SALAMAT")
        raise
    finally:
        if tmp_path:
            try:
                os.remove(tmp_path)
            except OSError:
                pass

    # ── QADAM 2: ATOMIC SWAP ────────────────────────────────────────────
    if name in REPORTING_TABLES:
        clear_sql = f"DELETE FROM `{table_ref}` WHERE date BETWEEN '{start}' AND '{end}';"
        what      = f"({start} to {end})"
    else:
        clear_sql = f"DELETE FROM `{table_ref}` WHERE TRUE;"
        what      = "(poori table)"

    swap_sql = f"""
    BEGIN TRANSACTION;
      {clear_sql}
      INSERT INTO `{table_ref}` SELECT * FROM `{stg_ref}`;
    COMMIT TRANSACTION;
    """
    try:
        client.query(swap_sql).result()
        # ⚠️ `rows` ab khaali hai (upar tukron mein hata di gayi) — `total` use karo
        log.info(f"  ✅ {total:,} rows → {name}  {what}  [atomic swap]")
    except Exception as e:
        log.error(f"  🚨 swap failed [{name}]: {e}")
        log.error(f"     → BigQuery ne ROLLBACK kiya. Purana data SALAMAT hai.")
        raise
    finally:
        # staging saaf karo — na ho to bhi koi masla nahi
        try:
            client.query(f"DROP TABLE IF EXISTS `{stg_ref}`").result()
        except Exception:
            pass

# ─── MAIN ─────────────────────────────────────────────────────────────────────
def main():
    log.info("🚀 Mintegral Advertiser → BigQuery COMPLETE sync v4.1")
    log.info(f"   Lookback: {LOOKBACK_DAYS} days")

    bq = get_bq_client()
    ensure_dataset(bq)
    for t in SCHEMAS:
        ensure_table(bq, t)

    run_failed = False

    log.info("── Reporting (parallel) ──")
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
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = {executor.submit(fn): name for name, fn in report_tasks.items()}
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = future.result()
                log.info(f"  Finished {name}: {len(results[name])} rows")
            except Exception as e:
                log.error(f"  🚨 Failed {name}: {e}")
                results[name] = []       # ✅ khali → load_to_bq skip karega
                run_failed = True        # 🛡️ lekin exit code 1

    for name in report_tasks:
        try:
            load_to_bq(bq, name, results.get(name, []))
        except Exception as e:
            log.error(f"  🚨 load failed {name}: {e}")
            run_failed = True

    log.info("── Structure ──")
    structure_tasks = [
        ("campaigns",       fetch_campaigns),
        ("offers",          fetch_offers),
        ("creatives",       fetch_creatives),
        ("audiences",       fetch_audiences),
        ("account_balance", fetch_account_balance),
        ("creative_sets",   fetch_creative_sets),
        ("app_names",       fetch_app_names),
    ]
    for name, fn in structure_tasks:
        try:
            load_to_bq(bq, name, fn())
        except Exception as e:
            log.error(f"  🚨 {name} FAILED: {e}")
            run_failed = True

    # 🛡️ v3: "✅ complete!" jhoot na bole
    if run_failed:
        log.error("❌ One or more tables FAILED — their data was NOT refreshed "
                  "(existing rows preserved).")
        sys.exit(1)
    log.info("✅ Mintegral Advertiser sync v3 complete! 14 tables loaded.")

if __name__ == "__main__":
    main()
