"""
Mintegral Advertiser → BigQuery  ·  COMPLETE PIPELINE v4.1
=========================================================
REPO: bigquery-terafort/mintegral_adv

DATA HAAL (BigQuery se verify, 2026-08-25):
   adv_by_package · adv_performance_daily · adv_by_creative · adv_by_location
       → pichle 45 din mein 0 gum din  ✅
   adv_by_adtype
       → 45 mein se 1 din gum (2026-08-24)  🟡  ← v4 isi ke liye hai

v3 SE BARQARAR (ye guards mat hatana — inhi ki wajah se data mehfooz raha):
  ✅ load_to_bq ka `if not rows: return`   → khali fetch pe DELETE hota hi nahi
  ✅ fetch_report_chunk: None = FAIL, [] = sach mein khali
  ✅ fetch_reporting: koi chunk fail → poori fetch fail (adhoora natija kabhi nahi)
  ✅ structure_get_all: adhoori list pe raise (TRUNCATE baaki sab uda deta hai)
  ✅ run_failed → exit(1)                  → jhoota "✅ complete" nahi

v4 KE FIX — 25 Aug 2026 ki nakami ka ilaj:
  🔧 1. BHAARI REPORTS KO ZYADA WAQT
        v3 har report ko 30 × 10s = 5 minute deta tha. Magar
        `AdType,Campaign,CampaignPackage` sab se bhaari report hai aur
        Mintegral us ko banane mein zyada waqt leta hai — 5 minute kabhi
        kabhi kam par jate hain, chunk `None` deta hai, poori fetch fail
        ho jati hai.
        Ab: dimension ke hisaab se poll attempts (bhaari ko 15 minute).

  🔧 2. CHUNK FAIL PAR EK DOBARA KOSHISH
        Aarzi masla (timeout / 5xx) ek retry se hal ho jata hai. 44/45 din
        pehle hi theek the — sirf wo ek bachana hai.

  🔧 3. `balance = None` PAR SAAF WARNING
        Mintegral khud `'balance': None` bhej raha hai (log se saabit,
        BigQuery mein bhi NULL). Script ki galti nahi — magar chup rehne
        se pata nahi chalta. Ab log mein saaf likhega.
        ⚠️ NOTE: account_balance STRUCTURE_TABLES mein hai → har run par
           TRUNCATE. Yani balance ki HISTORY kabhi nahi banti, sirf aaj ka
           row rehta hai. History chahiye to ise REPORTING jaisa treatment
           dena hoga (date par delete, truncate nahi).
"""

import os, json, logging, hashlib, requests, time, io, csv, sys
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

# 🔧 v4 FIX 1: har report ka apna poll budget (attempts × 10 second).
#    Jitni zyada dimensions, utna bhaari report, utna zyada waqt Mintegral
#    ko chahiye. v3 sab ko 30 (5 min) deta tha — AdType us mein nahi samata.
POLL_ATTEMPTS = {
    "AdType,Campaign,CampaignPackage":   90,   # 15 min — sab se bhaari
    "Creative,Campaign,CampaignPackage": 60,   # 10 min
    "Location,Campaign,CampaignPackage": 60,   # 10 min
    "Package,Sub,Campaign":              60,   # 10 min — 6.7M rows
}
DEFAULT_POLL_ATTEMPTS = 30                     # 5 min — halki reports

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

    # 🔧 v4 FIX 1: bhaari report ko zyada poll budget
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

        # 🔧 v4 FIX 2: aarzi masla (timeout / 5xx / hiccup) par EK dobara koshish.
        #    25-Aug ko adv_by_adtype isi wajah se poori fail hui thi jabke
        #    baqi 44 din theek the — ek retry us jaisi nakami rok deti.
        if rows is None:
            log.warning(f"  ⚠️  chunk {current}..{chunk_end} fail "
                        f"[{dimension_option or 'daily'}] — 30s baad DOBARA koshish")
            time.sleep(30)
            rows = fetch_report_chunk(current, chunk_end, dimension_option)
            if rows is not None:
                log.info(f"  ✅ retry kaamyab: {current}..{chunk_end}")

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
def structure_get_all(endpoint, list_key="list", extra_params=None, limit=50):
    """
    v3: adhoori list par RAISE — kyunke load_to_bq TRUNCATE karta hai.

    🔧 v4.1 — PAGINATION KA FIX (25-Aug-2026):
       Pehle `limit=100` tha aur loop `len(items) < limit` par tootta tha.
       Magar Mintegral chahe kuch bhi maango, EK PAGE PAR 50 hi deta hai —
       to `50 < 100` hamesha TRUE, aur page 2 kabhi chalta hi nahi tha.
       Nateeja: campaigns 90 ki jagah 50 aaye (TRUNCATE se 40 gum ho gaye).

       Ab do cheezein badli hain:
         · limit=50   → jo Mintegral waqai deta hai
         · loop ab KHAALI page par tootta hai, adhoore page par nahi —
           yani chahe API kitne bhi de, poori list aayegi.
    """
    rows, page = [], 1
    while True:
        params = {"page": page, "limit": limit}
        if extra_params:
            params.update(extra_params)
        try:
            r = requests.get(f"{API_URL}{endpoint}", params=params,
                             headers=get_headers(), timeout=60)
            data = r.json()
        except Exception as e:
            raise RuntimeError(f"{endpoint} page {page}: {e}")

        if str(data.get("code")) not in ("200", "0"):
            raise RuntimeError(f"{endpoint} page {page}: "
                               f"code={data.get('code')} msg={data.get('msg')}")

        d     = data.get("data") or {}
        items = d.get(list_key) or d.get("data") or []

        # 🔧 v4.1: sirf KHAALI page par ruko. Adhoora page (misaal 40/50)
        #    aakhri page ho sakta hai — magar us ka faisla API ko karne dein,
        #    hum ek page aur maang kar tasdeeq karte hain.
        if not items:
            break

        rows.extend(items)
        page += 1
        if page > 200:
            raise RuntimeError(f"{endpoint}: 200+ pages — pagination loop?")
        time.sleep(0.3)

    return rows

def fetch_campaigns():
    log.info("Fetching Campaigns...")
    out = []
    for c in structure_get_all("/api/open/v1/campaign"):
        out.append({
            "campaign_id":    str(c.get("id") or c.get("campaign_id") or ""),
            "campaign_name":  c.get("campaign_name") or c.get("name"),
            "package_name":   c.get("package_name"),
            "platform":       c.get("platform"),
            "status":         str(c.get("status") or ""),
            "promotion_type": str(c.get("promotion_type") or ""),
            "category":       str(c.get("category") or ""),
            "preview_url":    c.get("preview_url"),
            "maintain_by":    c.get("maintain_by"),
            "_ingested_at":   now_ts(),
        })
    log.info(f"  Fetched {len(out)} campaigns")
    return out

def fetch_offers():
    log.info("Fetching Offers...")
    out = []
    for o in structure_get_all("/api/open/v1/offer"):
        out.append({
            "offer_id":        str(o.get("id") or o.get("offer_id") or ""),
            "offer_name":      o.get("offer_name") or o.get("name"),
            "offer_uuid":      o.get("uuid") or o.get("offer_uuid"),
            "campaign_id":     str(o.get("campaign_id") or ""),
            "campaign_name":   o.get("campaign_name"),
            "status":          str(o.get("status") or ""),
            "bid_type":        str(o.get("bid_type") or ""),
            "bid_rate":        safe_float(o.get("bid_rate") or o.get("bid")),
            "country_code":    str(o.get("country_code") or ""),
            "start_time":      str(o.get("start_time") or ""),
            "end_time":        str(o.get("end_time") or ""),
            "tracking_method": str(o.get("tracking_method") or ""),
            "click_url":       o.get("click_url") or o.get("tracking_link"),
            "target_ad_type":  str(o.get("target_ad_type") or ""),
            "currency":        str(o.get("currency") or ""),
            "maintain_by":     o.get("maintain_by"),
            "_ingested_at":    now_ts(),
        })
    log.info(f"  Fetched {len(out)} offers")
    return out

def fetch_creatives():
    log.info("Fetching Creatives...")
    out = []
    for c in structure_get_all("/api/open/v1/creative"):
        out.append({
            "creative_id":   str(c.get("id") or c.get("creative_id") or ""),
            "creative_name": c.get("name") or c.get("creative_name"),
            "creative_type": str(c.get("type") or c.get("creative_type") or ""),
            "width":         safe_int(c.get("width")),
            "height":        safe_int(c.get("height")),
            "duration":      safe_int(c.get("duration")),
            "file_size":     safe_int(c.get("file_size") or c.get("size")),
            "status":        str(c.get("status") or ""),
            "url":           c.get("url") or c.get("creative_url"),
            "_ingested_at":  now_ts(),
        })
    log.info(f"  Fetched {len(out)} creatives")
    return out

def fetch_audiences():
    log.info("Fetching Audiences...")
    out = []
    for a in structure_get_all("/api/open/v1/audience"):
        out.append({
            "audience_id":   str(a.get("id") or a.get("audience_id") or ""),
            "audience_name": a.get("name") or a.get("audience_name"),
            "audience_type": str(a.get("type") or ""),
            "status":        str(a.get("status") or ""),
            "user_count":    safe_int(a.get("user_count") or a.get("count")),
            "_ingested_at":  now_ts(),
        })
    log.info(f"  Fetched {len(out)} audiences")
    # NOTE: 0 aana NORMAL hai — Mintegral par audiences banaye hi nahi gaye.
    #       load_to_bq isay chup-chaap skip karega (kuch delete nahi hoga),
    #       aur run_failed set NAHI hota. Ye nakami ka sabab nahi hai.
    return out

def fetch_creative_sets():
    log.info("Fetching Creative Sets...")
    out = []
    for cs in structure_get_all("/api/open/v1/creative_set"):
        cids = cs.get("creative_ids") or cs.get("creatives") or []
        if isinstance(cids, list):
            cids = ",".join(str(x) for x in cids)
        out.append({
            "creative_set_id": str(cs.get("id") or ""),
            "name":            cs.get("name"),
            "offer_id":        str(cs.get("offer_id") or ""),
            "status":          str(cs.get("status") or ""),
            "creative_ids":    str(cids),
            "_ingested_at":    now_ts(),
        })
    log.info(f"  Fetched {len(out)} creative sets")
    return out

def fetch_account_balance():
    log.info("Fetching Account Balance...")
    rows = []
    try:
        r = requests.get(f"{API_URL}/api/open/v1/balance",
                         headers=get_headers(), timeout=30)
        data = r.json()
        log.info(f"  Balance response: {str(data)[:200]}")
        if str(data.get("code")) in ("200", "0"):
            d    = data.get("data") or {}
            lst  = d.get("list") or []
            item = lst[0] if lst else d
            bal  = safe_float(item.get("balance") or item.get("amount"))

            # 🔧 v4 FIX 3: Mintegral khud `balance: None` bhej raha hai
            #    (2026-08-25 ke log se saabit; BigQuery mein bhi NULL).
            #    Script ki galti nahi — magar chup rehne se pata nahi chalta.
            if bal is None:
                log.warning("  ⚠️  Mintegral ne balance=None bheja — API par "
                            "balance visibility band ho sakti hai. Account "
                            "manager se poochhein. (Table phir bhi likhi jayegi.)")

            rows.append({
                "date":         str(datetime.utcnow().date()),
                "balance":      bal,
                "currency":     str(item.get("currency") or "USD"),
                "credit_limit": safe_float(item.get("credit_limit")),
                "_ingested_at": now_ts(),
            })
    except Exception as e:
        log.warning(f"  Balance error: {e}")
    # ⚠️ account_balance STRUCTURE_TABLES mein hai → har run par TRUNCATE.
    #    Yani balance ki HISTORY nahi banti, sirf aaj ka row rehta hai.
    return rows

def fetch_app_names():
    """Campaigns se package→app_name mapping."""
    log.info("Fetching App Names from campaigns...")
    packages = {}
    page = 1
    while True:
        try:
            camp_resp = requests.get(
                f"{API_URL}/api/open/v1/campaign",
                params={"page": page, "limit": 100},
                headers=get_headers(), timeout=60,
            ).json()
        except Exception as e:
            log.warning(f"  app_names page {page} error: {e}")
            break
        camp_list = (camp_resp.get("data") or {}).get("list") or []
        if not camp_list:
            break
        for c in camp_list:
            pkg = c.get("package_name")
            if pkg and pkg not in packages:
                packages[pkg] = {
                    "app_name": c.get("campaign_name") or c.get("name"),
                    "platform": c.get("platform"),
                }
        if len(camp_list) < 100:
            break
        page += 1
        if page > 200:
            log.warning("  app_names: 200+ pages — rukte hain")
            break
        time.sleep(0.3)

    rows = [{
        "package_name": pkg,
        "app_name":     info["app_name"],
        "platform":     info["platform"],
        "_ingested_at": now_ts(),
    } for pkg, info in packages.items()]
    log.info(f"  Found {len(packages)} unique package names")
    return rows

# ─── BIGQUERY ────────────────────────────────────────────────────────────────
def get_bq():
    creds = service_account.Credentials.from_service_account_info(
        json.loads(GCP_CREDENTIALS_JSON),
        scopes=["https://www.googleapis.com/auth/cloud-platform"])
    return bigquery.Client(project=GCP_PROJECT, credentials=creds)

def ensure_dataset(client):
    ds_id = f"{GCP_PROJECT}.{BQ_DATASET}"
    try:
        client.get_dataset(ds_id)
    except Exception:
        ds = bigquery.Dataset(ds_id); ds.location = "US"
        client.create_dataset(ds); log.info(f"  Created dataset: {BQ_DATASET}")

def ensure_table(client, name):
    tid = f"{GCP_PROJECT}.{BQ_DATASET}.{name}"
    try:
        client.get_table(tid); return
    except Exception:
        pass
    tbl = bigquery.Table(tid, schema=SCHEMAS[name])
    if name in REPORTING_TABLES:
        tbl.time_partitioning = bigquery.TimePartitioning(field="date")
    client.create_table(tbl)
    log.info(f"  Created table: {name}")

def load_to_bq(client, name, rows):
    """
    🛡️ AHEM: `if not rows: return` — khali fetch par kuch DELETE nahi hota.
    AdMob-1 ne 21-Aug ko yehi guard na hone se ad_units_dim gum kar di thi.
    """
    if not rows:
        log.warning(f"  ⚠️  No rows for {name} — nothing deleted, nothing loaded")
        return

    tid = f"{GCP_PROJECT}.{BQ_DATASET}.{name}"
    if name in REPORTING_TABLES:
        dates = sorted({r["date"] for r in rows if r.get("date")})
        if dates:
            client.query(
                f"DELETE FROM `{tid}` WHERE date BETWEEN '{dates[0]}' AND '{dates[-1]}'"
            ).result()
        job_config = bigquery.LoadJobConfig(
            schema=SCHEMAS[name], write_disposition="WRITE_APPEND")
    else:
        job_config = bigquery.LoadJobConfig(
            schema=SCHEMAS[name], write_disposition="WRITE_TRUNCATE")

    client.load_table_from_json(rows, tid, job_config=job_config).result()
    log.info(f"  ✅ Loaded {len(rows):,} rows → {name}")

# ─── MAIN ────────────────────────────────────────────────────────────────────
def main():
    start, end = get_date_range()
    log.info("🎯 Mintegral Advertiser → BigQuery v4 (14 tables)")
    log.info(f"   Date range: {start} → {end} ({LOOKBACK_DAYS} days)")
    log.info(f"   Dataset:    {BQ_DATASET}")

    bq = get_bq()
    ensure_dataset(bq)
    for name in SCHEMAS:
        ensure_table(bq, name)

    run_failed = False

    # ── REPORTING (parallel) ──
    log.info("\n── Reporting APIs (parallel) ──")
    reporting_fns = {
        "adv_performance_daily": fetch_adv_performance_daily,
        "adv_by_campaign":       fetch_adv_by_campaign,
        "adv_by_offer":          fetch_adv_by_offer,
        "adv_by_location":       fetch_adv_by_location,
        "adv_by_creative":       fetch_adv_by_creative,
        "adv_by_adtype":         fetch_adv_by_adtype,
        "adv_by_package":        fetch_adv_by_package,
    }
    results = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        futures = {ex.submit(fn): name for name, fn in reporting_fns.items()}
        for fut in as_completed(futures):
            name = futures[fut]
            try:
                results[name] = fut.result()
                log.info(f"  ✓ {name}: {len(results[name])} rows")
            except Exception as e:
                # 🛡️ adhoora natija kabhi accept nahi — poori table skip
                log.error(f"  🚨 Failed {name}: {e}")
                results[name] = []
                run_failed = True

    for name, rows in results.items():
        load_to_bq(bq, name, rows)

    # ── STRUCTURE (sequential) ──
    log.info("\n── Structure APIs ──")
    structure_fns = {
        "campaigns":       fetch_campaigns,
        "offers":          fetch_offers,
        "creatives":       fetch_creatives,
        "audiences":       fetch_audiences,
        "account_balance": fetch_account_balance,
        "creative_sets":   fetch_creative_sets,
        "app_names":       fetch_app_names,
    }
    for name, fn in structure_fns.items():
        try:
            load_to_bq(bq, name, fn())
        except Exception as e:
            # 🛡️ TRUNCATE table par adhoori list = baqi sab udh jata
            log.error(f"  🚨 {name} FAILED: {e}")
            run_failed = True

    log.info("\n" + "=" * 60)
    if run_failed:
        log.error("❌ One or more tables FAILED — their data was NOT refreshed "
                  "(existing rows preserved).")
        sys.exit(1)
    log.info("✅ Mintegral Advertiser sync complete!")

if __name__ == "__main__":
    main()
