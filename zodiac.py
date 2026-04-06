import requests
import time
import csv
import logging
import json
import re
from datetime import date, datetime
from tqdm import tqdm

# ── Logging Configuration ────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[logging.FileHandler("crawler.log"), logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
WIKIDATA_SPARQL = "https://query.wikidata.org/sparql"
HEADERS = {"User-Agent": "WikiMarriageCrawler/1.4 (research; contact@example.com)"}
OUTPUT_FILE     = "public_figures_marriages.csv"
REQUEST_DELAY   = 1.5    
BATCH_SIZE      = 200    
MAX_RECORDS     = 1_000_000 
MAX_RETRIES     = 5      

# ── 100+ Occupations ──────────────────────────────────────────────────────────
OCCUPATIONS = [
    # Entertainment & Arts
    ("Actor", "wd:Q33999"), ("Musician", "wd:Q639669"), ("Singer", "wd:Q177220"),
    ("Filmmaker", "wd:Q1028181"), ("Artist", "wd:Q937857"), ("Dancer", "wd:Q40502"),
    ("Comedian", "wd:Q245068"), ("Fashion Designer", "wd:Q1541249"), ("Poet", "wd:Q49757"),
    ("Painter", "wd:Q1028181"), ("Sculptor", "wd:Q1281618"), ("Choreographer", "wd:Q214970"),
    ("Composer", "wd:Q36834"), ("Screenwriter", "wd:Q28389"), ("Photographer", "wd:Q33231"),
    
    # Media & Internet
    ("Journalist", "wd:Q3665646"), ("YouTuber", "wd:Q10800557"), ("TikToker", "wd:Q10798782"),
    ("Influencer", "wd:Q10871364"), ("Podcaster", "wd:Q61662821"), ("Blogger", "wd:Q11774849"),
    ("News Anchor", "wd:Q483526"), ("Radio Personality", "wd:Q613045"),

    # Science & Academic
    ("Scientist", "wd:Q901"), ("Psychologist", "wd:Q232251"), ("Professor", "wd:Q121594"),
    ("Physicist", "wd:Q169470"), ("Chemist", "wd:Q593644"), ("Biologist", "wd:Q161733"),
    ("Mathematician", "wd:Q170790"), ("Astronomer", "wd:Q11063"), ("Sociologist", "wd:Q212238"),
    ("Historian", "wd:Q201788"), ("Economist", "wd:Q188094"), ("Philosopher", "wd:Q4964182"),
    ("Linguist", "wd:Q14467526"), ("Archaeologist", "wd:Q36214"), ("Anthropologist", "wd:Q28539"),
    ("Neuroscientist", "wd:Q15729785"), ("Geologist", "wd:Q520549"),

    # Tech & Engineering
    ("Programmer", "wd:Q5482740"), ("Software Engineer", "wd:Q5482740"), ("Architect", "wd:Q42973"),
    ("Civil Engineer", "wd:Q15862211"), ("Mechanical Engineer", "wd:Q1930113"), ("Inventor", "wd:Q205375"),
    ("Web Developer", "wd:Q5482740"), ("Data Scientist", "wd:Q19420845"), ("Astronaut", "wd:Q11631"),

    # Professional & Law
    ("Lawyer", "wd:Q40348"), ("Judge", "wd:Q16533"), ("Politician", "wd:Q82955"),
    ("Diplomat", "wd:Q193391"), ("Businessperson", "wd:Q211236"), ("Accountant", "wd:Q131353"),
    ("CEO", "wd:Q43825"), ("Actuary", "wd:Q192931"), ("Consultant", "wd:Q1210156"),

    # Healthcare
    ("Physician", "wd:Q39631"), ("Nurse", "wd:Q186353"), ("Surgeon", "wd:Q171174"),
    ("Dentist", "wd:Q27349"), ("Pharmacist", "wd:Q105186"), ("Veterinarian", "wd:Q169515"),
    ("Psychiatrist", "wd:Q336214"), ("Therapist", "wd:Q1919864"),

    # Blue Collar & Trades
    ("Construction Worker", "wd:Q1195666"), ("Electrician", "wd:Q12056910"), ("Plumber", "wd:Q1093116"),
    ("Carpenter", "wd:Q1060935"), ("Mechanic", "wd:Q1915421"), ("Farmer", "wd:Q131534"),
    ("Baker", "wd:Q729095"), ("Butcher", "wd:Q436630"), ("Chef", "wd:Q153051"),
    ("Tailor", "wd:Q153123"), ("Gardener", "wd:Q1327150"), ("Miner", "wd:Q444743"),
    ("Driver", "wd:Q152140"), ("Pilot", "wd:Q209296"), ("Firefighter", "wd:Q107711"),
    ("Police Officer", "wd:Q107388"), ("Soldier", "wd:Q49913"), ("Sailor", "wd:Q205316"),

    # Sports
    ("Athlete", "wd:Q2526255"), ("Footballer", "wd:Q9314"), ("Basketball Player", "wd:Q3665646"),
    ("Tennis Player", "wd:Q10833314"), ("Chess Player", "wd:Q10873124"), ("Coach", "wd:Q41583"),
    ("Referee", "wd:Q165301"), ("Mountain Climber", "wd:Q11333113"), ("Explorer", "wd:Q119000"),

    # Religious & Service
    ("Priest", "wd:Q42603"), ("Rabbi", "wd:Q133485"), ("Monk", "wd:Q73370"), ("Nun", "wd:Q193526"),
    ("Social Worker", "wd:Q1551065"), ("Librarian", "wd:Q182436"), ("Teacher", "wd:Q37226")
]

SPARQL_QUERY = """
SELECT DISTINCT
  ?person ?personLabel ?dob
  ?spouse ?spouseLabel ?spouseDob
  ?marriageDate ?divorceDate
WHERE {{
  ?person wdt:P31 wd:Q5 .
  ?person wdt:P106 {occ_id} .
  ?person wdt:P569 ?dob .
  FILTER(YEAR(?dob) >= 1940)
  ?person p:P26 ?marriageStatement .
  ?marriageStatement ps:P26 ?spouse .
  ?marriageStatement pq:P580 ?marriageDate .
  ?spouse wdt:P569 ?spouseDob .
  OPTIONAL {{ ?marriageStatement pq:P582 ?divorceDate . }}
  SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
}}
LIMIT {limit}
OFFSET {offset}
"""

# ── Helpers ───────────────────────────────────────────────────────────────────
def clean_json_string(raw_text: str) -> str:
    """Removes control characters that crash the JSON parser."""
    return re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]', '', raw_text)

def zodiac(d: date) -> str:
    # Format: ((month, day), "Sign") -> The tuple represents the LAST day of that sign.
    boundaries = [
        ((1, 19), "Capricorn"),
        ((2, 18), "Aquarius"),
        ((3, 20), "Pisces"),
        ((4, 19), "Aries"),
        ((5, 20), "Taurus"),
        ((6, 20), "Gemini"),
        ((7, 22), "Cancer"),
        ((8, 22), "Leo"),
        ((9, 22), "Virgo"),
        ((10, 22), "Libra"),
        ((11, 21), "Scorpio"),
        ((12, 21), "Sagittarius")
    ]
    
    # Create a tuple of the target date
    target = (d.month, d.day)
    
    for end_date, sign in boundaries:
        if target <= end_date:
            return sign
            
    # If the date is after Dec 21, it wraps around back to Capricorn
    return "Capricorn"

def parse_date(val: str | None) -> date | None:
    if not val: return None
    try: return datetime.fromisoformat(val.replace("Z", "+00:00")).date()
    except: return None

# ── Data Extraction ──────────────────────────────────────────────────────────
def extract_row(b: dict, occ_name: str) -> dict | None:
    try:
        dob        = parse_date(b.get("dob", {}).get("value"))
        spouse_dob = parse_date(b.get("spouseDob", {}).get("value"))
        married_on = parse_date(b.get("marriageDate", {}).get("value"))
        divorced   = parse_date(b.get("divorceDate", {}).get("value"))

        if not all([dob, spouse_dob, married_on]): return None

        # --- Duration Logic ---
        end_date = divorced or date.today()
        days_diff = (end_date - married_on).days
        
        # Guard against bad Wikidata dates (e.g., divorce before marriage)
        if days_diff < 0:
            duration_days = 0
            duration_text = "Invalid"
        else:
            duration_days = days_diff
            duration_text = f"{days_diff // 365}y {(days_diff % 365) // 30}m"

        return {
            "person_id":   b.get("person", {}).get("value", "").split("/")[-1],
            "person_name": b.get("personLabel", {}).get("value", ""),
            "person_dob":  dob.isoformat(),
            "person_zodiac": zodiac(dob),
            "occupation":  occ_name,
            "spouse_id":   b.get("spouse", {}).get("value", "").split("/")[-1],
            "spouse_name": b.get("spouseLabel", {}).get("value", ""),
            "spouse_dob":  spouse_dob.isoformat(),
            "spouse_zodiac": zodiac(spouse_dob),
            "married_on":  married_on.isoformat(),
            "divorced_on": divorced.isoformat() if divorced else "",
            "marriage_status": "divorced" if divorced else "ongoing",
            "duration_days": duration_days,
            "duration_str": duration_text,
            "age_at_marriage": (married_on - dob).days // 365,
            "spouse_age_at_marriage": (married_on - spouse_dob).days // 365,
            "zodiac_pairing": " × ".join(sorted([zodiac(dob), zodiac(spouse_dob)])),
        }
    except Exception as e:
        logger.debug(f"Row skip: {e}")
        return None

# ── The Tank-Proof Request Logic ─────────────────────────────────────────────
def run_sparql(query: str, offset: int) -> list[dict]:
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(WIKIDATA_SPARQL, params={"query": query, "format": "json"}, 
                                headers=HEADERS, timeout=120)
            
            if resp.status_code == 429:
                wait = int(resp.headers.get("Retry-After", 30))
                logger.warning(f"Rate limited. Waiting {wait}s...")
                time.sleep(wait)
                continue
            
            resp.raise_for_status()
            cleaned_text = clean_json_string(resp.text)
            try:
                data = json.loads(cleaned_text, strict=False)
                return data.get("results", {}).get("bindings", [])
            except json.JSONDecodeError as je:
                logger.error(f"JSON Parse Error at offset {offset}: {je}")
                return []

        except Exception as e:
            wait_time = (attempt + 1) * 10
            logger.error(f"Attempt {attempt+1} failed: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(wait_time)
    return []

# ── Main ──────────────────────────────────────────────────────────────────────
FIELDNAMES = [
    "person_id", "person_name", "person_dob", "person_zodiac", "occupation",
    "spouse_id", "spouse_name", "spouse_dob", "spouse_zodiac",
    "married_on", "divorced_on", "marriage_status", "duration_days", "duration_str",
    "age_at_marriage", "spouse_age_at_marriage", "zodiac_pairing",
]

def crawl():
    logger.info("Starting Wiki Marriage Crawler (V1.4 - tracking days)...")
    seen, total = set(), 0

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        pbar = tqdm(desc="Total Records", unit="rec")

        for occ_name, occ_id in OCCUPATIONS:
            logger.info(f"--- Processing: {occ_name} ---")
            offset, occ_total = 0, 0
            
            while True:
                if MAX_RECORDS and total >= MAX_RECORDS: break

                query = SPARQL_QUERY.format(occ_id=occ_id, limit=BATCH_SIZE, offset=offset)
                bindings = run_sparql(query, offset)
                
                if not bindings: break

                for b in bindings:
                    row = extract_row(b, occ_name)
                    if not row: continue

                    key = (row["person_id"], row["spouse_id"], row["married_on"])
                    if key in seen: continue
                    seen.add(key)

                    writer.writerow(row)
                    total += 1
                    occ_total += 1
                    pbar.update(1)

                f.flush()
                if len(bindings) < BATCH_SIZE: break
                offset += BATCH_SIZE
                time.sleep(REQUEST_DELAY)

    pbar.close()
    logger.info(f"Complete. {total} records saved to {OUTPUT_FILE}")

if __name__ == "__main__":
    crawl()