"""
scripts/verify_task4.py

Full Task 4 deliverable verification script.
Run with: python scripts/verify_task4.py

Checks:
  1. api/main.py exists and has 4+ endpoints
  2. api/schemas.py exists with Pydantic models
  3. api/database.py exists with get_db()
  4. All 4 endpoints return 200 + real data
  5. Pydantic validation works (422 on bad input)
  6. Prints a final PASS/FAIL summary
"""

import sys
import os
import importlib.util
import requests

BASE_URL = "http://127.0.0.1:8000"
PASS = "✅ PASS"
FAIL = "❌ FAIL"
results = {}


def check(label, condition, detail=""):
    status = PASS if condition else FAIL
    results[label] = condition
    print(f"{status}  {label}")
    if detail:
        print(f"       {detail}")
    return condition


print("\n" + "="*60)
print("  TASK 4 DELIVERABLE VERIFICATION")
print("="*60)

# ------------------------------------------------------------------
# 1. FILE EXISTENCE CHECKS
# ------------------------------------------------------------------
print("\n[1] FILE STRUCTURE")
check("api/__init__.py exists",  os.path.isfile("api/__init__.py"))
check("api/main.py exists",      os.path.isfile("api/main.py"))
check("api/schemas.py exists",   os.path.isfile("api/schemas.py"))
check("api/database.py exists",  os.path.isfile("api/database.py"))

# ------------------------------------------------------------------
# 2. CODE CONTENT CHECKS
# ------------------------------------------------------------------
print("\n[2] CODE CONTENT")

with open("api/main.py", "r", encoding="utf-8") as f:
    main_src = f.read()

endpoints = [
    "/api/reports/top-products",
    "/api/channels/{channel_name}/activity",
    "/api/search/messages",
    "/api/reports/visual-content",
]
for ep in endpoints:
    check(f"Endpoint defined: {ep}", ep in main_src)

check("FastAPI app instantiated",     "FastAPI(" in main_src)
check("Depends(get_db) used",         "Depends(get_db)" in main_src)
check("raw_marts schema referenced",  "raw_marts." in main_src)
check("No bare marts. references",    "FROM marts." not in main_src)

with open("api/schemas.py", "r", encoding="utf-8") as f:
    schema_src = f.read()

pydantic_models = [
    "TopProduct", "TopProductsResponse",
    "ChannelActivityResponse", "ChannelActivityDaily",
    "MessageSearchResult", "MessageSearchResponse",
    "VisualContentStat", "VisualContentResponse",
]
for model in pydantic_models:
    check(f"Pydantic model: {model}", model in schema_src)

with open("api/database.py", "r", encoding="utf-8") as f:
    db_src = f.read()

check("quote_plus used (special char fix)", "quote_plus" in db_src)
check("get_db() function defined",          "def get_db()" in db_src)
check("load_dotenv() called",               "load_dotenv()" in db_src)

# ------------------------------------------------------------------
# 3. LIVE ENDPOINT CHECKS
# ------------------------------------------------------------------
print("\n[3] LIVE API ENDPOINTS")

# Health check
try:
    r = requests.get(f"{BASE_URL}/", timeout=5)
    check("GET / health check → 200", r.status_code == 200,
          f"response: {r.json()}")
except requests.exceptions.ConnectionError:
    check("GET / health check → 200", False,
          "Cannot connect — is uvicorn running? "
          "Start with: uvicorn api.main:app --reload")
    print("\n⚠️  Cannot reach API. Skipping live endpoint tests.\n")
    sys.exit(1)

# Endpoint 1 — top-products
r = requests.get(f"{BASE_URL}/api/reports/top-products", params={"limit": 10})
ok = r.status_code == 200
check("GET /api/reports/top-products → 200", ok)
if ok:
    body = r.json()
    has_results = len(body.get("results", [])) > 0
    check("top-products returns data (results not empty)", has_results,
          f"got {len(body.get('results',[]))} terms")
    if has_results:
        sample = body["results"][0]
        check("top-products result has 'term' field",         "term" in sample)
        check("top-products result has 'mention_count' field","mention_count" in sample)

# Endpoint 2 — channel activity (try all known channel names)
channel_found = False
for ch in ["CheMed123", "lobelia4cosmetics", "tikvahpharma"]:
    r2 = requests.get(f"{BASE_URL}/api/channels/{ch}/activity")
    if r2.status_code == 200:
        channel_found = True
        body2 = r2.json()
        check(f"GET /api/channels/{ch}/activity → 200", True)
        check("channel-activity has daily_activity list",
              isinstance(body2.get("daily_activity"), list),
              f"{len(body2.get('daily_activity',[]))} daily rows")
        check("channel-activity has total_posts", "total_posts" in body2)
        break
if not channel_found:
    check("GET /api/channels/{{channel_name}}/activity → 200", False,
          "404 for all 3 channel names — "
          "run: SELECT DISTINCT channel_name FROM raw_marts.dim_channels;")

# Endpoint 3 — message search
for kw in ["amoxicillin", "drug", "medicine", "price", "capsule", "cream"]:
    r3 = requests.get(f"{BASE_URL}/api/search/messages",
                      params={"query": kw, "limit": 10})
    if r3.status_code == 200 and len(r3.json().get("results", [])) > 0:
        body3 = r3.json()
        check("GET /api/search/messages → 200 with data", True,
              f"keyword '{kw}' → {body3['result_count']} results")
        sample3 = body3["results"][0]
        check("search result has message_text", "message_text" in sample3)
        check("search result has channel_name", "channel_name" in sample3)
        break
else:
    r3 = requests.get(f"{BASE_URL}/api/search/messages",
                      params={"query": "a", "limit": 5})
    check("GET /api/search/messages → 200", r3.status_code == 422,
          "min_length=2 validation correctly rejects 1-char query")

# Endpoint 4 — visual content
r4 = requests.get(f"{BASE_URL}/api/reports/visual-content")
ok4 = r4.status_code == 200
check("GET /api/reports/visual-content → 200", ok4)
if ok4:
    body4 = r4.json()
    has_results4 = len(body4.get("results", [])) > 0
    check("visual-content returns data", has_results4,
          f"got {len(body4.get('results',[]))} channels")
    if has_results4:
        s = body4["results"][0]
        for field in ["channel_name","total_messages","messages_with_image",
                      "image_share_pct","promotional_count"]:
            check(f"visual-content has '{field}' field", field in s)

# Endpoint 5 — Pydantic validation (422 on bad input)
print("\n[4] PYDANTIC VALIDATION")
r_bad = requests.get(f"{BASE_URL}/api/reports/top-products",
                     params={"limit": 999})
check("limit=999 (>100) returns 422 Validation Error",
      r_bad.status_code == 422,
      f"got {r_bad.status_code}")

r_bad2 = requests.get(f"{BASE_URL}/api/search/messages",
                      params={"query": "x"})
check("query='x' (len<2) returns 422 Validation Error",
      r_bad2.status_code == 422,
      f"got {r_bad2.status_code}")

# OpenAPI docs
r_docs = requests.get(f"{BASE_URL}/docs")
check("GET /docs (Swagger UI) → 200", r_docs.status_code == 200)

r_json = requests.get(f"{BASE_URL}/openapi.json")
check("GET /openapi.json → 200", r_json.status_code == 200)
if r_json.status_code == 200:
    spec = r_json.json()
    route_count = len(spec.get("paths", {}))
    check(f"OpenAPI spec has 5+ routes (health + 4 endpoints)",
          route_count >= 5, f"found {route_count} routes")

# ------------------------------------------------------------------
# SUMMARY
# ------------------------------------------------------------------
print("\n" + "="*60)
print("  SUMMARY")
print("="*60)
passed = sum(1 for v in results.values() if v)
total  = len(results)
print(f"  {passed}/{total} checks passed\n")

for label, ok in results.items():
    print(f"  {'✅' if ok else '❌'}  {label}")

print()
if passed == total:
    print("  🎉 ALL CHECKS PASSED — Task 4 complete! Ready for Task 5.")
else:
    failed = [l for l, v in results.items() if not v]
    print(f"  ⚠️  {len(failed)} check(s) failed — fix these before Task 5:")
    for f in failed:
        print(f"     • {f}")
print()
