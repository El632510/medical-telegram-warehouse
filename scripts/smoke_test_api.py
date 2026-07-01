"""
scripts/smoke_test_api.py

Quick end-to-end check of the 4 analytical endpoints. Run this with the
API already up (`uvicorn api.main:app --reload`) to confirm each route
returns data and to surface the most common "no data" causes.

Usage:
    python scripts/smoke_test_api.py
    python scripts/smoke_test_api.py --base-url http://127.0.0.1:8000 --channel CheMed123
"""

import argparse
import sys
import requests


def check(name: str, resp: requests.Response, data_key: str | None = None):
    print(f"\n--- {name} ---")
    print(f"GET {resp.url}")
    print(f"status: {resp.status_code}")

    if resp.status_code != 200:
        print(f"BODY: {resp.text[:500]}")
        return False

    body = resp.json()
    items = body.get(data_key) if data_key else body
    count = len(items) if isinstance(items, list) else "n/a"
    print(f"item count: {count}")

    if isinstance(items, list) and count == 0:
        print("⚠️  Empty result set -- see troubleshooting notes below.")
        return False
    if count != "n/a":
        print(f"sample: {items[0]}")
    return True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--channel", default="CheMed123", help="channel_name to test activity endpoint with")
    parser.add_argument("--keyword", default="paracetamol", help="keyword to test search endpoint with")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    results = {}

    # 0. Health check
    try:
        r = requests.get(f"{base}/", timeout=5)
        print(f"Health check: {r.status_code} {r.json()}")
    except requests.exceptions.ConnectionError:
        print(f"❌ Could not connect to {base}. Is `uvicorn api.main:app --reload` running?")
        sys.exit(1)

    results["top-products"] = check(
        "Top Products",
        requests.get(f"{base}/api/reports/top-products", params={"limit": 10}),
        data_key="results",
    )
    results["channel-activity"] = check(
        "Channel Activity",
        requests.get(f"{base}/api/channels/{args.channel}/activity"),
        data_key="daily_activity",
    )
    results["message-search"] = check(
        "Message Search",
        requests.get(f"{base}/api/search/messages", params={"query": args.keyword, "limit": 10}),
        data_key="results",
    )
    results["visual-content"] = check(
        "Visual Content Stats",
        requests.get(f"{base}/api/reports/visual-content"),
        data_key="results",
    )

    print("\n=== SUMMARY ===")
    for name, ok in results.items():
        print(f"{name}: {'✅ OK' if ok else '⚠️ check above'}")

    if not all(results.values()):
        print(
            "\nIf one or more endpoints returned 0 rows or errored, check, in order:\n"
            "  1. Did `dbt run` actually populate marts.* tables? "
            "     -> psql: SELECT COUNT(*) FROM marts.fct_messages;\n"
            "  2. Is the API connecting to the SAME database/port your dbt profiles.yml "
            "     points to? Compare POSTGRES_DB/HOST/PORT in .env against profiles.yml.\n"
            "  3. Schema name casing -- Postgres folds unquoted identifiers to lowercase. "
            "     If your dbt_project.yml or profiles.yml quotes the schema as \"Marts\" "
            "     or similar, 'marts.fct_messages' in raw SQL won't match.\n"
            "  4. For channel-activity: does `--channel` exactly match a channel_name "
            "     value in dim_channels (case-sensitive)? "
            "     -> psql: SELECT DISTINCT channel_name FROM marts.dim_channels;\n"
            "  5. For message-search: does the keyword actually appear in message_text? "
            "     try a very common word as a sanity check.\n"
        )


if __name__ == "__main__":
    main()
