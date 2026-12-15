#!/usr/bin/env python3
"""Multi-project MongoDB -> Ripple Views -> Elasticsearch simulation & consistency verifier.

Simulates concurrent mutations across multiple projects at different rates over a
configurable duration (default: 5 minutes), waits for Ripple Views to become quiescent
via `GET /v1/stats`, and verifies that every Elasticsearch index is 100% consistent
with the latest MongoDB state.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any

from pymongo import MongoClient

COLORS = ["black", "white", "red", "blue", "green", "navy", "olive"]
SIZES = ["XS", "S", "M", "L", "XL"]
CATEGORIES = ["footwear", "apparel", "accessories", "outdoor", "electronics"]
CURRENCIES = ["EUR", "USD", "GBP"]

AGG_MATCH = "$match"
AGG_SAMPLE = "$sample"


def now_ms() -> int:
    return int(time.time() * 1000)


def http_json(
    method: str,
    url: str,
    payload: Any | None = None,
    timeout: float = 10.0,
) -> tuple[int, Any]:
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"Unsupported URL scheme: {url!r}")
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # nosec B310
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            body = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            body = raw
        return exc.code, body


def wait_for_services(mongo_uri: str, es_url: str, ripple_url: str, timeout_s: float = 60.0) -> None:
    deadline = time.time() + timeout_s
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            client = MongoClient(mongo_uri, serverSelectionTimeoutMS=1500)
            client.admin.command("ping")
            client.close()
            es_code, _ = http_json("GET", f"{es_url}/_cluster/health", timeout=2.0)
            rv_code, _ = http_json("GET", f"{ripple_url}/healthz", timeout=2.0)
            if es_code == 200 and rv_code == 200:
                return
        except Exception as exc:
            last_err = exc
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for MongoDB, Elasticsearch, and Ripple Views: {last_err}")


@dataclass
class ProjectWorkload:
    project_id: str
    rate_per_sec: float
    destination: str = ""
    mutations: int = 0
    errors: list[str] = field(default_factory=list)
    by_op: dict[str, int] = field(default_factory=dict)


def parse_projects(spec: str) -> list[ProjectWorkload]:
    out: list[ProjectWorkload] = []
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if ":" not in part:
            raise ValueError(f"Expected <project_id>:<rate_per_sec>, got {part!r}")
        pid, rate_str = part.split(":", 1)
        rate = float(rate_str)
        if rate <= 0:
            raise ValueError(f"Rate must be > 0 for project {pid!r}")
        out.append(ProjectWorkload(project_id=pid.strip(), rate_per_sec=rate))
    if not out:
        raise ValueError("At least one project must be specified")
    return out


def seed_project(db: Any, project_id: str, initial_products: int, rng: random.Random) -> None:
    db.products.delete_many({"projectId": project_id})
    db.variants.delete_many({"projectId": project_id})
    db.prices.delete_many({"projectId": project_id})

    ts = now_ms()
    products, variants, prices = [], [], []
    for i in range(1, initial_products + 1):
        prod_id = f"prod-{i:04d}"
        products.append(
            {
                "_id": f"{project_id}:{prod_id}",
                "projectId": project_id,
                "productId": prod_id,
                "name": f"{project_id} Product {i}",
                "category": rng.choice(CATEGORIES),
                "active": True,
                "version": 1,
                "updatedAt": ts,
            }
        )
        for v_idx in range(1, rng.randint(2, 3) + 1):
            var_id = f"{prod_id}-v{v_idx}"
            sku = f"SKU-{project_id}-{i:04d}-{v_idx}"
            variants.append(
                {
                    "_id": f"{project_id}:{var_id}",
                    "projectId": project_id,
                    "variantId": var_id,
                    "productId": prod_id,
                    "sku": sku,
                    "color": rng.choice(COLORS),
                    "size": rng.choice(SIZES),
                    "stock": rng.randint(0, 200),
                    "updatedAt": ts,
                }
            )
            for p_idx, currency in enumerate(rng.sample(CURRENCIES, k=rng.randint(1, 2)), start=1):
                price_id = f"{var_id}-p{p_idx}"
                prices.append(
                    {
                        "_id": f"{project_id}:{price_id}",
                        "projectId": project_id,
                        "priceId": price_id,
                        "sku": sku,
                        "currency": currency,
                        "amountCents": rng.randint(500, 25000),
                        "updatedAt": ts,
                    }
                )

    if products:
        db.products.insert_many(products)
    if variants:
        db.variants.insert_many(variants)
    if prices:
        db.prices.insert_many(prices)


def onboard_project(ripple_url: str, project_id: str, timeout_s: float = 60.0) -> str:
    code, body = http_json("POST", f"{ripple_url}/v1/projects", {"project_id": project_id})
    if code not in (201, 409):
        raise RuntimeError(f"POST /v1/projects failed for {project_id}: {code} {body}")

    code, body = http_json(
        "POST",
        f"{ripple_url}/v1/projects/{project_id}/views/product-catalog/instances/main/enable",
    )
    if code not in (202, 409):
        raise RuntimeError(f"enable failed for {project_id}: {code} {body}")

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        code, body = http_json("GET", f"{ripple_url}/v1/projects/{project_id}")
        if code == 200:
            cur = (
                body.get("project", {})
                .get("views", {})
                .get("product-catalog", {})
                .get("instances", {})
                .get("main", {})
                .get("current", {})
            )
            if cur.get("phase") == "ready" and cur.get("destination"):
                return str(cur["destination"])
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for project {project_id} view instance to become ready")


def notify_changes(ripple_url: str, changes: list[dict[str, Any]]) -> None:
    if not changes:
        return
    code, body = http_json("POST", f"{ripple_url}/v1/changes", {"changes": changes})
    if code != 200:
        raise RuntimeError(f"POST /v1/changes failed: {code} {body}")


def sample_one(collection: Any, project_id: str) -> dict[str, Any] | None:
    docs = list(collection.aggregate([{AGG_MATCH: {"projectId": project_id}}, {AGG_SAMPLE: {"size": 1}}]))
    return docs[0] if docs else None


def change_event(project_id: str, entity_type: str, entity_id: str, ts: int | None = None) -> dict[str, Any]:
    return {
        "project_id": project_id,
        "entity_type": entity_type,
        "entity_id": entity_id,
        "changed_at": now_ms() if ts is None else ts,
    }


def op_update_price(db: Any, pid: str, rng: random.Random, _seq: int) -> list[dict[str, Any]]:
    doc = sample_one(db.prices, pid)
    if not doc:
        return []
    db.prices.update_one(
        {"_id": doc["_id"]},
        {"$set": {"amountCents": rng.randint(500, 25000), "currency": rng.choice(CURRENCIES), "updatedAt": now_ms()}},
    )
    return [change_event(pid, "Price", doc["priceId"])]


def op_create_price(db: Any, pid: str, rng: random.Random, seq: int) -> list[dict[str, Any]]:
    variant = sample_one(db.variants, pid)
    if not variant:
        return []
    price_id = f"price-dyn-{seq}"
    db.prices.insert_one(
        {
            "_id": f"{pid}:{price_id}",
            "projectId": pid,
            "priceId": price_id,
            "sku": variant["sku"],
            "currency": rng.choice(CURRENCIES),
            "amountCents": rng.randint(500, 25000),
            "updatedAt": now_ms(),
        }
    )
    return [change_event(pid, "Price", price_id)]


def op_delete_price(db: Any, pid: str, _rng: random.Random, _seq: int) -> list[dict[str, Any]]:
    doc = sample_one(db.prices, pid)
    if not doc:
        return []
    owning_variants = list(db.variants.find({"projectId": pid, "sku": doc["sku"]}, {"variantId": 1}))
    db.prices.delete_one({"_id": doc["_id"]})
    ts = now_ms()
    return [change_event(pid, "Variant", v["variantId"], ts) for v in owning_variants]


def op_update_variant(db: Any, pid: str, rng: random.Random, _seq: int) -> list[dict[str, Any]]:
    variant = sample_one(db.variants, pid)
    if not variant:
        return []
    db.variants.update_one(
        {"_id": variant["_id"]},
        {
            "$set": {
                "stock": rng.randint(0, 500),
                "color": rng.choice(COLORS),
                "size": rng.choice(SIZES),
                "updatedAt": now_ms(),
            }
        },
    )
    return [change_event(pid, "Variant", variant["variantId"])]


def op_create_variant(db: Any, pid: str, rng: random.Random, seq: int) -> list[dict[str, Any]]:
    prod = sample_one(db.products, pid)
    if not prod:
        return []
    var_id = f"var-dyn-{seq}"
    sku = f"SKU-{pid}-DYN-{seq}"
    price_id = f"price-dyn-{seq}"
    ts = now_ms()
    db.variants.insert_one(
        {
            "_id": f"{pid}:{var_id}",
            "projectId": pid,
            "variantId": var_id,
            "productId": prod["productId"],
            "sku": sku,
            "color": rng.choice(COLORS),
            "size": rng.choice(SIZES),
            "stock": rng.randint(1, 100),
            "updatedAt": ts,
        }
    )
    db.prices.insert_one(
        {
            "_id": f"{pid}:{price_id}",
            "projectId": pid,
            "priceId": price_id,
            "sku": sku,
            "currency": rng.choice(CURRENCIES),
            "amountCents": rng.randint(500, 25000),
            "updatedAt": ts,
        }
    )
    return [change_event(pid, "Variant", var_id)]


def op_delete_variant(db: Any, pid: str, _rng: random.Random, _seq: int) -> list[dict[str, Any]]:
    variant = sample_one(db.variants, pid)
    if not variant:
        return []
    db.prices.delete_many({"projectId": pid, "sku": variant["sku"]})
    db.variants.delete_one({"_id": variant["_id"]})
    return [change_event(pid, "Product", variant["productId"])]


def op_update_product(db: Any, pid: str, rng: random.Random, _seq: int) -> list[dict[str, Any]]:
    prod = sample_one(db.products, pid)
    if not prod:
        return []
    new_ver = int(prod.get("version", 0)) + 1
    db.products.update_one(
        {"_id": prod["_id"]},
        {
            "$set": {
                "name": f"{pid} {prod['productId']} v{new_ver}",
                "category": rng.choice(CATEGORIES),
                "active": rng.random() > 0.1,
                "version": new_ver,
                "updatedAt": now_ms(),
            }
        },
    )
    return [change_event(pid, "Product", prod["productId"])]


def op_create_product(db: Any, pid: str, rng: random.Random, seq: int) -> list[dict[str, Any]]:
    prod_id = f"prod-dyn-{seq}"
    var_id = f"{prod_id}-v1"
    sku = f"SKU-{pid}-P{seq}"
    price_id = f"{var_id}-p1"
    ts = now_ms()
    db.products.insert_one(
        {
            "_id": f"{pid}:{prod_id}",
            "projectId": pid,
            "productId": prod_id,
            "name": f"{pid} New Product {seq}",
            "category": rng.choice(CATEGORIES),
            "active": True,
            "version": 1,
            "updatedAt": ts,
        }
    )
    db.variants.insert_one(
        {
            "_id": f"{pid}:{var_id}",
            "projectId": pid,
            "variantId": var_id,
            "productId": prod_id,
            "sku": sku,
            "color": rng.choice(COLORS),
            "size": rng.choice(SIZES),
            "stock": rng.randint(1, 100),
            "updatedAt": ts,
        }
    )
    db.prices.insert_one(
        {
            "_id": f"{pid}:{price_id}",
            "projectId": pid,
            "priceId": price_id,
            "sku": sku,
            "currency": rng.choice(CURRENCIES),
            "amountCents": rng.randint(500, 25000),
            "updatedAt": ts,
        }
    )
    return [change_event(pid, "Product", prod_id)]


def op_delete_product(db: Any, pid: str, _rng: random.Random, _seq: int) -> list[dict[str, Any]]:
    if db.products.count_documents({"projectId": pid}) <= 5:
        return []
    prod = sample_one(db.products, pid)
    if not prod:
        return []
    skus = [v["sku"] for v in db.variants.find({"projectId": pid, "productId": prod["productId"]}, {"sku": 1})]
    if skus:
        db.prices.delete_many({"projectId": pid, "sku": {"$in": skus}})
    db.variants.delete_many({"projectId": pid, "productId": prod["productId"]})
    db.products.delete_one({"_id": prod["_id"]})
    return [change_event(pid, "Product", prod["productId"])]


MUTATION_OPS = [
    ("update_price", 35, op_update_price),
    ("update_variant", 25, op_update_variant),
    ("update_product", 15, op_update_product),
    ("create_price", 6, op_create_price),
    ("delete_price", 5, op_delete_price),
    ("create_variant", 5, op_create_variant),
    ("delete_variant", 3, op_delete_variant),
    ("create_product", 4, op_create_product),
    ("delete_product", 2, op_delete_product),
]


def run_project_producer(
    workload: ProjectWorkload,
    mongo_uri: str,
    mongo_db: str,
    ripple_url: str,
    end_time: float,
    seed: int,
) -> None:
    rng = random.Random(seed)  # nosec B311
    client = MongoClient(mongo_uri)
    db = client[mongo_db]
    seq = 10_000
    interval = 1.0 / workload.rate_per_sec
    op_weights = [w for _, w, _ in MUTATION_OPS]

    try:
        while time.time() < end_time:
            tick_start = time.time()
            op_name, _, op_fn = rng.choices(MUTATION_OPS, weights=op_weights, k=1)[0]
            seq += 1
            try:
                changes = op_fn(db, workload.project_id, rng, seq)
                if changes:
                    notify_changes(ripple_url, changes)
                    workload.mutations += 1
                    workload.by_op[op_name] = workload.by_op.get(op_name, 0) + 1
            except Exception as exc:
                workload.errors.append(f"{op_name}: {exc}")

            sleep_s = max(0.0, interval - (time.time() - tick_start))
            if sleep_s > 0:
                time.sleep(min(sleep_s, max(0.0, end_time - time.time())))
    finally:
        client.close()


def is_stats_quiescent(stats: dict[str, Any]) -> bool:
    idx = stats["index"]
    dem = stats["demand"]
    lc = stats["lifecycle"]
    return (
        idx["ready_sources"] == 0
        and idx["in_flight_sources"] == 0
        and not idx["source_has_overflow"]
        and idx["ready_views"] == 0
        and idx["in_flight_views"] == 0
        and not idx["view_has_overflow"]
        and dem["in_flight_resolutions"] == 0
        and dem["in_flight_refreshes"] == 0
        and lc["pending_tasks"] == 0
        and lc["in_flight_tasks"] == 0
    )


def wait_for_quiescence(ripple_url: str, timeout_s: float) -> dict[str, Any]:
    deadline = time.time() + timeout_s
    consecutive_quiet = 0
    last_stats: dict[str, Any] = {}
    while time.time() < deadline:
        code, stats = http_json("GET", f"{ripple_url}/v1/stats")
        if code == 200:
            last_stats = stats
            consecutive_quiet = consecutive_quiet + 1 if is_stats_quiescent(stats) else 0
            if consecutive_quiet >= 3:
                return stats
        time.sleep(0.25)
    raise RuntimeError(f"Timed out waiting for Ripple Views quiescence; last /v1/stats={last_stats}")


def build_expected_product_doc(
    project_id: str,
    prod: dict[str, Any],
    raw_variants: list[dict[str, Any]],
    prices_by_sku: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    pid = str(prod["productId"])
    variants_out = []
    amounts: list[int] = []
    total_stock = 0

    for v in sorted(raw_variants, key=lambda x: str(x["variantId"])):
        stock = int(v.get("stock", 0))
        total_stock += stock
        raw_prices = sorted(prices_by_sku.get(v["sku"], []), key=lambda x: str(x["priceId"]))
        prices_out = [
            {
                "priceId": str(p["priceId"]),
                "currency": str(p.get("currency", "EUR")),
                "amountCents": int(p.get("amountCents", 0)),
            }
            for p in raw_prices
        ]
        amounts.extend(p["amountCents"] for p in prices_out)
        variants_out.append(
            {
                "variantId": str(v["variantId"]),
                "sku": str(v.get("sku", "")),
                "color": str(v.get("color", "")),
                "size": str(v.get("size", "")),
                "stock": stock,
                "prices": prices_out,
            }
        )

    return {
        "projectId": project_id,
        "productId": pid,
        "name": str(prod.get("name", "")),
        "category": str(prod.get("category", "")),
        "active": bool(prod.get("active", False)),
        "version": int(prod.get("version", 0)),
        "variants": variants_out,
        "minPriceCents": min(amounts) if amounts else None,
        "maxPriceCents": max(amounts) if amounts else None,
        "totalStock": total_stock,
    }


def expected_catalog_from_mongo(db: Any, project_id: str) -> dict[str, dict[str, Any]]:
    variants_by_prod: dict[str, list[dict[str, Any]]] = {}
    for v in db.variants.find({"projectId": project_id}):
        variants_by_prod.setdefault(v["productId"], []).append(v)

    prices_by_sku: dict[str, list[dict[str, Any]]] = {}
    for p in db.prices.find({"projectId": project_id}):
        prices_by_sku.setdefault(p["sku"], []).append(p)

    return {
        str(prod["productId"]): build_expected_product_doc(
            project_id, prod, variants_by_prod.get(str(prod["productId"]), []), prices_by_sku
        )
        for prod in db.products.find({"projectId": project_id})
    }


def fetch_all_es_docs(es_url: str, index_name: str) -> dict[str, dict[str, Any]]:
    http_json("POST", f"{es_url}/{index_name}/_refresh")
    docs: dict[str, dict[str, Any]] = {}
    search_after: list[Any] | None = None
    while True:
        query: dict[str, Any] = {
            "size": 500,
            "sort": [{"productId": "asc"}],
            "query": {"match_all": {}},
        }
        if search_after is not None:
            query["search_after"] = search_after
        code, body = http_json("POST", f"{es_url}/{index_name}/_search", query)
        if code != 200:
            raise RuntimeError(f"ES _search on {index_name} failed: {code} {body}")
        hits = body.get("hits", {}).get("hits", [])
        if not hits:
            break
        for h in hits:
            src = dict(h["_source"])
            src.pop("coveredThroughMs", None)
            docs[str(h["_id"])] = src
        search_after = hits[-1]["sort"]
    return docs


def verify_project_consistency(db: Any, es_url: str, ripple_url: str, w: ProjectWorkload) -> bool:
    ok = True
    code, failed = http_json("GET", f"{ripple_url}/v1/projects/{w.project_id}/failed")
    if code != 200 or failed.get("sources") or failed.get("views"):
        print(f"[FAIL] {w.project_id}: unexpected failed entities: {failed}")
        ok = False

    expected = expected_catalog_from_mongo(db, w.project_id)
    actual = fetch_all_es_docs(es_url, w.destination)
    missing = sorted(set(expected) - set(actual))
    extra = sorted(set(actual) - set(expected))
    mismatched = [
        (pid, expected[pid], actual[pid])
        for pid in sorted(set(expected) & set(actual))
        if expected[pid] != actual[pid]
    ]

    if not (missing or extra or mismatched):
        print(
            f"[OK] {w.project_id} ({w.destination}): "
            f"{len(actual)}/{len(expected)} products 100% consistent with MongoDB "
            f"(mutations={w.mutations})"
        )
        return ok

    print(
        f"[MISMATCH] {w.project_id} ({w.destination}): "
        f"expected={len(expected)} actual={len(actual)} "
        f"missing={len(missing)} extra={len(extra)} mismatched={len(mismatched)}"
    )
    for pid, exp, act in mismatched[:3]:
        print(f"  diff {pid}:\n    expected={exp}\n    actual  ={act}")
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Simulate MongoDB -> Ripple Views -> Elasticsearch")
    parser.add_argument("--duration", type=float, default=300.0, help="Simulation duration in seconds (default: 300)")
    parser.add_argument("--ripple-url", default="http://127.0.0.1:8080", help="Ripple Views HTTP URL")
    parser.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017", help="MongoDB connection URI")
    parser.add_argument("--mongo-db", default="ecommerce", help="MongoDB database name")
    parser.add_argument("--es-url", default="http://127.0.0.1:9200", help="Elasticsearch HTTP URL")
    parser.add_argument("--initial-products", type=int, default=25, help="Initial products seeded per project")
    parser.add_argument(
        "--projects",
        default="shop-high:15,shop-medium:5,shop-low:1",
        help="Comma-separated <project_id>:<changes_per_sec> list",
    )
    parser.add_argument("--seed", type=int, default=42, help="Base PRNG seed")
    parser.add_argument("--drain-timeout", type=float, default=120.0, help="Max seconds to wait for quiescence")
    args = parser.parse_args()

    workloads = parse_projects(args.projects)
    print(f"Waiting for MongoDB ({args.mongo_uri}), Elasticsearch ({args.es_url}), and Ripple Views ({args.ripple_url})...")
    wait_for_services(args.mongo_uri, args.es_url, args.ripple_url)

    client = MongoClient(args.mongo_uri)
    db = client[args.mongo_db]

    print(f"Seeding {args.initial_products} initial products per project and onboarding views...")
    for idx, w in enumerate(workloads):
        seed_project(db, w.project_id, args.initial_products, random.Random(args.seed + idx))  # nosec B311
        w.destination = onboard_project(args.ripple_url, w.project_id)
        print(f"  {w.project_id}: ready -> ES index {w.destination} (target {w.rate_per_sec} ops/s)")

    print(f"Running multi-project simulation for {args.duration:.1f}s...")
    start_time = time.time()
    end_time = start_time + args.duration
    threads = [
        threading.Thread(
            target=run_project_producer,
            args=(w, args.mongo_uri, args.mongo_db, args.ripple_url, end_time, args.seed + 100 + i),
            daemon=True,
        )
        for i, w in enumerate(workloads)
    ]
    for t in threads:
        t.start()

    while any(t.is_alive() for t in threads):
        time.sleep(min(5.0, max(0.2, end_time - time.time())))
        code, stats = http_json("GET", f"{args.ripple_url}/v1/stats")
        if code == 200:
            dem, idx = stats["demand"], stats["index"]
            counts = ", ".join(f"{w.project_id}={w.mutations}" for w in workloads)
            print(
                f"  t={time.time() - start_time:5.1f}s | mutations: [{counts}] | "
                f"pending(src={idx['ready_sources']},view={idx['ready_views']}) "
                f"completed(res={dem['completed_resolutions']},ref={dem['completed_refreshes']})",
                flush=True,
            )

    for t in threads:
        t.join()

    for w in workloads:
        if w.errors:
            print(f"[ERROR] Producer errors for {w.project_id}: {w.errors[:5]}")
            return 1

    print("Simulation finished. Waiting for Ripple Views /v1/stats to drain to quiescent...")
    final_stats = wait_for_quiescence(args.ripple_url, args.drain_timeout)
    print(
        f"Quiescent! completed_resolutions={final_stats['demand']['completed_resolutions']}, "
        f"completed_refreshes={final_stats['demand']['completed_refreshes']}, "
        f"failed_resolutions={final_stats['demand']['failed_resolutions']}, "
        f"failed_refreshes={final_stats['demand']['failed_refreshes']}"
    )

    print("Verifying Elasticsearch views against MongoDB...")
    ok = all(verify_project_consistency(db, args.es_url, args.ripple_url, w) for w in workloads)
    client.close()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
