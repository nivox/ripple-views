#!/usr/bin/env python3
"""Live Coinbase Exchange WebSocket -> Ripple Views -> Local JSON Files runner & verifier.

Streams real Coinbase Exchange ticker ticks directly into Ripple Views (`POST /v1/changes`)
without storing any local database mirror, waits for `GET /v1/stats` quiescence, and verifies
the materialized `<destination>/<ASSET>.json` files on disk.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import websockets

COINBASE_REST = "https://api.exchange.coinbase.com"
COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
USER_AGENT = "ripple-views-coinbase-example/0.1"
ALLOWED_QUOTES = {"USD", "EUR", "GBP", "BTC", "ETH"}
ANCHOR_QUOTES = {"BTC", "ETH"}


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
    headers = {"User-Agent": USER_AGENT}
    if data is not None:
        headers["Content-Type"] = "application/json"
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


def wait_for_ripple(ripple_url: str, timeout_s: float = 30.0) -> None:
    deadline = time.time() + timeout_s
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            code, _ = http_json("GET", f"{ripple_url}/healthz", timeout=2.0)
            if code == 200:
                return
        except Exception as exc:
            last_err = exc
        time.sleep(0.25)
    raise RuntimeError(f"Timed out waiting for Ripple Views at {ripple_url}: {last_err}")


def onboard_project(ripple_url: str, project_id: str, timeout_s: float = 60.0) -> str:
    code, body = http_json("POST", f"{ripple_url}/v1/projects", {"project_id": project_id})
    if code not in (201, 409):
        raise RuntimeError(f"POST /v1/projects failed: {code} {body}")

    code, body = http_json(
        "POST",
        f"{ripple_url}/v1/projects/{project_id}/views/asset-market-summary/instances/main/enable",
    )
    if code not in (202, 409):
        raise RuntimeError(f"enable failed: {code} {body}")

    deadline = time.time() + timeout_s
    while time.time() < deadline:
        code, body = http_json("GET", f"{ripple_url}/v1/projects/{project_id}")
        if code == 200:
            cur = (
                body.get("project", {})
                .get("views", {})
                .get("asset-market-summary", {})
                .get("instances", {})
                .get("main", {})
                .get("current", {})
            )
            if cur.get("phase") == "ready" and cur.get("destination"):
                return str(cur["destination"])
        time.sleep(0.2)
    raise RuntimeError(f"Timed out waiting for project {project_id} to reach ready phase")


def fetch_tracked_pairs(tracked_assets: set[str]) -> tuple[list[str], dict[str, str], dict[str, list[str]]]:
    code, products = http_json("GET", f"{COINBASE_REST}/products", timeout=10.0)
    if code != 200 or not isinstance(products, list):
        raise RuntimeError(f"Failed to fetch Coinbase /products: {code}")

    pair_ids: list[str] = []
    pair_to_base: dict[str, str] = {}
    quote_to_bases: dict[str, list[str]] = {}
    for p in products:
        pid = p.get("id")
        base = p.get("base_currency")
        quote = p.get("quote_currency")
        if p.get("status") == "online" and pid and base in tracked_assets and quote in ALLOWED_QUOTES:
            pair_ids.append(pid)
            pair_to_base[pid] = base
            quote_to_bases.setdefault(quote, []).append(base)
    pair_ids.sort()
    return pair_ids, pair_to_base, quote_to_bases


def flush_changes(ripple_url: str, pending: list[dict[str, Any]]) -> None:
    if not pending:
        return
    code, body = http_json("POST", f"{ripple_url}/v1/changes", {"changes": pending})
    if code != 200:
        raise RuntimeError(f"POST /v1/changes failed: {code} {body}")


def build_tick_changes(
    project_id: str,
    product_id: str,
    ts: int,
    pair_to_base: dict[str, str],
    quote_to_bases: dict[str, list[str]],
    last_changed_at: dict[str, int],
) -> list[dict[str, Any]]:
    changes = [
        {
            "project_id": project_id,
            "entity_type": "TradingPair",
            "entity_id": product_id,
            "changed_at": ts,
        }
    ]
    base = pair_to_base.get(product_id)
    if base:
        last_changed_at[base] = max(last_changed_at.get(base, 0), ts)
    if product_id.endswith("-USD") and base in ANCHOR_QUOTES:
        changes.append(
            {
                "project_id": project_id,
                "entity_type": "AnchorPair",
                "entity_id": product_id,
                "changed_at": ts,
            }
        )
        for affected in quote_to_bases.get(base, []):
            last_changed_at[affected] = max(last_changed_at.get(affected, 0), ts)
    return changes


def log_stream_progress(ripple_url: str, elapsed_s: float, ticks: int) -> None:
    code, stats = http_json("GET", f"{ripple_url}/v1/stats")
    if code == 200:
        dem, idx = stats["demand"], stats["index"]
        print(
            f"  t={elapsed_s:5.1f}s | ws_ticks={ticks} | "
            f"pending(src={idx['ready_sources']},view={idx['ready_views']}) "
            f"completed(res={dem['completed_resolutions']},ref={dem['completed_refreshes']})",
            flush=True,
        )


async def recv_ws_message(ws: Any, timeout_s: float) -> dict[str, Any] | None:
    try:
        raw = await asyncio.wait_for(ws.recv(), timeout=timeout_s)
    except asyncio.TimeoutError:
        return None
    return json.loads(raw) if raw else None


async def stream_coinbase_ticks(
    ripple_url: str,
    project_id: str,
    pair_ids: list[str],
    pair_to_base: dict[str, str],
    quote_to_bases: dict[str, list[str]],
    duration_s: float,
) -> tuple[int, dict[str, int]]:
    start = time.time()
    end_time = start + duration_s
    last_log = start
    ticks = 0
    last_changed_at: dict[str, int] = {}
    pending: list[dict[str, Any]] = []
    last_flush = start

    async with websockets.connect(COINBASE_WS, ping_interval=20) as ws:
        await ws.send(json.dumps({"type": "subscribe", "product_ids": pair_ids, "channels": ["ticker"]}))

        while time.time() < end_time:
            msg = await recv_ws_message(ws, min(0.25, max(0.05, end_time - time.time())))
            if msg and msg.get("type") == "ticker" and msg.get("product_id") in pair_to_base:
                ticks += 1
                pending.extend(
                    build_tick_changes(
                        project_id, msg["product_id"], now_ms(), pair_to_base, quote_to_bases, last_changed_at
                    )
                )

            now = time.time()
            if pending and (len(pending) >= 32 or (now - last_flush) >= 0.15):
                flush_changes(ripple_url, pending)
                pending.clear()
                last_flush = now

            if now - last_log >= 5.0:
                log_stream_progress(ripple_url, now - start, ticks)
                last_log = now

    if pending:
        flush_changes(ripple_url, pending)
    return ticks, last_changed_at


def is_stats_quiescent(stats: dict[str, Any]) -> bool:
    idx, dem, lc = stats["index"], stats["demand"], stats["lifecycle"]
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
    consecutive = 0
    last_stats: dict[str, Any] = {}
    while time.time() < deadline:
        code, stats = http_json("GET", f"{ripple_url}/v1/stats")
        if code == 200:
            last_stats = stats
            consecutive = consecutive + 1 if is_stats_quiescent(stats) else 0
            if consecutive >= 3:
                return stats
        time.sleep(0.25)
    raise RuntimeError(f"Timed out waiting for Ripple Views quiescence; last /v1/stats={last_stats}")


def verify_local_files(
    dest_dir: Path,
    tracked_assets: list[str],
    last_changed_at: dict[str, int],
) -> bool:
    ok = True
    stray = [p.name for p in dest_dir.iterdir() if p.name.endswith((".lock", ".tmp"))]
    if stray:
        print(f"[FAIL] Found leftover lock/tmp files in {dest_dir}: {stray}")
        ok = False

    if not (dest_dir / "_manifest.json").exists():
        print(f"[FAIL] Missing _manifest.json in {dest_dir}")
        ok = False

    print(f"\nMaterialized local JSON views in {dest_dir}:")
    print(f"  {'ASSET':<6} {'USD REF':>12} {'MARKETS':>8} {'SPREAD(bps)':>12} {'FRESH':>8}")
    for asset in tracked_assets:
        path = dest_dir / f"{asset}.json"
        if not path.exists():
            print(f"[FAIL] Missing view file: {path}")
            ok = False
            continue
        doc = json.loads(path.read_text(encoding="utf-8"))
        covered = int(doc.get("coveredThroughMs", 0))
        expected_min = last_changed_at.get(asset, 0)
        fresh_ok = covered > expected_min if expected_min > 0 else covered > 0
        markets = doc.get("markets", [])
        usd_ref = doc.get("usdReferencePrice")
        spread = doc.get("crossMarketSpreadBps")
        if not markets or not usd_ref or not fresh_ok:
            print(f"[FAIL] Invalid or stale view for {asset}: covered={covered}, last_ingested={expected_min}")
            ok = False
        spread_str = f"{spread:.2f}" if isinstance(spread, (int, float)) else "n/a"
        print(f"  {asset:<6} {float(usd_ref):12.4f} {len(markets):8d} {spread_str:>12} {'OK' if fresh_ok else 'STALE':>8}")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description="Live Coinbase WS -> Ripple Views -> Local JSON files")
    parser.add_argument("--duration", type=float, default=60.0, help="Streaming duration in seconds (default: 60)")
    parser.add_argument("--ripple-url", default="http://127.0.0.1:8080", help="Ripple Views HTTP URL")
    parser.add_argument("--project", default="live", help="Ripple Views project_id")
    parser.add_argument(
        "--assets",
        default=os.environ.get("TRACKED_ASSETS", "BTC,ETH,SOL,ADA,LINK,DOGE,AVAX,LTC"),
        help="Comma-separated tracked asset symbols",
    )
    parser.add_argument("--drain-timeout", type=float, default=60.0, help="Max seconds to wait for quiescence")
    args = parser.parse_args()

    tracked_assets = sorted({a.strip().upper() for a in args.assets.split(",") if a.strip()})
    print(f"Waiting for Ripple Views at {args.ripple_url}...")
    wait_for_ripple(args.ripple_url)

    dest = onboard_project(args.ripple_url, args.project)
    print(f"Project {args.project!r} ready -> local destination: {dest}")

    pair_ids, pair_to_base, quote_to_bases = fetch_tracked_pairs(set(tracked_assets))
    print(f"Subscribing to {len(pair_ids)} live Coinbase pairs for {args.duration:.1f}s: {', '.join(pair_ids)}")

    ticks, last_changed_at = asyncio.run(
        stream_coinbase_ticks(args.ripple_url, args.project, pair_ids, pair_to_base, quote_to_bases, args.duration)
    )
    print(f"Stopped WebSocket after {ticks} live ticks. Waiting for /v1/stats quiescence...")

    stats = wait_for_quiescence(args.ripple_url, args.drain_timeout)
    print(
        f"Quiescent! completed_resolutions={stats['demand']['completed_resolutions']}, "
        f"completed_refreshes={stats['demand']['completed_refreshes']}, "
        f"failed_resolutions={stats['demand']['failed_resolutions']}, "
        f"failed_refreshes={stats['demand']['failed_refreshes']}"
    )

    code, failed = http_json("GET", f"{args.ripple_url}/v1/projects/{args.project}/failed")
    if code != 200 or failed.get("sources") or failed.get("views"):
        print(f"[FAIL] Unexpected failed entities: {failed}")
        return 1

    ok = verify_local_files(Path(dest), tracked_assets, last_changed_at)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
