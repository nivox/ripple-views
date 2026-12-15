-- Zero-Docker Ripple Views LuaJIT worker:
-- Resolves real-time Coinbase Exchange market relationships directly from Coinbase's REST API
-- and materializes `asset-market-summary` views as atomic local JSON files using a POSIX
-- O_CREAT|O_EXCL lockfile + `coveredThroughMs` CAS guard + atomic rename.

local ripple = require("ripple")
local ffi = require("ffi")

ffi.cdef([[
  int open(const char *pathname, int flags, unsigned int mode);
  long write(int fd, const void *buf, unsigned long count);
  int close(int fd);
  int usleep(unsigned int usec);
]])

local O_WRONLY = 1
local O_CREAT = (ffi.os == "OSX") and 0x0200 or 0x0040
local O_EXCL = (ffi.os == "OSX") and 0x0800 or 0x0080
local EEXIST = 17
local LOCK_FLAGS = O_WRONLY + O_CREAT + O_EXCL
local LOCK_MODE = 420 -- 0644
local LOCK_STALE_MS = 5000
local LOCK_TIMEOUT_S = 5

local ALLOWED_QUOTES = { USD = true, EUR = true, GBP = true, BTC = true, ETH = true }
local ANCHOR_QUOTES = { BTC = true, ETH = true }
local EXCHANGE_API = "https://api.exchange.coinbase.com"
local RATES_API = "https://api.coinbase.com/v2/exchange-rates?currency=USD"

local function views_base_dir()
  return env.get("VIEWS_DIR", "./examples/coinbase-files/views")
end

local function parse_tracked_assets()
  local raw = env.get("TRACKED_ASSETS", "BTC,ETH,SOL,ADA,LINK,DOGE,AVAX,LTC")
  local set = {}
  local list = {}
  for token in raw:gmatch("[^,%s]+") do
    local sym = token:upper()
    if not set[sym] then
      set[sym] = true
      list[#list + 1] = sym
    end
  end
  table.sort(list)
  return set, list
end

-- ---------------------------------------------------------------------------
-- Per-VM cached Coinbase `/products` catalog (60s TTL)
-- ---------------------------------------------------------------------------

local cached_catalog = nil
local cached_at = 0

local function get_catalog()
  local now = os.time()
  if cached_catalog and (now - cached_at) < 60 then
    return cached_catalog
  end

  local resp = http.get(EXCHANGE_API .. "/products")
  if not resp.ok then
    error("GET /products failed with status " .. tostring(resp.status))
  end

  local tracked_set, tracked_list = parse_tracked_assets()
  local products = resp:json()
  local cat = {
    tracked_list = tracked_list,
    pair_to_base = {},
    pair_to_quote = {},
    asset_to_pairs = {},
    quote_to_pairs = {},
    anchor_to_quote = {},
  }

  for _, p in ipairs(products) do
    local id = p.id
    local base = p.base_currency
    local quote = p.quote_currency
    if p.status == "online" and id and base and quote and tracked_set[base] and ALLOWED_QUOTES[quote] then
      cat.pair_to_base[id] = base
      cat.pair_to_quote[id] = quote

      local a_list = cat.asset_to_pairs[base]
      if not a_list then
        a_list = {}
        cat.asset_to_pairs[base] = a_list
      end
      a_list[#a_list + 1] = id

      local q_list = cat.quote_to_pairs[quote]
      if not q_list then
        q_list = {}
        cat.quote_to_pairs[quote] = q_list
      end
      q_list[#q_list + 1] = id

      if quote == "USD" and ANCHOR_QUOTES[base] then
        cat.anchor_to_quote[id] = base
      end
    end
  end

  for _, list in pairs(cat.asset_to_pairs) do
    table.sort(list)
  end
  for _, list in pairs(cat.quote_to_pairs) do
    table.sort(list)
  end

  cached_catalog = cat
  cached_at = now
  return cat
end

-- ---------------------------------------------------------------------------
-- Simulated CAS over local files: O_CREAT|O_EXCL lockfile + coveredThroughMs check + atomic rename
-- ---------------------------------------------------------------------------

local function read_file(path)
  local f = io.open(path, "rb")
  if not f then
    return nil
  end
  local content = f:read("*a")
  f:close()
  return content
end

local function acquire_lockfile(lock_path, lease_id, ctx)
  local deadline = os.time() + LOCK_TIMEOUT_S
  local lock_body = json.encode({
    lease_id = lease_id,
    acquired_at_ms = os.time() * 1000,
  })

  while true do
    if ctx:is_cancelled() then
      error("cancelled while waiting for lock " .. lock_path)
    end
    local fd = ffi.C.open(lock_path, LOCK_FLAGS, LOCK_MODE)
    if fd >= 0 then
      ffi.C.write(fd, lock_body, #lock_body)
      ffi.C.close(fd)
      return true
    end

    local err = ffi.errno()
    if err ~= EEXIST then
      error("failed to create lockfile " .. lock_path .. " (errno=" .. tostring(err) .. ")")
    end

    -- Stale-lock recovery if a previous writer crashed while holding the lock.
    local raw = read_file(lock_path)
    if raw then
      local ok, parsed = pcall(json.decode, raw)
      if ok and type(parsed) == "table" and tonumber(parsed.acquired_at_ms) then
        if (os.time() * 1000) - tonumber(parsed.acquired_at_ms) > LOCK_STALE_MS then
          os.remove(lock_path)
        end
      end
    end

    if os.time() >= deadline then
      error("timed out waiting for lockfile " .. lock_path)
    end
    ffi.C.usleep(15000) -- 15ms
  end
end

local function write_view_cas(filepath, lease_id, covered_through, payload_json, ctx)
  local lock_path = filepath .. ".lock"
  local tmp_path = filepath .. "." .. lease_id .. ".tmp"

  acquire_lockfile(lock_path, lease_id, ctx)

  local ok, result_or_err = pcall(function()
    local existing_raw = read_file(filepath)
    if existing_raw then
      local dec_ok, existing = pcall(json.decode, existing_raw)
      if dec_ok and type(existing) == "table" and tonumber(existing.coveredThroughMs) then
        if tonumber(existing.coveredThroughMs) >= covered_through then
          return "skipped_stale"
        end
      end
    end

    local f, open_err = io.open(tmp_path, "wb")
    if not f then
      error("failed to open temp file " .. tmp_path .. ": " .. tostring(open_err))
    end
    f:write(payload_json)
    f:flush()
    f:close()

    local ren_ok, ren_err = os.rename(tmp_path, filepath)
    if not ren_ok then
      error("failed to rename " .. tmp_path .. " -> " .. filepath .. ": " .. tostring(ren_err))
    end
    return "written"
  end)

  os.remove(lock_path)
  if not ok then
    os.remove(tmp_path)
    error(result_or_err)
  end
  return result_or_err
end

-- ---------------------------------------------------------------------------
-- Shared-stream Resolvers (3 relationships on ONE ResolveStream)
-- ---------------------------------------------------------------------------

local function resolve_quote_anchor_pair(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local cat = get_catalog()
  for _, item in ipairs(batch.items) do
    local pair_id = item.entity.entity_id
    local quote = cat.anchor_to_quote[pair_id]
    if quote then
      ctx:emit_targets(pair_id, { quote })
    end
  end
  return { covered_through_ms = covered_through }
end

local function resolve_pair_quote_currency(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local cat = get_catalog()
  for _, item in ipairs(batch.items) do
    local quote = item.entity.entity_id
    local pairs_list = cat.quote_to_pairs[quote]
    if pairs_list and #pairs_list > 0 then
      ctx:emit_targets(quote, pairs_list)
    end
  end
  return { covered_through_ms = covered_through }
end

local function resolve_asset_pairs(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local cat = get_catalog()
  for _, item in ipairs(batch.items) do
    local pair_id = item.entity.entity_id
    local base = cat.pair_to_base[pair_id]
    if base then
      ctx:emit_targets(pair_id, { base })
    end
  end
  return { covered_through_ms = covered_through }
end

-- ---------------------------------------------------------------------------
-- Materializer Helper (used by both Refresher and Backfill)
-- ---------------------------------------------------------------------------

local function materialize_assets(project_id, destination, lease_id, assets, covered_through, ctx)
  local cat = get_catalog()

  -- 1. Fetch USD exchange rates once for the entire batch.
  local rates_resp = http.get(RATES_API)
  if not rates_resp.ok then
    error("GET exchange-rates failed with status " .. tostring(rates_resp.status))
  end
  local usd_rates = (rates_resp:json().data or {}).rates or {}

  -- 2. Deduplicate all pairs needed across the batch.
  local needed_pairs = {}
  local seen_pair = {}
  for _, asset in ipairs(assets) do
    for _, pair_id in ipairs(cat.asset_to_pairs[asset] or {}) do
      if not seen_pair[pair_id] then
        seen_pair[pair_id] = true
        needed_pairs[#needed_pairs + 1] = pair_id
      end
    end
  end

  local reqs = {}
  for i, pair_id in ipairs(needed_pairs) do
    reqs[i] = { method = "GET", url = EXCHANGE_API .. "/products/" .. pair_id .. "/ticker" }
  end
  local ticker_resps = (#reqs > 0) and http.batch(reqs, { concurrency = 4 }) or {}

  local ticker_by_pair = {}
  local error_by_pair = {}
  for i, pair_id in ipairs(needed_pairs) do
    local r = ticker_resps[i]
    if r and r.ok then
      ticker_by_pair[pair_id] = r:json()
    else
      error_by_pair[pair_id] = "ticker " .. pair_id .. " failed: " .. tostring(r and (r.status or r.error) or "unknown")
    end
  end

  -- 3. Assemble each asset's JSON document and publish via CAS lockfile + atomic rename.
  local completions = {}
  local failures = {}

  for _, asset in ipairs(assets) do
    local pairs_for_asset = cat.asset_to_pairs[asset] or {}
    local asset_err = nil
    local markets = json.array()
    local usd_ref = nil
    local implied_min = nil
    local implied_max = nil
    local total_vol = 0

    for _, pair_id in ipairs(pairs_for_asset) do
      if error_by_pair[pair_id] then
        asset_err = error_by_pair[pair_id]
        break
      end
      local tk = ticker_by_pair[pair_id]
      local quote = cat.pair_to_quote[pair_id]
      local price = tonumber(tk.price)
      local bid = tonumber(tk.bid)
      local ask = tonumber(tk.ask)
      local vol = tonumber(tk.volume) or 0
      total_vol = total_vol + vol

      local spread_bps = nil
      if bid and ask and bid > 0 then
        spread_bps = ((ask - bid) / bid) * 10000
      end

      local implied_usd = nil
      if price then
        if quote == "USD" then
          implied_usd = price
          usd_ref = price
        else
          local quote_per_usd = tonumber(usd_rates[quote])
          if quote_per_usd and quote_per_usd > 0 then
            implied_usd = price / quote_per_usd
          end
        end
      end

      if implied_usd then
        if implied_min == nil or implied_usd < implied_min then
          implied_min = implied_usd
        end
        if implied_max == nil or implied_usd > implied_max then
          implied_max = implied_usd
        end
      end

      markets[#markets + 1] = {
        pairId = pair_id,
        quoteCurrency = quote,
        price = price,
        bestBid = bid,
        bestAsk = ask,
        bidAskSpreadBps = spread_bps,
        impliedUsd = implied_usd,
        volume24h = vol,
        tradeId = tonumber(tk.trade_id),
        tickerTime = tk.time,
      }
    end

    if asset_err then
      failures[asset] = asset_err
    else
      if usd_ref == nil then
        usd_ref = implied_min
      end
      local cross_spread_bps = nil
      if implied_min and implied_max and implied_min > 0 then
        cross_spread_bps = ((implied_max - implied_min) / implied_min) * 10000
      end

      local doc = {
        projectId = project_id,
        asset = asset,
        usdReferencePrice = usd_ref ~= nil and usd_ref or json.null,
        impliedUsdMin = implied_min ~= nil and implied_min or json.null,
        impliedUsdMax = implied_max ~= nil and implied_max or json.null,
        crossMarketSpreadBps = cross_spread_bps ~= nil and cross_spread_bps or json.null,
        totalVolume24hBase = total_vol,
        markets = markets,
        coveredThroughMs = covered_through,
      }

      local target_path = destination .. "/" .. asset .. ".json"
      write_view_cas(target_path, lease_id, covered_through, json.encode(doc), ctx)
      completions[asset] = covered_through
    end
  end

  return completions, failures
end

-- ---------------------------------------------------------------------------
-- Refresher (`asset-market-summary`)
-- ---------------------------------------------------------------------------

local function refresh_asset_market_summary(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local assets = {}
  for i, item in ipairs(batch.items) do
    assets[i] = item.entity.entity_id
  end
  local completions, failures = materialize_assets(
    batch.project_id,
    batch.destination,
    batch.lease_id,
    assets,
    covered_through,
    ctx
  )
  return { completions = completions, failures = failures }
end

-- ---------------------------------------------------------------------------
-- Lifecycle (`asset-market-summary`: initialize, backfill, reclaim)
-- ---------------------------------------------------------------------------

local function shell_quote(s)
  return "'" .. tostring(s):gsub("'", "'\\''") .. "'"
end

local function init_asset_market_summary(task, ctx)
  local base = views_base_dir()
  local dest = base .. "/" .. task.project_id .. "/" .. task.incarnation
  ctx:checkpoint_destination(dest)

  local rc = os.execute("mkdir -p " .. shell_quote(dest))
  if rc ~= 0 and rc ~= true then
    error("failed to create destination directory " .. dest)
  end

  local manifest = json.encode({
    projectId = task.project_id,
    viewId = task.view_id,
    instanceId = task.instance_id,
    incarnation = task.incarnation,
    createdAtMs = os.time() * 1000,
  })
  local f, err = io.open(dest .. "/_manifest.json", "wb")
  if not f then
    error("failed to write _manifest.json: " .. tostring(err))
  end
  f:write(manifest)
  f:close()

  log.info("Initialized local view directory", { project_id = task.project_id, destination = dest })
  return { destination = dest }
end

local function backfill_asset_market_summary(task, ctx)
  local cat = get_catalog()
  local after_asset = task.checkpoint and task.checkpoint.after_asset or nil
  local batch_size = 4
  local batch_assets = {}
  local total = 0

  local function flush_page()
    if #batch_assets == 0 then
      return
    end
    -- Initial backfill uses version=1 so any live refresh (epoch ms) always wins CAS.
    local _, failures = materialize_assets(
      task.project_id,
      task.destination,
      "backfill-" .. task.incarnation,
      batch_assets,
      1,
      ctx
    )
    for asset, err in pairs(failures) do
      error("backfill failed for " .. tostring(asset) .. ": " .. tostring(err))
    end
    total = total + #batch_assets
    local last_asset = batch_assets[#batch_assets]
    batch_assets = {}
    ctx:checkpoint({ after_asset = last_asset, backfilled = total })
  end

  for _, asset in ipairs(cat.tracked_list) do
    if ctx:is_cancelled() then
      return
    end
    if not after_asset or asset > after_asset then
      batch_assets[#batch_assets + 1] = asset
      if #batch_assets >= batch_size then
        flush_page()
      end
    end
  end
  flush_page()

  log.info("Completed local-file backfill", {
    project_id = task.project_id,
    destination = task.destination,
    assets = total,
  })
end

local function reclaim_asset_market_summary(task, _ctx)
  local base = views_base_dir() .. "/"
  if task.destination:sub(1, #base) ~= base then
    error("refusing to reclaim path outside VIEWS_DIR: " .. tostring(task.destination))
  end
  local rc = os.execute("rm -rf " .. shell_quote(task.destination))
  if rc ~= 0 and rc ~= true then
    error("failed to remove retired directory " .. task.destination)
  end
  log.info("Reclaimed local view directory", { destination = task.destination })
end

ripple.on_init(function(info)
  log.info("Coinbase local-file LuaJIT VM ready", { role = info.role, pool = info.pool })
end)

-- All 3 relationships share ONE ResolveStream + VM pool.
ripple.resolver("quote-anchor-pair", resolve_quote_anchor_pair)
ripple.resolver("pair-quote-currency", resolve_pair_quote_currency)
ripple.resolver("asset-pairs", resolve_asset_pairs)

ripple.refresher("asset-market-summary", refresh_asset_market_summary)
ripple.lifecycle("asset-market-summary", {
  initialize = init_asset_market_summary,
  backfill = backfill_asset_market_summary,
  reclaim = reclaim_asset_market_summary,
})
