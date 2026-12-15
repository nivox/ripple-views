-- Ripple Views LuaJIT worker: resolves Product -> Variant (productId) -> Price (sku)
-- from MongoDB via `lua-mongo` and materializes `product-catalog` into Elasticsearch.

local ripple = require("ripple")
local mongo = require("mongo")

local db

local function es_url()
  return env.get("ES_URL", "http://127.0.0.1:9200")
end

local function make_index_name(project_id, incarnation)
  local raw = string.lower("ripple_" .. project_id .. "_" .. incarnation)
  return (raw:gsub("[^a-z0-9_%-]", "_"))
end

local function bson_query(tbl)
  return mongo.BSON(json.encode(tbl))
end

local function entity_ids(items)
  local ids = {}
  for i, item in ipairs(items) do
    ids[i] = item.entity.entity_id
  end
  return ids
end

local function unique_keys(map)
  local out = {}
  for k, _ in pairs(map) do
    out[#out + 1] = k
  end
  return out
end

ripple.on_init(function(info)
  local uri = env.get("MONGO_URI", "mongodb://127.0.0.1:27017")
  local db_name = env.get("MONGO_DB", "ecommerce")
  db = mongo.Client(uri):getDatabase(db_name)
  log.info("Connected LuaJIT VM to MongoDB", {
    role = info.role,
    pool = info.pool,
    db = db_name,
  })
end)

-- ---------------------------------------------------------------------------
-- Resolvers (shared ResolveStream across both relationships)
-- ---------------------------------------------------------------------------

-- Price -> Variant via `sku`
local function resolve_variant_prices(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local price_ids = entity_ids(batch.items)
  if #price_ids == 0 then
    return { covered_through_ms = covered_through }
  end

  local sku_by_price = {}
  local unique_skus = {}
  local prices_col = db:getCollection("prices")
  for doc in prices_col:find(bson_query({
    projectId = batch.project_id,
    priceId = { ["$in"] = json.array(price_ids) },
  })):iterator() do
    if doc.priceId and doc.sku then
      sku_by_price[doc.priceId] = doc.sku
      unique_skus[doc.sku] = true
    end
  end

  local variants_by_sku = {}
  local sku_list = unique_keys(unique_skus)
  if #sku_list > 0 then
    local variants_col = db:getCollection("variants")
    for doc in variants_col:find(bson_query({
      projectId = batch.project_id,
      sku = { ["$in"] = json.array(sku_list) },
    })):iterator() do
      if doc.sku and doc.variantId then
        local list = variants_by_sku[doc.sku]
        if not list then
          list = {}
          variants_by_sku[doc.sku] = list
        end
        list[#list + 1] = doc.variantId
      end
    end
  end

  for _, item in ipairs(batch.items) do
    local pid = item.entity.entity_id
    local sku = sku_by_price[pid]
    local targets = (sku and variants_by_sku[sku]) or {}
    if #targets > 0 then
      ctx:emit_targets(pid, targets)
    end
  end

  return { covered_through_ms = covered_through }
end

-- Variant -> Product via `productId`
local function resolve_product_variants(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local variant_ids = entity_ids(batch.items)
  if #variant_ids == 0 then
    return { covered_through_ms = covered_through }
  end

  local product_by_variant = {}
  local variants_col = db:getCollection("variants")
  for doc in variants_col:find(bson_query({
    projectId = batch.project_id,
    variantId = { ["$in"] = json.array(variant_ids) },
  })):iterator() do
    if doc.variantId and doc.productId then
      product_by_variant[doc.variantId] = doc.productId
    end
  end

  for _, item in ipairs(batch.items) do
    local vid = item.entity.entity_id
    local prod_id = product_by_variant[vid]
    if prod_id then
      ctx:emit_targets(vid, { prod_id })
    end
  end

  return { covered_through_ms = covered_through }
end

-- ---------------------------------------------------------------------------
-- Shared Materializer Helper (used by both Refresher and Backfill)
-- ---------------------------------------------------------------------------

local function assemble_and_bulk_upsert(project_id, destination, product_ids, covered_through)
  if #product_ids == 0 then
    return {}, {}
  end

  local products_by_id = {}
  local existing_ids = {}
  local products_col = db:getCollection("products")
  for doc in products_col:find(bson_query({
    projectId = project_id,
    productId = { ["$in"] = json.array(product_ids) },
  })):iterator() do
    if doc.productId then
      products_by_id[doc.productId] = doc
      existing_ids[#existing_ids + 1] = doc.productId
    end
  end

  local variants_by_product = {}
  local unique_skus = {}
  if #existing_ids > 0 then
    local variants_col = db:getCollection("variants")
    for doc in variants_col:find(bson_query({
      projectId = project_id,
      productId = { ["$in"] = json.array(existing_ids) },
    })):iterator() do
      if doc.productId and doc.variantId then
        local list = variants_by_product[doc.productId]
        if not list then
          list = {}
          variants_by_product[doc.productId] = list
        end
        list[#list + 1] = doc
        if doc.sku then
          unique_skus[doc.sku] = true
        end
      end
    end
  end

  local prices_by_sku = {}
  local sku_list = unique_keys(unique_skus)
  if #sku_list > 0 then
    local prices_col = db:getCollection("prices")
    for doc in prices_col:find(bson_query({
      projectId = project_id,
      sku = { ["$in"] = json.array(sku_list) },
    })):iterator() do
      if doc.sku and doc.priceId then
        local list = prices_by_sku[doc.sku]
        if not list then
          list = {}
          prices_by_sku[doc.sku] = list
        end
        list[#list + 1] = doc
      end
    end
  end

  local ndjson_lines = {}
  for _, pid in ipairs(product_ids) do
    local prod = products_by_id[pid]
    if prod then
      local raw_variants = variants_by_product[pid] or {}
      table.sort(raw_variants, function(a, b)
        return tostring(a.variantId) < tostring(b.variantId)
      end)

      local variants_out = json.array()
      local min_price = nil
      local max_price = nil
      local total_stock = 0

      for _, v in ipairs(raw_variants) do
        local stock = tonumber(v.stock) or 0
        total_stock = total_stock + stock

        local raw_prices = (v.sku and prices_by_sku[v.sku]) or {}
        table.sort(raw_prices, function(a, b)
          return tostring(a.priceId) < tostring(b.priceId)
        end)

        local prices_out = json.array()
        for _, p in ipairs(raw_prices) do
          local amount = tonumber(p.amountCents) or 0
          if min_price == nil or amount < min_price then
            min_price = amount
          end
          if max_price == nil or amount > max_price then
            max_price = amount
          end
          prices_out[#prices_out + 1] = {
            priceId = tostring(p.priceId),
            currency = tostring(p.currency or "EUR"),
            amountCents = amount,
          }
        end

        variants_out[#variants_out + 1] = {
          variantId = tostring(v.variantId),
          sku = tostring(v.sku or ""),
          color = tostring(v.color or ""),
          size = tostring(v.size or ""),
          stock = stock,
          prices = prices_out,
        }
      end

      local view_doc = {
        projectId = tostring(project_id),
        productId = tostring(pid),
        name = tostring(prod.name or ""),
        category = tostring(prod.category or ""),
        active = prod.active == true,
        version = tonumber(prod.version) or 0,
        variants = variants_out,
        minPriceCents = min_price ~= nil and min_price or json.null,
        maxPriceCents = max_price ~= nil and max_price or json.null,
        totalStock = total_stock,
        coveredThroughMs = covered_through,
      }

      ndjson_lines[#ndjson_lines + 1] = json.encode({
        index = {
          _index = destination,
          _id = pid,
          version = covered_through,
          version_type = "external_gte",
        },
      })
      ndjson_lines[#ndjson_lines + 1] = json.encode(view_doc)
    else
      ndjson_lines[#ndjson_lines + 1] = json.encode({
        delete = {
          _index = destination,
          _id = pid,
          version = covered_through,
          version_type = "external_gte",
        },
      })
    end
  end

  local resp = http.post(es_url() .. "/_bulk", {
    headers = { ["Content-Type"] = "application/x-ndjson" },
    body = table.concat(ndjson_lines, "\n") .. "\n",
  })
  if not resp.ok then
    error("Elasticsearch _bulk failed with status " .. tostring(resp.status) .. ": " .. tostring(resp.body))
  end

  local parsed = resp:json()
  local completions = {}
  local failures = {}
  for idx, item_res in ipairs(parsed.items or {}) do
    local pid = product_ids[idx]
    local action = item_res.index or item_res.delete
    local status = action and tonumber(action.status) or 500
    -- 200/201: indexed/deleted; 404: already deleted; 409: newer external_gte version already in ES
    if status == 200 or status == 201 or status == 404 or status == 409 then
      completions[pid] = covered_through
    else
      failures[pid] = "ES bulk status " .. tostring(status) .. ": " .. json.encode(action and action.error or action)
    end
  end

  return completions, failures
end

-- ---------------------------------------------------------------------------
-- Refresher (`product-catalog`)
-- ---------------------------------------------------------------------------

local function refresh_product_catalog(batch, ctx)
  local covered_through = ctx:capture_freshness()
  local product_ids = entity_ids(batch.items)
  local completions, failures = assemble_and_bulk_upsert(
    batch.project_id,
    batch.destination,
    product_ids,
    covered_through
  )
  return { completions = completions, failures = failures }
end

-- ---------------------------------------------------------------------------
-- Lifecycle (`product-catalog`: initialize, backfill, reclaim)
-- ---------------------------------------------------------------------------

local function init_product_catalog(task, ctx)
  local dest = make_index_name(task.project_id, task.incarnation)
  ctx:checkpoint_destination(dest)

  local resp = http.put(es_url() .. "/" .. dest, {
    json = {
      settings = {
        number_of_shards = 1,
        number_of_replicas = 0,
      },
      mappings = {
        properties = {
          projectId = { type = "keyword" },
          productId = { type = "keyword" },
          name = { type = "text", fields = { keyword = { type = "keyword" } } },
          category = { type = "keyword" },
          active = { type = "boolean" },
          version = { type = "long" },
          minPriceCents = { type = "long" },
          maxPriceCents = { type = "long" },
          totalStock = { type = "long" },
          coveredThroughMs = { type = "long" },
          variants = {
            type = "object",
            properties = {
              variantId = { type = "keyword" },
              sku = { type = "keyword" },
              color = { type = "keyword" },
              size = { type = "keyword" },
              stock = { type = "long" },
              prices = {
                type = "object",
                properties = {
                  priceId = { type = "keyword" },
                  currency = { type = "keyword" },
                  amountCents = { type = "long" },
                },
              },
            },
          },
        },
      },
    },
  })

  if not resp.ok then
    local body_str = tostring(resp.body or "")
    if not body_str:find("resource_already_exists_exception", 1, true) then
      error("failed to create ES index " .. dest .. ": " .. tostring(resp.status) .. " " .. body_str)
    end
  end

  log.info("Initialized Elasticsearch index", { project_id = task.project_id, destination = dest })
  return { destination = dest }
end

local function backfill_product_catalog(task, ctx)
  local after_id = task.checkpoint and task.checkpoint.after_product_id or nil
  local page_size = 64
  local products_col = db:getCollection("products")
  local total = 0

  while true do
    if ctx:is_cancelled() then
      return
    end

    local filter = { projectId = task.project_id }
    if after_id then
      filter.productId = { ["$gt"] = after_id }
    end

    local page_ids = {}
    for doc in products_col:find(filter, {
      sort = { productId = 1 },
      limit = page_size,
      projection = { productId = 1 },
    }):iterator() do
      if doc.productId then
        page_ids[#page_ids + 1] = tostring(doc.productId)
      end
    end

    if #page_ids == 0 then
      break
    end

    -- Use 1 as initial backfill version so any live refresh (epoch ms) always wins external_gte.
    local _, failures = assemble_and_bulk_upsert(task.project_id, task.destination, page_ids, 1)
    for pid, err in pairs(failures) do
      error("backfill failed for " .. tostring(pid) .. ": " .. tostring(err))
    end

    total = total + #page_ids
    after_id = page_ids[#page_ids]
    ctx:checkpoint({ after_product_id = after_id, backfilled = total })
  end

  log.info("Completed backfill", {
    project_id = task.project_id,
    destination = task.destination,
    products = total,
  })
end

local function reclaim_product_catalog(task, ctx)
  local resp = http.delete(es_url() .. "/" .. task.destination)
  if not resp.ok and resp.status ~= 404 then
    error("failed to delete ES index " .. task.destination .. ": " .. tostring(resp.status))
  end
  log.info("Reclaimed Elasticsearch index", { destination = task.destination })
end

-- Register both relationships on ONE shared ResolveStream + VM pool.
ripple.resolver("variant-prices", resolve_variant_prices)
ripple.resolver("product-variants", resolve_product_variants)
ripple.refresher("product-catalog", refresh_product_catalog)
ripple.lifecycle("product-catalog", {
  initialize = init_product_catalog,
  backfill = backfill_product_catalog,
  reclaim = reclaim_product_catalog,
})
