//! `ripple` Lua registration module, startup discovery pass, filtering, and shared-stream grouping.

use crate::{
    config::{FilterSection, LuaWorkerConfig},
    error::LuaWorkerError,
    lua_env::{HttpRuntime, create_lua_vm},
};
use mlua::{Function, Lua, RegistryKey, Table, Value};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    path::Path,
};

#[derive(Clone, Debug)]
pub(crate) struct ResolverEntry {
    pub relationship_ids: Vec<String>, // empty = wildcard
    pub project_ids: Vec<String>,
    pub max_batch_size: Option<u32>,
    pub concurrency: Option<usize>,
    pub pool: String,
}

#[derive(Clone, Debug)]
pub(crate) struct RefresherEntry {
    pub view_ids: Vec<String>, // empty = wildcard
    pub project_ids: Vec<String>,
    pub max_batch_size: Option<u32>,
    pub concurrency: Option<usize>,
    pub pool: String,
}

#[derive(Clone, Debug)]
pub(crate) struct LifecycleEntry {
    pub view_ids: Vec<String>, // empty = wildcard
    pub project_ids: Vec<String>,
    pub concurrency: Option<usize>,
    pub pool: String,
    pub allow_initialize: bool,
    pub allow_backfill: bool,
    pub allow_reclaim: bool,
}

/// Captured registrations inside a single Lua VM (including function `RegistryKey`s).
#[derive(Default)]
pub(crate) struct VmRegistrations {
    pub on_init: Vec<RegistryKey>,
    pub resolvers: Vec<(ResolverEntry, RegistryKey)>,
    pub refreshers: Vec<(RefresherEntry, RegistryKey)>,
    pub lifecycle: Vec<(LifecycleEntry, LifecycleHookKeys)>,
}

pub(crate) struct LifecycleHookKeys {
    pub initialize: Option<RegistryKey>,
    pub backfill: Option<RegistryKey>,
    pub reclaim: Option<RegistryKey>,
}

/// Grouped stream/pool specifications produced by the discovery pass.
#[derive(Clone, Debug)]
pub(crate) struct ResolverGroup {
    pub pool: String,
    pub relationship_ids: Vec<String>, // empty = wildcard
    pub project_ids: Vec<String>,
    pub max_batch_size: u32,
    pub concurrency: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct RefreshGroup {
    pub pool: String,
    pub view_ids: Vec<String>, // empty = wildcard
    pub project_ids: Vec<String>,
    pub max_batch_size: u32,
    pub concurrency: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct LifecycleGroup {
    pub pool: String,
    pub view_ids: Vec<String>, // empty = wildcard
    pub project_ids: Vec<String>,
    pub concurrency: usize,
    pub allow_initialize: bool,
    pub allow_backfill: bool,
    pub allow_reclaim: bool,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct DiscoveredPlan {
    pub resolvers: Vec<ResolverGroup>,
    pub refreshers: Vec<RefreshGroup>,
    pub lifecycle: Vec<LifecycleGroup>,
}

/// Install the `ripple` registration module into `lua` and return the `VmRegistrations`
/// once the user's entrypoint script has been executed.
pub(crate) fn load_script_into_vm(
    lua: &Lua,
    script_path: &Path,
) -> Result<VmRegistrations, LuaWorkerError> {
    lua.set_app_data(VmRegistrations::default());
    install_ripple_module(lua)?;

    let source = std::fs::read_to_string(script_path)?;
    let chunk_name = script_path.to_string_lossy();
    lua.load(&source)
        .set_name(chunk_name.as_ref())
        .exec()
        .map_err(|e| LuaWorkerError::Lua(format!("executing {chunk_name}: {e}")))?;

    let regs = lua.remove_app_data::<VmRegistrations>().unwrap_or_default();
    Ok(regs)
}

fn install_ripple_module(lua: &Lua) -> Result<(), LuaWorkerError> {
    let tbl = lua.create_table()?;

    tbl.set(
        "on_init",
        lua.create_function(|lua, func: Function| {
            let key = lua.create_registry_value(func)?;
            if let Some(mut regs) = lua.app_data_mut::<VmRegistrations>() {
                regs.on_init.push(key);
            }
            Ok(())
        })?,
    )?;

    tbl.set(
        "resolver",
        lua.create_function(|lua, args: mlua::Variadic<Value>| {
            let (entry, func) = parse_resolver_registration(args)?;
            let key = lua.create_registry_value(func)?;
            if let Some(mut regs) = lua.app_data_mut::<VmRegistrations>() {
                regs.resolvers.push((entry, key));
            }
            Ok(())
        })?,
    )?;

    tbl.set(
        "refresher",
        lua.create_function(|lua, args: mlua::Variadic<Value>| {
            let (entry, func) = parse_refresher_registration(args)?;
            let key = lua.create_registry_value(func)?;
            if let Some(mut regs) = lua.app_data_mut::<VmRegistrations>() {
                regs.refreshers.push((entry, key));
            }
            Ok(())
        })?,
    )?;

    tbl.set(
        "lifecycle",
        lua.create_function(|lua, args: mlua::Variadic<Value>| {
            let (entry, hooks_tbl) = parse_lifecycle_registration(args)?;
            let init_fn: Option<Function> = hooks_tbl.get("initialize")?;
            let backfill_fn: Option<Function> = hooks_tbl.get("backfill")?;
            let reclaim_fn: Option<Function> = hooks_tbl.get("reclaim")?;
            if init_fn.is_none() && backfill_fn.is_none() && reclaim_fn.is_none() {
                return Err(mlua::Error::RuntimeError(
                    "ripple.lifecycle requires at least one of initialize, backfill, or reclaim"
                        .into(),
                ));
            }
            let keys = LifecycleHookKeys {
                initialize: init_fn.map(|f| lua.create_registry_value(f)).transpose()?,
                backfill: backfill_fn
                    .map(|f| lua.create_registry_value(f))
                    .transpose()?,
                reclaim: reclaim_fn
                    .map(|f| lua.create_registry_value(f))
                    .transpose()?,
            };
            let mut entry = entry;
            entry.allow_initialize = keys.initialize.is_some();
            entry.allow_backfill = keys.backfill.is_some();
            entry.allow_reclaim = keys.reclaim.is_some();
            if let Some(mut regs) = lua.app_data_mut::<VmRegistrations>() {
                regs.lifecycle.push((entry, keys));
            }
            Ok(())
        })?,
    )?;

    lua.globals().set("ripple", tbl.clone())?;
    let package: Table = lua.globals().get("package")?;
    let loaded: Table = package.get("loaded")?;
    loaded.set("ripple", tbl)?;
    Ok(())
}

fn read_string_list(tbl: &Table, key: &str) -> mlua::Result<Vec<String>> {
    let Some(list) = tbl.get::<Option<Table>>(key)? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for item in list.sequence_values::<String>() {
        out.push(item?);
    }
    Ok(out)
}

fn parse_resolver_registration(
    args: mlua::Variadic<Value>,
) -> mlua::Result<(ResolverEntry, Function)> {
    let (mut ids, opts, func) = match args.len() {
        2 => match (&args[0], &args[1]) {
            (Value::String(id), Value::Function(f)) => {
                (vec![id.to_str()?.to_owned()], None, f.clone())
            }
            (Value::Table(t), Value::Function(f)) => (Vec::new(), Some(t.clone()), f.clone()),
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "ripple.resolver expects (id_or_opts, [opts], handler_fn)".into(),
                ));
            }
        },
        3 => match (&args[0], &args[1], &args[2]) {
            (Value::String(id), Value::Table(t), Value::Function(f)) => {
                (vec![id.to_str()?.to_owned()], Some(t.clone()), f.clone())
            }
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "ripple.resolver(id, opts, handler_fn) expects (string, table, function)"
                        .into(),
                ));
            }
        },
        _ => {
            return Err(mlua::Error::RuntimeError(
                "ripple.resolver expects 2 or 3 arguments".into(),
            ));
        }
    };

    let mut project_ids = Vec::new();
    let mut max_batch_size = None;
    let mut concurrency = None;
    let mut pool = "default".to_owned();

    if let Some(t) = opts {
        if ids.is_empty() {
            ids = read_string_list(&t, "relationship_ids")?;
        }
        project_ids = read_string_list(&t, "project_ids")?;
        max_batch_size = t.get::<Option<u32>>("max_batch_size")?;
        concurrency = t.get::<Option<usize>>("concurrency")?;
        if let Some(p) = t.get::<Option<String>>("pool")?
            && !p.trim().is_empty()
        {
            pool = p;
        }
    }

    Ok((
        ResolverEntry {
            relationship_ids: ids,
            project_ids,
            max_batch_size,
            concurrency,
            pool,
        },
        func,
    ))
}

fn parse_refresher_registration(
    args: mlua::Variadic<Value>,
) -> mlua::Result<(RefresherEntry, Function)> {
    let (mut ids, opts, func) = match args.len() {
        2 => match (&args[0], &args[1]) {
            (Value::String(id), Value::Function(f)) => {
                (vec![id.to_str()?.to_owned()], None, f.clone())
            }
            (Value::Table(t), Value::Function(f)) => (Vec::new(), Some(t.clone()), f.clone()),
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "ripple.refresher expects (view_id_or_opts, [opts], handler_fn)".into(),
                ));
            }
        },
        3 => match (&args[0], &args[1], &args[2]) {
            (Value::String(id), Value::Table(t), Value::Function(f)) => {
                (vec![id.to_str()?.to_owned()], Some(t.clone()), f.clone())
            }
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "ripple.refresher(view_id, opts, handler_fn) expects (string, table, function)"
                        .into(),
                ));
            }
        },
        _ => {
            return Err(mlua::Error::RuntimeError(
                "ripple.refresher expects 2 or 3 arguments".into(),
            ));
        }
    };

    let mut project_ids = Vec::new();
    let mut max_batch_size = None;
    let mut concurrency = None;
    let mut pool = "default".to_owned();

    if let Some(t) = opts {
        if ids.is_empty() {
            ids = read_string_list(&t, "view_ids")?;
        }
        project_ids = read_string_list(&t, "project_ids")?;
        max_batch_size = t.get::<Option<u32>>("max_batch_size")?;
        concurrency = t.get::<Option<usize>>("concurrency")?;
        if let Some(p) = t.get::<Option<String>>("pool")?
            && !p.trim().is_empty()
        {
            pool = p;
        }
    }

    Ok((
        RefresherEntry {
            view_ids: ids,
            project_ids,
            max_batch_size,
            concurrency,
            pool,
        },
        func,
    ))
}

fn parse_lifecycle_registration(
    args: mlua::Variadic<Value>,
) -> mlua::Result<(LifecycleEntry, Table)> {
    let (mut ids, opts, hooks) = match args.len() {
        2 => match (&args[0], &args[1]) {
            (Value::String(id), Value::Table(h)) => {
                (vec![id.to_str()?.to_owned()], None, h.clone())
            }
            (Value::Table(t), Value::Table(h)) => (Vec::new(), Some(t.clone()), h.clone()),
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "ripple.lifecycle expects (view_id_or_opts, [opts], hooks_table)".into(),
                ));
            }
        },
        3 => match (&args[0], &args[1], &args[2]) {
            (Value::String(id), Value::Table(t), Value::Table(h)) => {
                (vec![id.to_str()?.to_owned()], Some(t.clone()), h.clone())
            }
            _ => {
                return Err(mlua::Error::RuntimeError(
                    "ripple.lifecycle(view_id, opts, hooks) expects (string, table, table)".into(),
                ));
            }
        },
        _ => {
            return Err(mlua::Error::RuntimeError(
                "ripple.lifecycle expects 2 or 3 arguments".into(),
            ));
        }
    };

    let mut project_ids = Vec::new();
    let mut concurrency = None;
    let mut pool = "default".to_owned();

    if let Some(t) = opts {
        if ids.is_empty() {
            ids = read_string_list(&t, "view_ids")?;
        }
        project_ids = read_string_list(&t, "project_ids")?;
        concurrency = t.get::<Option<usize>>("concurrency")?;
        if let Some(p) = t.get::<Option<String>>("pool")?
            && !p.trim().is_empty()
        {
            pool = p;
        }
    }

    Ok((
        LifecycleEntry {
            view_ids: ids,
            project_ids,
            concurrency,
            pool,
            allow_initialize: false,
            allow_backfill: false,
            allow_reclaim: false,
        },
        hooks,
    ))
}

fn effective_projects(entry_projects: &[String], filters: &FilterSection) -> Vec<String> {
    let mut set: BTreeSet<String> = if !filters.project_ids.is_empty() {
        if entry_projects.is_empty() {
            filters.project_ids.iter().cloned().collect()
        } else {
            let allowed: HashSet<&str> = filters.project_ids.iter().map(String::as_str).collect();
            entry_projects
                .iter()
                .filter(|p| allowed.contains(p.as_str()))
                .cloned()
                .collect()
        }
    } else {
        entry_projects.iter().cloned().collect()
    };
    set.retain(|s| !s.trim().is_empty());
    set.into_iter().collect()
}

fn filter_ids(entry_ids: &[String], only: &[String]) -> Option<Vec<String>> {
    if only.is_empty() {
        return Some(entry_ids.to_vec());
    }
    if entry_ids.is_empty() {
        return Some(only.to_vec());
    }
    let allowed: HashSet<&str> = only.iter().map(String::as_str).collect();
    let kept: Vec<String> = entry_ids
        .iter()
        .filter(|id| allowed.contains(id.as_str()))
        .cloned()
        .collect();
    (!kept.is_empty()).then_some(kept)
}

/// Run the discovery pass in a temporary VM (without calling `on_init`), apply operational
/// filters, validate no duplicate registrations, and group compatible registrations into
/// shared streams/pools.
pub(crate) fn discover_plan(
    config: &LuaWorkerConfig,
    http_rt: HttpRuntime,
) -> Result<DiscoveredPlan, LuaWorkerError> {
    let lua = create_lua_vm(
        &config.worker.script,
        config.worker.lua_path.as_deref(),
        config.worker.lua_cpath.as_deref(),
        http_rt,
    )?;
    let regs = load_script_into_vm(&lua, &config.worker.script)?;

    let mut plan = DiscoveredPlan::default();

    // 1. Resolvers
    if config.filters.enable_resolvers {
        type Key = (String, Vec<String>, u32, usize);
        let mut groups: BTreeMap<Key, (bool, BTreeSet<String>)> = BTreeMap::new();
        let mut seen_ids: HashSet<(Vec<String>, String)> = HashSet::new();

        for (entry, _) in &regs.resolvers {
            let Some(ids) = filter_ids(&entry.relationship_ids, &config.filters.only_relationships)
            else {
                continue;
            };
            let projects = effective_projects(&entry.project_ids, &config.filters);
            if !config.filters.project_ids.is_empty() && projects.is_empty() {
                continue;
            }
            for id in &ids {
                if !seen_ids.insert((projects.clone(), id.clone())) {
                    return Err(LuaWorkerError::Config(format!(
                        "duplicate resolver registration for relationship {id:?}"
                    )));
                }
            }
            let key = (
                entry.pool.clone(),
                projects,
                entry
                    .max_batch_size
                    .unwrap_or(config.worker.default_max_batch_size),
                entry
                    .concurrency
                    .unwrap_or(config.worker.default_concurrency)
                    .max(1),
            );
            let slot = groups
                .entry(key)
                .or_insert_with(|| (false, BTreeSet::new()));
            if ids.is_empty() {
                slot.0 = true;
            } else {
                slot.1.extend(ids);
            }
        }

        for ((pool, project_ids, max_batch_size, concurrency), (is_wildcard, ids)) in groups {
            plan.resolvers.push(ResolverGroup {
                pool,
                relationship_ids: if is_wildcard {
                    Vec::new()
                } else {
                    ids.into_iter().collect()
                },
                project_ids,
                max_batch_size,
                concurrency,
            });
        }
    }

    // 2. Refreshers
    if config.filters.enable_refreshers {
        type Key = (String, Vec<String>, u32, usize);
        let mut groups: BTreeMap<Key, (bool, BTreeSet<String>)> = BTreeMap::new();
        let mut seen_ids: HashSet<(Vec<String>, String)> = HashSet::new();

        for (entry, _) in &regs.refreshers {
            let Some(ids) = filter_ids(&entry.view_ids, &config.filters.only_views) else {
                continue;
            };
            let projects = effective_projects(&entry.project_ids, &config.filters);
            if !config.filters.project_ids.is_empty() && projects.is_empty() {
                continue;
            }
            for id in &ids {
                if !seen_ids.insert((projects.clone(), id.clone())) {
                    return Err(LuaWorkerError::Config(format!(
                        "duplicate refresher registration for view {id:?}"
                    )));
                }
            }
            let key = (
                entry.pool.clone(),
                projects,
                entry
                    .max_batch_size
                    .unwrap_or(config.worker.default_max_batch_size),
                entry
                    .concurrency
                    .unwrap_or(config.worker.default_concurrency)
                    .max(1),
            );
            let slot = groups
                .entry(key)
                .or_insert_with(|| (false, BTreeSet::new()));
            if ids.is_empty() {
                slot.0 = true;
            } else {
                slot.1.extend(ids);
            }
        }

        for ((pool, project_ids, max_batch_size, concurrency), (is_wildcard, ids)) in groups {
            plan.refreshers.push(RefreshGroup {
                pool,
                view_ids: if is_wildcard {
                    Vec::new()
                } else {
                    ids.into_iter().collect()
                },
                project_ids,
                max_batch_size,
                concurrency,
            });
        }
    }

    // 3. Lifecycle
    if config.filters.enable_lifecycle {
        type Key = (String, Vec<String>, usize, bool, bool, bool);
        let mut groups: BTreeMap<Key, (bool, BTreeSet<String>)> = BTreeMap::new();
        let mut seen_ids: HashSet<(Vec<String>, String)> = HashSet::new();

        for (entry, _) in &regs.lifecycle {
            let Some(ids) = filter_ids(&entry.view_ids, &config.filters.only_views) else {
                continue;
            };
            let projects = effective_projects(&entry.project_ids, &config.filters);
            if !config.filters.project_ids.is_empty() && projects.is_empty() {
                continue;
            }
            for id in &ids {
                if !seen_ids.insert((projects.clone(), id.clone())) {
                    return Err(LuaWorkerError::Config(format!(
                        "duplicate lifecycle registration for view {id:?}"
                    )));
                }
            }
            let key = (
                entry.pool.clone(),
                projects,
                entry
                    .concurrency
                    .unwrap_or(config.worker.default_concurrency)
                    .max(1),
                entry.allow_initialize,
                entry.allow_backfill,
                entry.allow_reclaim,
            );
            let slot = groups
                .entry(key)
                .or_insert_with(|| (false, BTreeSet::new()));
            if ids.is_empty() {
                slot.0 = true;
            } else {
                slot.1.extend(ids);
            }
        }

        for (
            (pool, project_ids, concurrency, allow_initialize, allow_backfill, allow_reclaim),
            (is_wildcard, ids),
        ) in groups
        {
            plan.lifecycle.push(LifecycleGroup {
                pool,
                view_ids: if is_wildcard {
                    Vec::new()
                } else {
                    ids.into_iter().collect()
                },
                project_ids,
                concurrency,
                allow_initialize,
                allow_backfill,
                allow_reclaim,
            });
        }
    }

    Ok(plan)
}
