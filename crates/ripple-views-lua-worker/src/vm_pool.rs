//! Dedicated OS-thread LuaJIT VM pool, `ctx` userdata bindings, and batch/task marshalling.

use crate::{
    config::LuaWorkerConfig,
    error::LuaWorkerError,
    lua_env::{ActiveCancelToken, HttpRuntime, create_lua_vm},
    registry::{LifecycleHookKeys, VmRegistrations, load_script_into_vm},
};
use mlua::{Function, Lua, LuaSerdeExt, RegistryKey, Table, UserData, UserDataMethods, Value};
use ripple_views_worker_sdk::{
    BackfillTask, BatchOutcome, EntityRef, InitializeOutput, InitializeTask, LifecycleContext,
    Metadata, ReclaimTask, RefreshBatch, RefreshContext, ResolutionBatch, ResolutionContext,
    ViewEntityRef, WorkerError,
};
use std::{
    collections::HashMap,
    sync::{Arc, mpsc as std_mpsc},
};
use tokio::sync::{mpsc, oneshot};

pub(crate) enum VmJob {
    Resolve {
        batch: ResolutionBatch,
        ctx: Arc<ResolutionContext>,
        reply: oneshot::Sender<Result<BatchOutcome<EntityRef>, WorkerError>>,
    },
    Refresh {
        batch: RefreshBatch,
        ctx: Arc<RefreshContext>,
        reply: oneshot::Sender<Result<BatchOutcome<ViewEntityRef>, WorkerError>>,
    },
    Initialize {
        task: InitializeTask,
        ctx: Arc<LifecycleContext>,
        reply: oneshot::Sender<Result<InitializeOutput, WorkerError>>,
    },
    Backfill {
        task: BackfillTask,
        ctx: Arc<LifecycleContext>,
        reply: oneshot::Sender<Result<(), WorkerError>>,
    },
    Reclaim {
        task: ReclaimTask,
        ctx: Arc<LifecycleContext>,
        reply: oneshot::Sender<Result<(), WorkerError>>,
    },
}

struct VmSlot {
    tx: std_mpsc::Sender<VmJob>,
}

/// Pool of dedicated OS-thread LuaJIT VMs sized to a group's `concurrency`.
pub(crate) struct VmPool {
    idle_tx: mpsc::Sender<VmSlot>,
    idle_rx: tokio::sync::Mutex<mpsc::Receiver<VmSlot>>,
}

impl VmPool {
    pub fn spawn(
        role: &'static str,
        pool_name: &str,
        size: usize,
        config: &LuaWorkerConfig,
        http_rt: HttpRuntime,
    ) -> Result<Self, LuaWorkerError> {
        let size = size.max(1);
        let (idle_tx, idle_rx) = mpsc::channel::<VmSlot>(size);

        for idx in 0..size {
            let (job_tx, job_rx) = std_mpsc::channel::<VmJob>();
            let (boot_tx, boot_rx) = std_mpsc::channel::<Result<(), String>>();

            let script_path = config.worker.script.clone();
            let lua_path = config.worker.lua_path.clone();
            let lua_cpath = config.worker.lua_cpath.clone();
            let http_rt = http_rt.clone();
            let pool_name_owned = pool_name.to_owned();
            let thread_name = format!("lua-{role}-{pool_name}-{idx}");

            std::thread::Builder::new()
                .name(thread_name)
                .spawn(move || {
                    let rt_handle = http_rt.rt_handle.clone();
                    let init_res = (|| -> Result<(Lua, VmDispatch), String> {
                        let lua = create_lua_vm(
                            &script_path,
                            lua_path.as_deref(),
                            lua_cpath.as_deref(),
                            http_rt,
                        )
                        .map_err(|e| e.to_string())?;
                        let regs =
                            load_script_into_vm(&lua, &script_path).map_err(|e| e.to_string())?;
                        let dispatch = VmDispatch::from_regs(regs);
                        dispatch.run_on_init(&lua, role, &pool_name_owned)?;
                        Ok((lua, dispatch))
                    })();

                    let (lua, dispatch) = match init_res {
                        Ok(pair) => {
                            let _ = boot_tx.send(Ok(()));
                            pair
                        }
                        Err(err) => {
                            let _ = boot_tx.send(Err(err));
                            return;
                        }
                    };

                    while let Ok(job) = job_rx.recv() {
                        dispatch.execute(&lua, &rt_handle, job);
                    }
                })
                .map_err(LuaWorkerError::Io)?;

            match boot_rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(LuaWorkerError::Lua(err)),
                Err(_) => {
                    return Err(LuaWorkerError::Lua(
                        "Lua VM thread exited unexpectedly during startup".into(),
                    ));
                }
            }

            idle_tx
                .try_send(VmSlot { tx: job_tx })
                .map_err(|_| LuaWorkerError::Lua("failed to enqueue VM slot".into()))?;
        }

        Ok(Self {
            idle_tx,
            idle_rx: tokio::sync::Mutex::new(idle_rx),
        })
    }

    pub async fn execute<T>(
        &self,
        make_job: impl FnOnce(oneshot::Sender<Result<T, WorkerError>>) -> VmJob,
    ) -> Result<T, WorkerError> {
        let slot = self
            .idle_rx
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| WorkerError::Handler("Lua VM pool shut down".into()))?;
        let (reply_tx, reply_rx) = oneshot::channel();
        let send_ok = slot.tx.send(make_job(reply_tx)).is_ok();
        let res = if send_ok {
            reply_rx
                .await
                .unwrap_or_else(|_| Err(WorkerError::Handler("Lua VM thread terminated".into())))
        } else {
            Err(WorkerError::Handler("Lua VM thread channel closed".into()))
        };
        let _ = self.idle_tx.send(slot).await;
        res
    }
}

struct VmDispatch {
    on_init: Vec<RegistryKey>,
    resolvers: HashMap<String, Arc<RegistryKey>>,
    resolver_wildcard: Option<Arc<RegistryKey>>,
    refreshers: HashMap<String, Arc<RegistryKey>>,
    refresher_wildcard: Option<Arc<RegistryKey>>,
    lifecycle: HashMap<String, Arc<LifecycleHookKeys>>,
    lifecycle_wildcard: Option<Arc<LifecycleHookKeys>>,
}

impl VmDispatch {
    fn from_regs(regs: VmRegistrations) -> Self {
        let mut resolvers = HashMap::new();
        let mut resolver_wildcard = None;
        for (entry, key) in regs.resolvers {
            let key = Arc::new(key);
            if entry.relationship_ids.is_empty() {
                resolver_wildcard = Some(key);
            } else {
                for id in entry.relationship_ids {
                    resolvers.insert(id, key.clone());
                }
            }
        }

        let mut refreshers = HashMap::new();
        let mut refresher_wildcard = None;
        for (entry, key) in regs.refreshers {
            let key = Arc::new(key);
            if entry.view_ids.is_empty() {
                refresher_wildcard = Some(key);
            } else {
                for id in entry.view_ids {
                    refreshers.insert(id, key.clone());
                }
            }
        }

        let mut lifecycle = HashMap::new();
        let mut lifecycle_wildcard = None;
        for (entry, keys) in regs.lifecycle {
            let keys = Arc::new(keys);
            if entry.view_ids.is_empty() {
                lifecycle_wildcard = Some(keys);
            } else {
                for id in entry.view_ids {
                    lifecycle.insert(id, keys.clone());
                }
            }
        }

        Self {
            on_init: regs.on_init,
            resolvers,
            resolver_wildcard,
            refreshers,
            refresher_wildcard,
            lifecycle,
            lifecycle_wildcard,
        }
    }

    fn run_on_init(&self, lua: &Lua, role: &str, pool: &str) -> Result<(), String> {
        for key in &self.on_init {
            let func: Function = lua
                .registry_value(key)
                .map_err(|e| format!("failed to load on_init callback: {e}"))?;
            let info = lua
                .create_table()
                .map_err(|e| format!("create on_init info table: {e}"))?;
            info.set("role", role)
                .map_err(|e| format!("set info.role: {e}"))?;
            info.set("pool", pool)
                .map_err(|e| format!("set info.pool: {e}"))?;
            func.call::<()>(info)
                .map_err(|e| format!("on_init callback failed: {e}"))?;
        }
        Ok(())
    }

    fn execute(&self, lua: &Lua, rt: &tokio::runtime::Handle, job: VmJob) {
        match job {
            VmJob::Resolve { batch, ctx, reply } => {
                lua.set_app_data(ActiveCancelToken(Some(ctx.cancel_token().clone())));
                let res = self.run_resolve(lua, rt, &batch, ctx);
                lua.set_app_data(ActiveCancelToken(None));
                let _ = reply.send(res);
            }
            VmJob::Refresh { batch, ctx, reply } => {
                lua.set_app_data(ActiveCancelToken(Some(ctx.cancel_token().clone())));
                let res = self.run_refresh(lua, rt, &batch, ctx);
                lua.set_app_data(ActiveCancelToken(None));
                let _ = reply.send(res);
            }
            VmJob::Initialize { task, ctx, reply } => {
                lua.set_app_data(ActiveCancelToken(Some(ctx.cancel_token().clone())));
                let res = self.run_initialize(lua, rt, &task, ctx);
                lua.set_app_data(ActiveCancelToken(None));
                let _ = reply.send(res);
            }
            VmJob::Backfill { task, ctx, reply } => {
                lua.set_app_data(ActiveCancelToken(Some(ctx.cancel_token().clone())));
                let res = self.run_backfill(lua, rt, &task, ctx);
                lua.set_app_data(ActiveCancelToken(None));
                let _ = reply.send(res);
            }
            VmJob::Reclaim { task, ctx, reply } => {
                lua.set_app_data(ActiveCancelToken(Some(ctx.cancel_token().clone())));
                let res = self.run_reclaim(lua, rt, &task, ctx);
                lua.set_app_data(ActiveCancelToken(None));
                let _ = reply.send(res);
            }
        }
    }

    fn run_resolve(
        &self,
        lua: &Lua,
        rt: &tokio::runtime::Handle,
        batch: &ResolutionBatch,
        ctx: Arc<ResolutionContext>,
    ) -> Result<BatchOutcome<EntityRef>, WorkerError> {
        let key = self
            .resolvers
            .get(batch.relationship_id.as_ref())
            .or(self.resolver_wildcard.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no Lua resolver registered for relationship {:?}",
                    batch.relationship_id
                ))
            })?;
        let func: Function = lua
            .registry_value(key.as_ref())
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        let batch_tbl =
            resolution_batch_to_lua(lua, batch).map_err(|e| WorkerError::Handler(e.to_string()))?;
        let ctx_ud = LuaResolutionCtx {
            ctx,
            rt: rt.clone(),
        };
        let ret: Value = func
            .call((batch_tbl, ctx_ud))
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        parse_resolution_return(batch, ret)
    }

    fn run_refresh(
        &self,
        lua: &Lua,
        rt: &tokio::runtime::Handle,
        batch: &RefreshBatch,
        ctx: Arc<RefreshContext>,
    ) -> Result<BatchOutcome<ViewEntityRef>, WorkerError> {
        let key = self
            .refreshers
            .get(batch.view_id.as_ref())
            .or(self.refresher_wildcard.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no Lua refresher registered for view {:?}",
                    batch.view_id
                ))
            })?;
        let func: Function = lua
            .registry_value(key.as_ref())
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        let batch_tbl =
            refresh_batch_to_lua(lua, batch).map_err(|e| WorkerError::Handler(e.to_string()))?;
        let ctx_ud = LuaRefreshCtx {
            ctx,
            rt: rt.clone(),
        };
        let ret: Value = func
            .call((batch_tbl, ctx_ud))
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        parse_refresh_return(batch, ret)
    }

    fn run_initialize(
        &self,
        lua: &Lua,
        rt: &tokio::runtime::Handle,
        task: &InitializeTask,
        ctx: Arc<LifecycleContext>,
    ) -> Result<InitializeOutput, WorkerError> {
        let hooks = self
            .lifecycle
            .get(task.view_id.as_ref())
            .or(self.lifecycle_wildcard.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no Lua lifecycle handler registered for view {:?}",
                    task.view_id
                ))
            })?;
        let key = hooks.initialize.as_ref().ok_or_else(|| {
            WorkerError::Handler(format!(
                "Lua lifecycle handler for view {:?} has no 'initialize' hook",
                task.view_id
            ))
        })?;
        let func: Function = lua
            .registry_value(key)
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        let task_tbl =
            initialize_task_to_lua(lua, task).map_err(|e| WorkerError::Handler(e.to_string()))?;
        let ctx_ud = LuaLifecycleCtx {
            ctx,
            rt: rt.clone(),
        };
        let ret: Value = func
            .call((task_tbl, ctx_ud))
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        match ret {
            Value::String(s) => Ok(InitializeOutput::new(
                s.to_str()
                    .map_err(|e| WorkerError::Handler(e.to_string()))?
                    .to_owned(),
            )),
            Value::Table(t) => {
                let dest: String = t.get("destination").map_err(|_| {
                    WorkerError::Handler(
                        "initialize handler must return { destination = \"...\" } or destination string"
                            .into(),
                    )
                })?;
                Ok(InitializeOutput::new(dest))
            }
            _ => Err(WorkerError::Handler(
                "initialize handler must return { destination = \"...\" } or destination string"
                    .into(),
            )),
        }
    }

    fn run_backfill(
        &self,
        lua: &Lua,
        rt: &tokio::runtime::Handle,
        task: &BackfillTask,
        ctx: Arc<LifecycleContext>,
    ) -> Result<(), WorkerError> {
        let hooks = self
            .lifecycle
            .get(task.view_id.as_ref())
            .or(self.lifecycle_wildcard.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no Lua lifecycle handler registered for view {:?}",
                    task.view_id
                ))
            })?;
        let key = hooks.backfill.as_ref().ok_or_else(|| {
            WorkerError::Handler(format!(
                "Lua lifecycle handler for view {:?} has no 'backfill' hook",
                task.view_id
            ))
        })?;
        let func: Function = lua
            .registry_value(key)
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        let task_tbl =
            backfill_task_to_lua(lua, task).map_err(|e| WorkerError::Handler(e.to_string()))?;
        let ctx_ud = LuaLifecycleCtx {
            ctx,
            rt: rt.clone(),
        };
        func.call::<()>((task_tbl, ctx_ud))
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        Ok(())
    }

    fn run_reclaim(
        &self,
        lua: &Lua,
        rt: &tokio::runtime::Handle,
        task: &ReclaimTask,
        ctx: Arc<LifecycleContext>,
    ) -> Result<(), WorkerError> {
        let hooks = self
            .lifecycle
            .get(task.view_id.as_ref())
            .or(self.lifecycle_wildcard.as_ref())
            .ok_or_else(|| {
                WorkerError::Handler(format!(
                    "no Lua lifecycle handler registered for view {:?}",
                    task.view_id
                ))
            })?;
        let key = hooks.reclaim.as_ref().ok_or_else(|| {
            WorkerError::Handler(format!(
                "Lua lifecycle handler for view {:?} has no 'reclaim' hook",
                task.view_id
            ))
        })?;
        let func: Function = lua
            .registry_value(key)
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        let task_tbl =
            reclaim_task_to_lua(lua, task).map_err(|e| WorkerError::Handler(e.to_string()))?;
        let ctx_ud = LuaLifecycleCtx {
            ctx,
            rt: rt.clone(),
        };
        func.call::<()>((task_tbl, ctx_ud))
            .map_err(|e| WorkerError::Handler(e.to_string()))?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Context UserData
// ---------------------------------------------------------------------------

struct LuaResolutionCtx {
    ctx: Arc<ResolutionContext>,
    rt: tokio::runtime::Handle,
}

impl UserData for LuaResolutionCtx {
    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_method("is_cancelled", |_, this, ()| Ok(this.ctx.is_cancelled()));
        methods.add_method("capture_freshness", |_, this, ()| {
            this.rt
                .block_on(this.ctx.capture_freshness())
                .map_err(|e| mlua::Error::RuntimeError(e.to_string()))
        });
        methods.add_method(
            "emit_targets",
            |_, this, (source_id, target_ids): (String, Vec<String>)| {
                this.rt
                    .block_on(this.ctx.emit_targets(source_id, target_ids))
                    .map_err(|e| mlua::Error::RuntimeError(e.to_string()))
            },
        );
        methods.add_method("flush_targets", |_, this, ()| {
            this.rt
                .block_on(this.ctx.flush_targets())
                .map_err(|e| mlua::Error::RuntimeError(e.to_string()))
        });
    }
}

struct LuaRefreshCtx {
    ctx: Arc<RefreshContext>,
    rt: tokio::runtime::Handle,
}

impl UserData for LuaRefreshCtx {
    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_method("is_cancelled", |_, this, ()| Ok(this.ctx.is_cancelled()));
        methods.add_method("capture_freshness", |_, this, ()| {
            this.rt
                .block_on(this.ctx.capture_freshness())
                .map_err(|e| mlua::Error::RuntimeError(e.to_string()))
        });
    }
}

struct LuaLifecycleCtx {
    ctx: Arc<LifecycleContext>,
    rt: tokio::runtime::Handle,
}

impl UserData for LuaLifecycleCtx {
    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_method("is_cancelled", |_, this, ()| Ok(this.ctx.is_cancelled()));
        methods.add_method("checkpoint", |lua, this, val: Value| {
            let json_val: serde_json::Value = lua.from_value(val)?;
            let res = this
                .rt
                .block_on(this.ctx.checkpoint(json_val))
                .map_err(|e| mlua::Error::RuntimeError(e.to_string()))?;
            let tbl = lua.create_table()?;
            tbl.set("cancel_requested", res.cancel_requested)?;
            tbl.set("lease_expires_at_ms", res.lease_expires_at_ms)?;
            Ok(tbl)
        });
        methods.add_method("checkpoint_destination", |lua, this, dest: String| {
            let res = this
                .rt
                .block_on(this.ctx.checkpoint_destination(&dest))
                .map_err(|e| mlua::Error::RuntimeError(e.to_string()))?;
            let tbl = lua.create_table()?;
            tbl.set("cancel_requested", res.cancel_requested)?;
            tbl.set("lease_expires_at_ms", res.lease_expires_at_ms)?;
            Ok(tbl)
        });
    }
}

// ---------------------------------------------------------------------------
// Lua table marshalling & return parsing
// ---------------------------------------------------------------------------

fn metadata_to_lua(lua: &Lua, meta: &Metadata) -> mlua::Result<Table> {
    let tbl = lua.create_table()?;
    for (k, entries) in meta.iter() {
        let arr = lua.create_table_with_capacity(entries.len(), 0)?;
        for (i, entry) in entries.iter().enumerate() {
            let e_tbl = lua.create_table()?;
            e_tbl.set("timestamp_ms", entry.timestamp)?;
            e_tbl.set("value", lua.to_value(&entry.value)?)?;
            arr.set(i + 1, e_tbl)?;
        }
        tbl.set(k, arr)?;
    }
    Ok(tbl)
}

fn resolution_batch_to_lua(lua: &Lua, batch: &ResolutionBatch) -> mlua::Result<Table> {
    let tbl = lua.create_table()?;
    tbl.set("lease_id", batch.lease_id.as_str())?;
    tbl.set("project_id", batch.project_id.as_ref())?;
    tbl.set("relationship_id", batch.relationship_id.as_ref())?;
    tbl.set("lease_timeout_ms", batch.lease_timeout_ms)?;

    let items = lua.create_table_with_capacity(batch.items.len(), 0)?;
    for (idx, item) in batch.items.iter().enumerate() {
        let it = lua.create_table()?;
        let ent = lua.create_table()?;
        ent.set("project_id", item.entity.project_id.as_ref())?;
        ent.set("entity_type", item.entity.entity_type.as_ref())?;
        ent.set("entity_id", item.entity.entity_id.as_str())?;
        it.set("entity", ent)?;
        it.set("captured_generation", item.captured_generation.as_str())?;
        it.set("consecutive_failures", item.consecutive_failures)?;
        if let Some(b) = item.aggregate_bounds() {
            let bt = lua.create_table()?;
            bt.set("earliest_ms", b.earliest)?;
            bt.set("latest_ms", b.latest)?;
            it.set("bounds", bt)?;
        }
        let conts = lua.create_table_with_capacity(item.continuations.len(), 0)?;
        for (ci, (c, b)) in item.continuations.iter().enumerate() {
            let ct = lua.create_table()?;
            ct.set("view_id", c.view_id.as_ref())?;
            ct.set("view_dependency_id", c.view_dependency_id.as_ref())?;
            ct.set("earliest_ms", b.earliest)?;
            ct.set("latest_ms", b.latest)?;
            conts.set(ci + 1, ct)?;
        }
        it.set("continuations", conts)?;
        it.set("metadata", metadata_to_lua(lua, &item.metadata)?)?;
        items.set(idx + 1, it)?;
    }
    tbl.set("items", items)?;
    Ok(tbl)
}

fn refresh_batch_to_lua(lua: &Lua, batch: &RefreshBatch) -> mlua::Result<Table> {
    let tbl = lua.create_table()?;
    tbl.set("lease_id", batch.lease_id.as_str())?;
    tbl.set("project_id", batch.project_id.as_ref())?;
    tbl.set("view_id", batch.view_id.as_ref())?;
    tbl.set("instance_id", batch.instance_id.as_ref())?;
    tbl.set("incarnation", batch.incarnation.as_ref())?;
    tbl.set("destination", batch.destination.as_ref())?;
    tbl.set("lease_timeout_ms", batch.lease_timeout_ms)?;

    let items = lua.create_table_with_capacity(batch.items.len(), 0)?;
    for (idx, item) in batch.items.iter().enumerate() {
        let it = lua.create_table()?;
        let ent = lua.create_table()?;
        ent.set("project_id", item.entity.project_id.as_ref())?;
        ent.set("view_id", item.entity.view_id.as_ref())?;
        ent.set("instance_id", item.entity.instance_id.as_ref())?;
        ent.set("incarnation", item.entity.incarnation.as_ref())?;
        ent.set("entity_id", item.entity.entity_id.as_str())?;
        it.set("entity", ent)?;
        it.set("captured_generation", item.captured_generation.as_str())?;
        it.set("consecutive_failures", item.consecutive_failures)?;

        let demand = lua.create_table()?;
        demand.set("earliest_ms", item.demand.bounds.earliest)?;
        demand.set("latest_ms", item.demand.bounds.latest)?;
        demand.set("eligible_at_ms", item.demand.eligible_at_ms)?;
        demand.set("metadata", metadata_to_lua(lua, &item.demand.metadata)?)?;
        it.set("demand", demand)?;

        if let Some(cov) = item.coverage {
            let ct = lua.create_table()?;
            ct.set("covered_through_ms", cov.covered_through)?;
            it.set("coverage", ct)?;
        }
        items.set(idx + 1, it)?;
    }
    tbl.set("items", items)?;
    Ok(tbl)
}

fn initialize_task_to_lua(lua: &Lua, task: &InitializeTask) -> mlua::Result<Table> {
    let tbl = lua.create_table()?;
    tbl.set("kind", "initialize")?;
    tbl.set("project_id", task.project_id.as_ref())?;
    tbl.set("view_id", task.view_id.as_ref())?;
    tbl.set("instance_id", task.instance_id.as_ref())?;
    tbl.set("incarnation", task.incarnation.as_ref())?;
    tbl.set("consecutive_failures", task.consecutive_failures)?;
    if let Some(cp) = &task.checkpoint {
        tbl.set("checkpoint", lua.to_value(cp)?)?;
    }
    Ok(tbl)
}

fn backfill_task_to_lua(lua: &Lua, task: &BackfillTask) -> mlua::Result<Table> {
    let tbl = lua.create_table()?;
    tbl.set("kind", "backfill")?;
    tbl.set("project_id", task.project_id.as_ref())?;
    tbl.set("view_id", task.view_id.as_ref())?;
    tbl.set("instance_id", task.instance_id.as_ref())?;
    tbl.set("incarnation", task.incarnation.as_ref())?;
    tbl.set("destination", task.destination.as_ref())?;
    tbl.set("consecutive_failures", task.consecutive_failures)?;
    if let Some(cp) = &task.checkpoint {
        tbl.set("checkpoint", lua.to_value(cp)?)?;
    }
    Ok(tbl)
}

fn reclaim_task_to_lua(lua: &Lua, task: &ReclaimTask) -> mlua::Result<Table> {
    let tbl = lua.create_table()?;
    tbl.set("kind", "reclaim")?;
    tbl.set("project_id", task.project_id.as_ref())?;
    tbl.set("view_id", task.view_id.as_ref())?;
    tbl.set("instance_id", task.instance_id.as_ref())?;
    tbl.set("incarnation", task.incarnation.as_ref())?;
    tbl.set("destination", task.destination.as_ref())?;
    tbl.set("consecutive_failures", task.consecutive_failures)?;
    if let Some(cp) = &task.checkpoint {
        tbl.set("checkpoint", lua.to_value(cp)?)?;
    }
    Ok(tbl)
}

fn parse_resolution_return(
    batch: &ResolutionBatch,
    ret: Value,
) -> Result<BatchOutcome<EntityRef>, WorkerError> {
    let Value::Table(tbl) = ret else {
        return Err(WorkerError::Handler(
            "resolver must return a table: { covered_through_ms = N } or { completions = {...}, failures = {...} }"
                .into(),
        ));
    };
    if let Some(ts) = tbl
        .get::<Option<u64>>("covered_through_ms")
        .map_err(|e| WorkerError::Handler(e.to_string()))?
    {
        return Ok(BatchOutcome::complete_all_resolution(batch, ts));
    }
    let by_id: HashMap<&str, &EntityRef> = batch
        .items
        .iter()
        .map(|i| (i.entity.entity_id.as_str(), &i.entity))
        .collect();
    let mut outcome = BatchOutcome::new();
    if let Some(comp) = tbl
        .get::<Option<Table>>("completions")
        .map_err(|e| WorkerError::Handler(e.to_string()))?
    {
        for pair in comp.pairs::<String, u64>() {
            let (id, ts) = pair.map_err(|e| WorkerError::Handler(e.to_string()))?;
            if let Some(entity) = by_id.get(id.as_str()) {
                outcome.complete((*entity).clone(), ts);
            }
        }
    }
    if let Some(fail) = tbl
        .get::<Option<Table>>("failures")
        .map_err(|e| WorkerError::Handler(e.to_string()))?
    {
        for pair in fail.pairs::<String, String>() {
            let (id, msg) = pair.map_err(|e| WorkerError::Handler(e.to_string()))?;
            if let Some(entity) = by_id.get(id.as_str()) {
                outcome.fail((*entity).clone(), msg);
            }
        }
    }
    Ok(outcome)
}

fn parse_refresh_return(
    batch: &RefreshBatch,
    ret: Value,
) -> Result<BatchOutcome<ViewEntityRef>, WorkerError> {
    let Value::Table(tbl) = ret else {
        return Err(WorkerError::Handler(
            "refresher must return a table: { covered_through_ms = N } or { completions = {...}, failures = {...} }"
                .into(),
        ));
    };
    if let Some(ts) = tbl
        .get::<Option<u64>>("covered_through_ms")
        .map_err(|e| WorkerError::Handler(e.to_string()))?
    {
        return Ok(BatchOutcome::complete_all_refresh(batch, ts));
    }
    let by_id: HashMap<&str, &ViewEntityRef> = batch
        .items
        .iter()
        .map(|i| (i.entity.entity_id.as_str(), &i.entity))
        .collect();
    let mut outcome = BatchOutcome::new();
    if let Some(comp) = tbl
        .get::<Option<Table>>("completions")
        .map_err(|e| WorkerError::Handler(e.to_string()))?
    {
        for pair in comp.pairs::<String, u64>() {
            let (id, ts) = pair.map_err(|e| WorkerError::Handler(e.to_string()))?;
            if let Some(entity) = by_id.get(id.as_str()) {
                outcome.complete((*entity).clone(), ts);
            }
        }
    }
    if let Some(fail) = tbl
        .get::<Option<Table>>("failures")
        .map_err(|e| WorkerError::Handler(e.to_string()))?
    {
        for pair in fail.pairs::<String, String>() {
            let (id, msg) = pair.map_err(|e| WorkerError::Handler(e.to_string()))?;
            if let Some(entity) = by_id.get(id.as_str()) {
                outcome.fail((*entity).clone(), msg);
            }
        }
    }
    Ok(outcome)
}
