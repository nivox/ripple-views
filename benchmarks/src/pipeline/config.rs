use super::{Result, RunConfig, StoreMode, invalid};
use crate::{ingestion::StoreModeKind, store::Layout};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, str::FromStr};

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigOverrides {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layout: Option<Layout>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_mode: Option<StoreModeKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub callers: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_batch_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_concurrency: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_items: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_capacity: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_cas_retries: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coalesce_demands: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coalescer_max_tracked_keys: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coalescer_max_wave_keys: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace_writes: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub db_dir: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repetitions: Option<usize>,

    // Scheduler
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_ready_sources: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_low_watermark: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_ready_views: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view_low_watermark: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refill_page_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observer_channel_capacity: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub periodic_reconcile_ms: Option<u64>,

    // Workers
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolver_workers: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materializer_workers: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolver_batch_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materializer_batch_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolver_latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolver_jitter_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materializer_latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materializer_jitter_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolver_page_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resolver_failure_percent: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub materializer_failure_percent: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub specialize_workers: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poisoned_projects: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_base_backoff_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circuit_breaker_threshold: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circuit_breaker_backoff_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gc_interval_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gc_retention_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gc_batch_limit: Option<usize>,
}

impl ConfigOverrides {
    pub fn apply(&mut self, other: &Self) {
        macro_rules! set_if {
            ($($field:ident),* $(,)?) => {
                $(if let Some(v) = other.$field.clone() { self.$field = Some(v); })*
            };
        }
        set_if!(
            layout,
            store_mode,
            callers,
            call_batch_size,
            read_concurrency,
            batch_items,
            queue_capacity,
            max_cas_retries,
            coalesce_demands,
            coalescer_max_tracked_keys,
            coalescer_max_wave_keys,
            trace_writes,
            db_dir,
            repetitions,
            max_ready_sources,
            source_low_watermark,
            max_ready_views,
            view_low_watermark,
            refill_page_size,
            observer_channel_capacity,
            periodic_reconcile_ms,
            resolver_workers,
            materializer_workers,
            resolver_batch_size,
            materializer_batch_size,
            resolver_latency_ms,
            resolver_jitter_ms,
            materializer_latency_ms,
            materializer_jitter_ms,
            resolver_page_size,
            resolver_failure_percent,
            materializer_failure_percent,
            specialize_workers,
            poisoned_projects,
            retry_base_backoff_ms,
            circuit_breaker_threshold,
            circuit_breaker_backoff_ms,
            gc_interval_ms,
            gc_retention_ms,
            gc_batch_limit,
        );
    }

    pub fn pinned_keys(&self) -> Vec<&'static str> {
        let mut keys = Vec::new();
        macro_rules! push_if {
            ($($field:ident => $name:literal),* $(,)?) => {
                $(if self.$field.is_some() { keys.push($name); })*
            };
        }
        push_if!(
            layout => "layout",
            store_mode => "store_mode",
            callers => "callers",
            call_batch_size => "call_batch_size",
            read_concurrency => "read_concurrency",
            batch_items => "batch_items",
            queue_capacity => "queue_capacity",
            max_cas_retries => "max_cas_retries",
            coalesce_demands => "coalesce_demands",
            coalescer_max_tracked_keys => "coalescer_max_tracked_keys",
            coalescer_max_wave_keys => "coalescer_max_wave_keys",
            trace_writes => "trace_writes",
            db_dir => "db_dir",
            repetitions => "repetitions",
            max_ready_sources => "max_ready_sources",
            source_low_watermark => "source_low_watermark",
            max_ready_views => "max_ready_views",
            view_low_watermark => "view_low_watermark",
            refill_page_size => "refill_page_size",
            observer_channel_capacity => "observer_channel_capacity",
            periodic_reconcile_ms => "periodic_reconcile_ms",
            resolver_workers => "resolver_workers",
            materializer_workers => "materializer_workers",
            resolver_batch_size => "resolver_batch_size",
            materializer_batch_size => "materializer_batch_size",
            resolver_latency_ms => "resolver_latency_ms",
            resolver_jitter_ms => "resolver_jitter_ms",
            materializer_latency_ms => "materializer_latency_ms",
            materializer_jitter_ms => "materializer_jitter_ms",
            resolver_page_size => "resolver_page_size",
            resolver_failure_percent => "resolver_failure_percent",
            materializer_failure_percent => "materializer_failure_percent",
            specialize_workers => "specialize_workers",
            poisoned_projects => "poisoned_projects",
            retry_base_backoff_ms => "retry_base_backoff_ms",
            circuit_breaker_threshold => "circuit_breaker_threshold",
            circuit_breaker_backoff_ms => "circuit_breaker_backoff_ms",
            gc_interval_ms => "gc_interval_ms",
            gc_retention_ms => "gc_retention_ms",
            gc_batch_limit => "gc_batch_limit",
        );
        keys
    }

    pub fn is_empty(&self) -> bool {
        self.pinned_keys().is_empty()
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixSpec {
    #[serde(default)]
    pub layout: Option<Vec<Layout>>,
    #[serde(default)]
    pub store_mode: Option<Vec<StoreModeKind>>,
    #[serde(default)]
    pub callers: Option<Vec<usize>>,
    #[serde(default)]
    pub call_batch_size: Option<Vec<usize>>,
    #[serde(default)]
    pub read_concurrency: Option<Vec<usize>>,
    #[serde(default)]
    pub batch_items: Option<Vec<usize>>,
    #[serde(default)]
    pub queue_capacity: Option<Vec<usize>>,
    #[serde(default)]
    pub max_cas_retries: Option<Vec<usize>>,
    #[serde(default)]
    pub coalesce_demands: Option<Vec<bool>>,
    #[serde(default)]
    pub coalescer_max_tracked_keys: Option<Vec<usize>>,
    #[serde(default)]
    pub coalescer_max_wave_keys: Option<Vec<usize>>,
    #[serde(default)]
    pub trace_writes: Option<Vec<bool>>,
    #[serde(default)]
    pub repetitions: Option<Vec<usize>>,

    #[serde(default)]
    pub max_ready_sources: Option<Vec<usize>>,
    #[serde(default)]
    pub source_low_watermark: Option<Vec<usize>>,
    #[serde(default)]
    pub max_ready_views: Option<Vec<usize>>,
    #[serde(default)]
    pub view_low_watermark: Option<Vec<usize>>,
    #[serde(default)]
    pub refill_page_size: Option<Vec<usize>>,
    #[serde(default)]
    pub observer_channel_capacity: Option<Vec<usize>>,
    #[serde(default)]
    pub periodic_reconcile_ms: Option<Vec<u64>>,

    #[serde(default)]
    pub resolver_workers: Option<Vec<usize>>,
    #[serde(default)]
    pub materializer_workers: Option<Vec<usize>>,
    #[serde(default)]
    pub resolver_batch_size: Option<Vec<usize>>,
    #[serde(default)]
    pub materializer_batch_size: Option<Vec<usize>>,
    #[serde(default)]
    pub resolver_latency_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub resolver_jitter_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub materializer_latency_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub materializer_jitter_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub resolver_page_size: Option<Vec<usize>>,
    #[serde(default)]
    pub resolver_failure_percent: Option<Vec<u8>>,
    #[serde(default)]
    pub materializer_failure_percent: Option<Vec<u8>>,
    #[serde(default)]
    pub specialize_workers: Option<Vec<bool>>,
    #[serde(default)]
    pub poisoned_projects: Option<Vec<usize>>,
    #[serde(default)]
    pub retry_base_backoff_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub circuit_breaker_threshold: Option<Vec<u32>>,
    #[serde(default)]
    pub circuit_breaker_backoff_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub gc_interval_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub gc_retention_ms: Option<Vec<u64>>,
    #[serde(default)]
    pub gc_batch_limit: Option<Vec<usize>>,

    #[serde(default)]
    pub exclude: Vec<ConfigOverrides>,
    #[serde(default)]
    pub include: Vec<ConfigOverrides>,
}

pub struct ResolvedRun {
    pub matrix: Option<ConfigOverrides>,
    pub config: RunConfig,
    pub repetitions: usize,
}

fn expand_axis<T: Clone>(
    rows: Vec<ConfigOverrides>,
    axis: Option<&Vec<T>>,
    name: &str,
    pinned: bool,
    mut set: impl FnMut(&mut ConfigOverrides, T),
) -> Result<Vec<ConfigOverrides>> {
    let Some(values) = axis else {
        return Ok(rows);
    };
    if values.is_empty() {
        return Err(invalid(format!("matrix.{name} cannot be empty")));
    }
    if pinned {
        return Ok(rows);
    }
    let mut out = Vec::with_capacity(rows.len() * values.len());
    for row in rows {
        for value in values {
            let mut next = row.clone();
            set(&mut next, value.clone());
            out.push(next);
        }
    }
    Ok(out)
}

fn matches_exclude(candidate: &ConfigOverrides, pattern: &ConfigOverrides) -> bool {
    macro_rules! chk {
        ($($field:ident),* $(,)?) => {
            $((pattern.$field.is_none() || pattern.$field == candidate.$field))&&*
        };
    }
    chk!(
        layout,
        store_mode,
        callers,
        call_batch_size,
        read_concurrency,
        batch_items,
        queue_capacity,
        max_cas_retries,
        coalesce_demands,
        coalescer_max_tracked_keys,
        coalescer_max_wave_keys,
        trace_writes,
        db_dir,
        repetitions,
        max_ready_sources,
        source_low_watermark,
        max_ready_views,
        view_low_watermark,
        refill_page_size,
        observer_channel_capacity,
        periodic_reconcile_ms,
        resolver_workers,
        materializer_workers,
        resolver_batch_size,
        materializer_batch_size,
        resolver_latency_ms,
        resolver_jitter_ms,
        materializer_latency_ms,
        materializer_jitter_ms,
        resolver_page_size,
        resolver_failure_percent,
        materializer_failure_percent,
        specialize_workers,
        poisoned_projects,
        retry_base_backoff_ms,
        circuit_breaker_threshold,
        circuit_breaker_backoff_ms,
        gc_interval_ms,
        gc_retention_ms,
        gc_batch_limit,
    )
}

pub fn resolve_runs(
    file_config: Option<&ConfigOverrides>,
    matrix: Option<&MatrixSpec>,
    cli: &ConfigOverrides,
) -> Result<Vec<ResolvedRun>> {
    let pinned = cli.pinned_keys();
    let is_pinned = |k: &str| pinned.contains(&k);

    let matrix_entries: Vec<Option<ConfigOverrides>> = match matrix {
        None => vec![None],
        Some(spec) => {
            let mut rows = vec![ConfigOverrides::default()];
            macro_rules! axis {
                ($field:ident, $name:literal) => {
                    rows = expand_axis(
                        rows,
                        spec.$field.as_ref(),
                        $name,
                        is_pinned($name),
                        |c, v| c.$field = Some(v),
                    )?;
                };
            }
            axis!(layout, "layout");
            axis!(store_mode, "store_mode");
            axis!(callers, "callers");
            axis!(call_batch_size, "call_batch_size");
            axis!(read_concurrency, "read_concurrency");
            axis!(batch_items, "batch_items");
            axis!(queue_capacity, "queue_capacity");
            axis!(max_cas_retries, "max_cas_retries");
            axis!(coalesce_demands, "coalesce_demands");
            axis!(coalescer_max_tracked_keys, "coalescer_max_tracked_keys");
            axis!(coalescer_max_wave_keys, "coalescer_max_wave_keys");
            axis!(trace_writes, "trace_writes");
            axis!(repetitions, "repetitions");
            axis!(max_ready_sources, "max_ready_sources");
            axis!(source_low_watermark, "source_low_watermark");
            axis!(max_ready_views, "max_ready_views");
            axis!(view_low_watermark, "view_low_watermark");
            axis!(refill_page_size, "refill_page_size");
            axis!(observer_channel_capacity, "observer_channel_capacity");
            axis!(periodic_reconcile_ms, "periodic_reconcile_ms");
            axis!(resolver_workers, "resolver_workers");
            axis!(materializer_workers, "materializer_workers");
            axis!(resolver_batch_size, "resolver_batch_size");
            axis!(materializer_batch_size, "materializer_batch_size");
            axis!(resolver_latency_ms, "resolver_latency_ms");
            axis!(resolver_jitter_ms, "resolver_jitter_ms");
            axis!(materializer_latency_ms, "materializer_latency_ms");
            axis!(materializer_jitter_ms, "materializer_jitter_ms");
            axis!(resolver_page_size, "resolver_page_size");
            axis!(resolver_failure_percent, "resolver_failure_percent");
            axis!(materializer_failure_percent, "materializer_failure_percent");
            axis!(specialize_workers, "specialize_workers");
            axis!(poisoned_projects, "poisoned_projects");
            axis!(retry_base_backoff_ms, "retry_base_backoff_ms");
            axis!(circuit_breaker_threshold, "circuit_breaker_threshold");
            axis!(circuit_breaker_backoff_ms, "circuit_breaker_backoff_ms");
            axis!(gc_interval_ms, "gc_interval_ms");
            axis!(gc_retention_ms, "gc_retention_ms");
            axis!(gc_batch_limit, "gc_batch_limit");

            rows.retain(|row| {
                !spec
                    .exclude
                    .iter()
                    .any(|ex| !ex.is_empty() && matches_exclude(row, ex))
            });
            for inc in &spec.include {
                rows.push(inc.clone());
            }
            if rows.is_empty() {
                return Err(invalid("matrix produced zero runs"));
            }
            rows.into_iter().map(Some).collect()
        }
    };

    let mut runs = Vec::with_capacity(matrix_entries.len());
    for matrix_entry in matrix_entries {
        let mut merged = ConfigOverrides::default();
        if let Some(fc) = file_config {
            merged.apply(fc);
        }
        if let Some(mc) = &matrix_entry {
            merged.apply(mc);
        }
        merged.apply(cli);

        let config = build_run_config(&merged)?;
        let repetitions = merged.repetitions.unwrap_or(1);
        if repetitions == 0 {
            return Err(invalid("repetitions must be positive"));
        }
        runs.push(ResolvedRun {
            matrix: matrix_entry,
            config,
            repetitions,
        });
    }
    Ok(runs)
}

fn build_run_config(o: &ConfigOverrides) -> Result<RunConfig> {
    let mut cfg = RunConfig::default();
    if let Some(v) = o.layout {
        cfg.layout = v;
    }
    let queue_capacity = o.queue_capacity.unwrap_or(64);
    let max_items = o.batch_items.unwrap_or(256);
    if let Some(kind) = o.store_mode {
        cfg.store_mode = match kind {
            StoreModeKind::Direct => StoreMode::Direct,
            StoreModeKind::Batched => StoreMode::Batched {
                reads: true,
                writes: true,
                queue_capacity,
                max_items,
            },
            StoreModeKind::BatchedRead => StoreMode::Batched {
                reads: true,
                writes: false,
                queue_capacity,
                max_items,
            },
            StoreModeKind::BatchedWrite => StoreMode::Batched {
                reads: false,
                writes: true,
                queue_capacity,
                max_items,
            },
        };
    } else if o.queue_capacity.is_some() || o.batch_items.is_some() {
        cfg.store_mode = StoreMode::Batched {
            reads: true,
            writes: true,
            queue_capacity,
            max_items,
        };
    }
    macro_rules! set_opt {
        ($($field:ident),* $(,)?) => {
            $(if let Some(v) = o.$field.clone() { cfg.$field = v; })*
        };
    }
    set_opt!(
        callers,
        call_batch_size,
        max_cas_retries,
        coalesce_demands,
        coalescer_max_tracked_keys,
        coalescer_max_wave_keys,
        trace_writes,
        max_ready_sources,
        source_low_watermark,
        max_ready_views,
        view_low_watermark,
        refill_page_size,
        observer_channel_capacity,
        periodic_reconcile_ms,
        resolver_workers,
        materializer_workers,
        resolver_batch_size,
        materializer_batch_size,
        resolver_latency_ms,
        resolver_jitter_ms,
        materializer_latency_ms,
        materializer_jitter_ms,
        resolver_page_size,
        resolver_failure_percent,
        materializer_failure_percent,
        specialize_workers,
        poisoned_projects,
        retry_base_backoff_ms,
        circuit_breaker_threshold,
        circuit_breaker_backoff_ms,
        gc_interval_ms,
        gc_retention_ms,
        gc_batch_limit,
    );
    if o.read_concurrency.is_some() {
        cfg.read_concurrency = o.read_concurrency;
    }
    if o.db_dir.is_some() {
        cfg.db_dir = o.db_dir.clone();
    }
    cfg.validate()?;
    Ok(cfg)
}

pub fn parse_bool_flag(s: &str) -> Result<bool> {
    bool::from_str(s).map_err(|_| invalid(format!("invalid boolean {s:?}")))
}
