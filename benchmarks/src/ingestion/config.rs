use super::{Result, RunConfig, StoreMode, invalid};
use crate::store::Layout;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, str::FromStr};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum IngestorKind {
    #[default]
    Default,
}

impl FromStr for IngestorKind {
    type Err = Box<dyn std::error::Error + Send + Sync>;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "default" => Ok(Self::Default),
            _ => Err(invalid(format!("unknown ingestor {value}"))),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum StoreModeKind {
    Direct,
    #[default]
    Batched,
    #[serde(alias = "batched_read")]
    BatchedRead,
    #[serde(alias = "batched_write")]
    BatchedWrite,
}

impl FromStr for StoreModeKind {
    type Err = Box<dyn std::error::Error + Send + Sync>;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "direct" => Ok(Self::Direct),
            "batched" => Ok(Self::Batched),
            "batched-read" => Ok(Self::BatchedRead),
            "batched-write" => Ok(Self::BatchedWrite),
            _ => Err(invalid(format!("unknown store_mode {value}"))),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigOverrides {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layout: Option<Layout>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_mode: Option<StoreModeKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ingestor: Option<IngestorKind>,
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
}

impl ConfigOverrides {
    pub fn is_empty(&self) -> bool {
        self.layout.is_none()
            && self.store_mode.is_none()
            && self.ingestor.is_none()
            && self.callers.is_none()
            && self.call_batch_size.is_none()
            && self.read_concurrency.is_none()
            && self.batch_items.is_none()
            && self.queue_capacity.is_none()
            && self.max_cas_retries.is_none()
            && self.coalesce_demands.is_none()
            && self.coalescer_max_tracked_keys.is_none()
            && self.coalescer_max_wave_keys.is_none()
            && self.trace_writes.is_none()
            && self.db_dir.is_none()
            && self.repetitions.is_none()
    }

    pub fn apply(&mut self, other: &Self) {
        if let Some(v) = other.layout {
            self.layout = Some(v);
        }
        if let Some(v) = other.store_mode {
            self.store_mode = Some(v);
        }
        if let Some(v) = other.ingestor {
            self.ingestor = Some(v);
        }
        if let Some(v) = other.callers {
            self.callers = Some(v);
        }
        if let Some(v) = other.call_batch_size {
            self.call_batch_size = Some(v);
        }
        if let Some(v) = other.read_concurrency {
            self.read_concurrency = Some(v);
        }
        if let Some(v) = other.batch_items {
            self.batch_items = Some(v);
        }
        if let Some(v) = other.queue_capacity {
            self.queue_capacity = Some(v);
        }
        if let Some(v) = other.max_cas_retries {
            self.max_cas_retries = Some(v);
        }
        if let Some(v) = other.coalesce_demands {
            self.coalesce_demands = Some(v);
        }
        if let Some(v) = other.coalescer_max_tracked_keys {
            self.coalescer_max_tracked_keys = Some(v);
        }
        if let Some(v) = other.coalescer_max_wave_keys {
            self.coalescer_max_wave_keys = Some(v);
        }
        if let Some(v) = other.trace_writes {
            self.trace_writes = Some(v);
        }
        if let Some(v) = &other.db_dir {
            self.db_dir = Some(v.clone());
        }
        if let Some(v) = other.repetitions {
            self.repetitions = Some(v);
        }
    }

    pub fn matches(&self, pattern: &Self) -> bool {
        pattern.layout.is_none_or(|v| self.layout == Some(v))
            && pattern
                .store_mode
                .is_none_or(|v| self.store_mode == Some(v))
            && pattern.ingestor.is_none_or(|v| self.ingestor == Some(v))
            && pattern.callers.is_none_or(|v| self.callers == Some(v))
            && pattern
                .call_batch_size
                .is_none_or(|v| self.call_batch_size == Some(v))
            && pattern
                .read_concurrency
                .is_none_or(|v| self.read_concurrency == Some(v))
            && pattern
                .batch_items
                .is_none_or(|v| self.batch_items == Some(v))
            && pattern
                .queue_capacity
                .is_none_or(|v| self.queue_capacity == Some(v))
            && pattern
                .max_cas_retries
                .is_none_or(|v| self.max_cas_retries == Some(v))
            && pattern
                .coalesce_demands
                .is_none_or(|v| self.coalesce_demands == Some(v))
            && pattern
                .coalescer_max_tracked_keys
                .is_none_or(|v| self.coalescer_max_tracked_keys == Some(v))
            && pattern
                .coalescer_max_wave_keys
                .is_none_or(|v| self.coalescer_max_wave_keys == Some(v))
            && pattern
                .trace_writes
                .is_none_or(|v| self.trace_writes == Some(v))
            && pattern
                .db_dir
                .as_ref()
                .is_none_or(|v| self.db_dir.as_ref() == Some(v))
            && pattern
                .repetitions
                .is_none_or(|v| self.repetitions == Some(v))
    }

    pub fn resolve(&self, matrix: Option<ConfigOverrides>) -> Result<ResolvedRun> {
        let defaults = RunConfig::default();
        let mode_kind = self.store_mode.unwrap_or(StoreModeKind::Batched);
        let queue_capacity = self.queue_capacity.unwrap_or(64);
        let max_items = self.batch_items.unwrap_or(256);
        let repetitions = self.repetitions.unwrap_or(1);
        if repetitions == 0 {
            return Err(invalid("repetitions must be positive"));
        }

        let store_mode = match mode_kind {
            StoreModeKind::Direct => StoreMode::Direct,
            StoreModeKind::Batched | StoreModeKind::BatchedRead | StoreModeKind::BatchedWrite => {
                StoreMode::Batched {
                    reads: mode_kind != StoreModeKind::BatchedWrite,
                    writes: mode_kind != StoreModeKind::BatchedRead,
                    queue_capacity,
                    max_items,
                }
            }
        };

        let config = RunConfig {
            layout: self.layout.unwrap_or(defaults.layout),
            store_mode,
            ingestor: self.ingestor.unwrap_or(defaults.ingestor),
            callers: self.callers.unwrap_or(defaults.callers),
            call_batch_size: self.call_batch_size.unwrap_or(defaults.call_batch_size),
            read_concurrency: self.read_concurrency,
            max_cas_retries: self.max_cas_retries.unwrap_or(defaults.max_cas_retries),
            coalesce_demands: self.coalesce_demands.unwrap_or(defaults.coalesce_demands),
            coalescer_max_tracked_keys: self
                .coalescer_max_tracked_keys
                .unwrap_or(defaults.coalescer_max_tracked_keys),
            coalescer_max_wave_keys: self
                .coalescer_max_wave_keys
                .unwrap_or(defaults.coalescer_max_wave_keys),
            trace_writes: self.trace_writes.unwrap_or(defaults.trace_writes),
            db_dir: self.db_dir.clone(),
        };
        config.validate()?;

        Ok(ResolvedRun {
            config,
            repetitions,
            matrix,
        })
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatrixSpec {
    pub layout: Option<Vec<Layout>>,
    pub store_mode: Option<Vec<StoreModeKind>>,
    pub ingestor: Option<Vec<IngestorKind>>,
    pub callers: Option<Vec<usize>>,
    pub call_batch_size: Option<Vec<usize>>,
    pub read_concurrency: Option<Vec<usize>>,
    pub batch_items: Option<Vec<usize>>,
    pub queue_capacity: Option<Vec<usize>>,
    pub max_cas_retries: Option<Vec<usize>>,
    pub coalesce_demands: Option<Vec<bool>>,
    pub coalescer_max_tracked_keys: Option<Vec<usize>>,
    pub coalescer_max_wave_keys: Option<Vec<usize>>,
    pub trace_writes: Option<Vec<bool>>,
    pub db_dir: Option<Vec<PathBuf>>,
    pub repetitions: Option<Vec<usize>>,
    #[serde(default)]
    pub include: Vec<ConfigOverrides>,
    #[serde(default)]
    pub exclude: Vec<ConfigOverrides>,
}

impl MatrixSpec {
    fn has_axes(&self) -> bool {
        self.layout.is_some()
            || self.store_mode.is_some()
            || self.ingestor.is_some()
            || self.callers.is_some()
            || self.call_batch_size.is_some()
            || self.read_concurrency.is_some()
            || self.batch_items.is_some()
            || self.queue_capacity.is_some()
            || self.max_cas_retries.is_some()
            || self.coalesce_demands.is_some()
            || self.coalescer_max_tracked_keys.is_some()
            || self.coalescer_max_wave_keys.is_some()
            || self.trace_writes.is_some()
            || self.db_dir.is_some()
            || self.repetitions.is_some()
    }

    fn validate(&self) -> Result<()> {
        let empty_axis = [
            self.layout.as_ref().is_some_and(Vec::is_empty),
            self.store_mode.as_ref().is_some_and(Vec::is_empty),
            self.ingestor.as_ref().is_some_and(Vec::is_empty),
            self.callers.as_ref().is_some_and(Vec::is_empty),
            self.call_batch_size.as_ref().is_some_and(Vec::is_empty),
            self.read_concurrency.as_ref().is_some_and(Vec::is_empty),
            self.batch_items.as_ref().is_some_and(Vec::is_empty),
            self.queue_capacity.as_ref().is_some_and(Vec::is_empty),
            self.max_cas_retries.as_ref().is_some_and(Vec::is_empty),
            self.coalesce_demands.as_ref().is_some_and(Vec::is_empty),
            self.coalescer_max_tracked_keys
                .as_ref()
                .is_some_and(Vec::is_empty),
            self.coalescer_max_wave_keys
                .as_ref()
                .is_some_and(Vec::is_empty),
            self.trace_writes.as_ref().is_some_and(Vec::is_empty),
            self.db_dir.as_ref().is_some_and(Vec::is_empty),
            self.repetitions.as_ref().is_some_and(Vec::is_empty),
        ]
        .into_iter()
        .any(|empty| empty);
        if empty_axis {
            return Err(invalid("matrix axes must not be empty"));
        }
        if !self.has_axes() && self.include.is_empty() {
            return Err(invalid(
                "matrix requires at least one axis or include entry",
            ));
        }
        if self.include.iter().any(ConfigOverrides::is_empty) {
            return Err(invalid("matrix include entries must not be empty"));
        }
        if self.exclude.iter().any(ConfigOverrides::is_empty) {
            return Err(invalid("matrix exclude entries must not be empty"));
        }
        Ok(())
    }

    fn expand(&self, base: &ConfigOverrides, cli: &ConfigOverrides) -> Vec<ConfigOverrides> {
        let mut cells = if self.has_axes() {
            let mut acc = vec![ConfigOverrides::default()];
            expand_axis(&mut acc, &self.layout, cli.layout.is_some(), |c, v| {
                c.layout = Some(*v)
            });
            expand_axis(
                &mut acc,
                &self.store_mode,
                cli.store_mode.is_some(),
                |c, v| c.store_mode = Some(*v),
            );
            expand_axis(&mut acc, &self.ingestor, cli.ingestor.is_some(), |c, v| {
                c.ingestor = Some(*v)
            });
            expand_axis(&mut acc, &self.callers, cli.callers.is_some(), |c, v| {
                c.callers = Some(*v)
            });
            expand_axis(
                &mut acc,
                &self.call_batch_size,
                cli.call_batch_size.is_some(),
                |c, v| c.call_batch_size = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.read_concurrency,
                cli.read_concurrency.is_some(),
                |c, v| c.read_concurrency = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.batch_items,
                cli.batch_items.is_some(),
                |c, v| c.batch_items = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.queue_capacity,
                cli.queue_capacity.is_some(),
                |c, v| c.queue_capacity = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.max_cas_retries,
                cli.max_cas_retries.is_some(),
                |c, v| c.max_cas_retries = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.coalesce_demands,
                cli.coalesce_demands.is_some(),
                |c, v| c.coalesce_demands = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.coalescer_max_tracked_keys,
                cli.coalescer_max_tracked_keys.is_some(),
                |c, v| c.coalescer_max_tracked_keys = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.coalescer_max_wave_keys,
                cli.coalescer_max_wave_keys.is_some(),
                |c, v| c.coalescer_max_wave_keys = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.trace_writes,
                cli.trace_writes.is_some(),
                |c, v| c.trace_writes = Some(*v),
            );
            expand_axis(&mut acc, &self.db_dir, cli.db_dir.is_some(), |c, v| {
                c.db_dir = Some(v.clone())
            });
            expand_axis(
                &mut acc,
                &self.repetitions,
                cli.repetitions.is_some(),
                |c, v| c.repetitions = Some(*v),
            );

            acc.into_iter()
                .filter(|cell| {
                    let mut effective = base.clone();
                    effective.apply(cell);
                    !self
                        .exclude
                        .iter()
                        .any(|pattern| effective.matches(pattern))
                })
                .collect()
        } else {
            Vec::new()
        };

        cells.extend(self.include.iter().cloned());
        cells
    }
}

fn expand_axis<T>(
    acc: &mut Vec<ConfigOverrides>,
    axis: &Option<Vec<T>>,
    pinned: bool,
    assign: impl Fn(&mut ConfigOverrides, &T),
) {
    if pinned {
        return;
    }
    let Some(values) = axis else {
        return;
    };
    let mut next = Vec::with_capacity(acc.len() * values.len());
    for cell in acc.iter() {
        for value in values {
            let mut copy = cell.clone();
            assign(&mut copy, value);
            next.push(copy);
        }
    }
    *acc = next;
}

#[derive(Debug)]
pub struct ResolvedRun {
    pub config: RunConfig,
    pub repetitions: usize,
    pub matrix: Option<ConfigOverrides>,
}

pub fn resolve_runs(
    base: Option<&ConfigOverrides>,
    matrix: Option<&MatrixSpec>,
    cli: &ConfigOverrides,
) -> Result<Vec<ResolvedRun>> {
    let base = base.cloned().unwrap_or_default();
    let Some(matrix) = matrix else {
        let mut merged = base;
        merged.apply(cli);
        return Ok(vec![merged.resolve(None)?]);
    };

    matrix.validate()?;
    let cells = matrix.expand(&base, cli);
    if cells.is_empty() {
        return Err(invalid("matrix produced no runs"));
    }

    cells
        .into_iter()
        .map(|cell| {
            let mut merged = base.clone();
            merged.apply(&cell);
            merged.apply(cli);
            let label = (!cell.is_empty()).then_some(cell);
            merged.resolve(label)
        })
        .collect()
}
