use super::{Layout, Mode, Result, RunConfig, invalid};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, str::FromStr};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ModeKind {
    Point,
    Bulk,
    Batched,
    #[serde(alias = "batched_read")]
    BatchedRead,
    #[serde(alias = "batched_write")]
    BatchedWrite,
}

impl FromStr for ModeKind {
    type Err = Box<dyn std::error::Error + Send + Sync>;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "point" => Ok(Self::Point),
            "bulk" => Ok(Self::Bulk),
            "batched" => Ok(Self::Batched),
            "batched-read" => Ok(Self::BatchedRead),
            "batched-write" => Ok(Self::BatchedWrite),
            _ => Err(invalid(format!("unknown mode {value}"))),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigOverrides {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layout: Option<Layout>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<ModeKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub callers: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_concurrency: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_many_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_many_size: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_items: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_capacity: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_attempts: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub force_conflicts: Option<bool>,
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
            && self.mode.is_none()
            && self.callers.is_none()
            && self.read_concurrency.is_none()
            && self.bulk_size.is_none()
            && self.write_many_size.is_none()
            && self.read_many_size.is_none()
            && self.batch_items.is_none()
            && self.queue_capacity.is_none()
            && self.max_attempts.is_none()
            && self.force_conflicts.is_none()
            && self.trace_writes.is_none()
            && self.db_dir.is_none()
            && self.repetitions.is_none()
    }

    pub fn apply(&mut self, other: &Self) {
        if let Some(layout) = other.layout {
            self.layout = Some(layout);
        }
        if let Some(mode) = other.mode {
            self.mode = Some(mode);
        }
        if let Some(callers) = other.callers {
            self.callers = Some(callers);
        }
        if let Some(read_concurrency) = other.read_concurrency {
            self.read_concurrency = Some(read_concurrency);
        }
        if let Some(bulk_size) = other.bulk_size {
            self.bulk_size = Some(bulk_size);
        }
        if let Some(write_many_size) = other.write_many_size {
            self.write_many_size = Some(write_many_size);
        }
        if let Some(read_many_size) = other.read_many_size {
            self.read_many_size = Some(read_many_size);
        }
        if let Some(batch_items) = other.batch_items {
            self.batch_items = Some(batch_items);
        }
        if let Some(queue_capacity) = other.queue_capacity {
            self.queue_capacity = Some(queue_capacity);
        }
        if let Some(max_attempts) = other.max_attempts {
            self.max_attempts = Some(max_attempts);
        }
        if let Some(force_conflicts) = other.force_conflicts {
            self.force_conflicts = Some(force_conflicts);
        }
        if let Some(trace_writes) = other.trace_writes {
            self.trace_writes = Some(trace_writes);
        }
        if let Some(db_dir) = &other.db_dir {
            self.db_dir = Some(db_dir.clone());
        }
        if let Some(repetitions) = other.repetitions {
            self.repetitions = Some(repetitions);
        }
    }

    pub fn matches(&self, pattern: &Self) -> bool {
        pattern.layout.is_none_or(|v| self.layout == Some(v))
            && pattern.mode.is_none_or(|v| self.mode == Some(v))
            && pattern.callers.is_none_or(|v| self.callers == Some(v))
            && pattern
                .read_concurrency
                .is_none_or(|v| self.read_concurrency == Some(v))
            && pattern.bulk_size.is_none_or(|v| self.bulk_size == Some(v))
            && pattern
                .write_many_size
                .is_none_or(|v| self.write_many_size == Some(v))
            && pattern
                .read_many_size
                .is_none_or(|v| self.read_many_size == Some(v))
            && pattern
                .batch_items
                .is_none_or(|v| self.batch_items == Some(v))
            && pattern
                .queue_capacity
                .is_none_or(|v| self.queue_capacity == Some(v))
            && pattern
                .max_attempts
                .is_none_or(|v| self.max_attempts == Some(v))
            && pattern
                .force_conflicts
                .is_none_or(|v| self.force_conflicts == Some(v))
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
        let mode_kind = self.mode.unwrap_or(ModeKind::Point);
        let bulk_size = self.bulk_size.unwrap_or(32);
        let queue_capacity = self.queue_capacity.unwrap_or(64);
        let max_items = self.batch_items.unwrap_or(256);
        let repetitions = self.repetitions.unwrap_or(1);
        if repetitions == 0 {
            return Err(invalid("repetitions must be positive"));
        }

        let mode = match mode_kind {
            ModeKind::Point => Mode::Point,
            ModeKind::Bulk => Mode::Bulk { size: bulk_size },
            ModeKind::Batched | ModeKind::BatchedRead | ModeKind::BatchedWrite => Mode::Batched {
                reads: mode_kind != ModeKind::BatchedWrite,
                writes: mode_kind != ModeKind::BatchedRead,
                queue_capacity,
                max_items,
            },
        };

        let config = RunConfig {
            layout: self.layout.unwrap_or(defaults.layout),
            mode,
            write_many_size: self.write_many_size,
            read_many_size: self.read_many_size,
            callers: self.callers.unwrap_or(defaults.callers),
            read_concurrency: self.read_concurrency,
            max_attempts: self.max_attempts.unwrap_or(defaults.max_attempts),
            force_conflicts: self.force_conflicts.unwrap_or(defaults.force_conflicts),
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
    pub mode: Option<Vec<ModeKind>>,
    pub callers: Option<Vec<usize>>,
    pub read_concurrency: Option<Vec<usize>>,
    pub bulk_size: Option<Vec<usize>>,
    pub write_many_size: Option<Vec<usize>>,
    pub read_many_size: Option<Vec<usize>>,
    pub batch_items: Option<Vec<usize>>,
    pub queue_capacity: Option<Vec<usize>>,
    pub max_attempts: Option<Vec<usize>>,
    pub force_conflicts: Option<Vec<bool>>,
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
            || self.mode.is_some()
            || self.callers.is_some()
            || self.read_concurrency.is_some()
            || self.bulk_size.is_some()
            || self.write_many_size.is_some()
            || self.read_many_size.is_some()
            || self.batch_items.is_some()
            || self.queue_capacity.is_some()
            || self.max_attempts.is_some()
            || self.force_conflicts.is_some()
            || self.trace_writes.is_some()
            || self.db_dir.is_some()
            || self.repetitions.is_some()
    }

    fn validate(&self) -> Result<()> {
        let empty_axis = [
            self.layout.as_ref().is_some_and(Vec::is_empty),
            self.mode.as_ref().is_some_and(Vec::is_empty),
            self.callers.as_ref().is_some_and(Vec::is_empty),
            self.read_concurrency.as_ref().is_some_and(Vec::is_empty),
            self.bulk_size.as_ref().is_some_and(Vec::is_empty),
            self.write_many_size.as_ref().is_some_and(Vec::is_empty),
            self.read_many_size.as_ref().is_some_and(Vec::is_empty),
            self.batch_items.as_ref().is_some_and(Vec::is_empty),
            self.queue_capacity.as_ref().is_some_and(Vec::is_empty),
            self.max_attempts.as_ref().is_some_and(Vec::is_empty),
            self.force_conflicts.as_ref().is_some_and(Vec::is_empty),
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
            expand_axis(&mut acc, &self.mode, cli.mode.is_some(), |c, v| {
                c.mode = Some(*v)
            });
            expand_axis(&mut acc, &self.callers, cli.callers.is_some(), |c, v| {
                c.callers = Some(*v)
            });
            expand_axis(
                &mut acc,
                &self.read_concurrency,
                cli.read_concurrency.is_some(),
                |c, v| c.read_concurrency = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.bulk_size,
                cli.bulk_size.is_some(),
                |c, v| c.bulk_size = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.write_many_size,
                cli.write_many_size.is_some(),
                |c, v| c.write_many_size = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.read_many_size,
                cli.read_many_size.is_some(),
                |c, v| c.read_many_size = Some(*v),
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
                &self.max_attempts,
                cli.max_attempts.is_some(),
                |c, v| c.max_attempts = Some(*v),
            );
            expand_axis(
                &mut acc,
                &self.force_conflicts,
                cli.force_conflicts.is_some(),
                |c, v| c.force_conflicts = Some(*v),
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
