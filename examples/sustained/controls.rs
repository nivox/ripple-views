//! Benchmark-only controls. Production constructor/adapter defaults are unchanged.
use async_trait::async_trait;
use ripple_views::*;
use serde::Serialize;
use std::sync::Arc;

pub async fn open_owner(
    checkpointed: bool,
    store: Arc<dyn CoordinationStore>,
    journal: Arc<dyn Journal>,
    configuration: Configuration,
    options: ripple_views::concurrent::ConcurrentOptions,
    policy: SchedulingPolicy,
) -> Result<ripple_views::concurrent::ConcurrentCoordinator> {
    use ripple_views::concurrent::ConcurrentCoordinator;
    if checkpointed {
        ConcurrentCoordinator::open_checkpointed_with_policy(
            store,
            journal,
            configuration,
            options,
            policy,
        )
        .await
    } else {
        ConcurrentCoordinator::open_with_policy(store, journal, configuration, options, policy)
            .await
    }
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Sequence {
    Interleaved,
    Grouped,
    Permuted,
}
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Options {
    pub ready_queue: bool,
    pub checkpointed: bool,
    pub portable_reads: bool,
    pub sequence: Sequence,
    pub seed: u64,
}
fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}
impl Options {
    pub fn from_env() -> Result<Self> {
        let ready_queue = match setting("RIPPLE_LOAD_ADMISSION", "ready").as_str() {
            "ready" => true,
            "direct" => false,
            _ => {
                return Err(Error::Invalid(
                    "RIPPLE_LOAD_ADMISSION must be ready or direct".into(),
                ));
            }
        };
        let checkpointed = match setting("RIPPLE_LOAD_EXECUTION", "ephemeral").as_str() {
            "ephemeral" => false,
            "checkpointed" => true,
            _ => {
                return Err(Error::Invalid(
                    "RIPPLE_LOAD_EXECUTION must be ephemeral or checkpointed".into(),
                ));
            }
        };
        let portable_reads = match setting("RIPPLE_LOAD_READS", "native").as_str() {
            "native" => false,
            "portable" => true,
            _ => {
                return Err(Error::Invalid(
                    "RIPPLE_LOAD_READS must be native or portable".into(),
                ));
            }
        };
        let sequence = match setting("RIPPLE_LOAD_SEQUENCE", "interleaved").as_str() {
            "interleaved" => Sequence::Interleaved,
            "grouped" => Sequence::Grouped,
            "permuted" => Sequence::Permuted,
            _ => {
                return Err(Error::Invalid(
                    "RIPPLE_LOAD_SEQUENCE must be interleaved, grouped or permuted".into(),
                ));
            }
        };
        let seed = setting("RIPPLE_LOAD_SEED", "1")
            .parse()
            .map_err(|_| Error::Invalid("invalid load seed".into()))?;
        let options = Self {
            ready_queue,
            checkpointed,
            portable_reads,
            sequence,
            seed,
        };
        options.validate(1024)?;
        Ok(options)
    }
    pub fn validate(self, products: usize) -> Result<()> {
        if self.checkpointed && self.ready_queue {
            return Err(Error::Invalid(
                "checkpointed execution requires direct admission".into(),
            ));
        }
        if products == 0 || products.checked_mul(3).is_none() {
            return Err(Error::Invalid(
                "positive bounded product keyspace required".into(),
            ));
        }
        Ok(())
    }
    pub fn trace(self, total: usize, products: usize) -> Vec<(usize, usize)> {
        let mut trace: Vec<_> = (0..total)
            .map(|ordinal| (ordinal % 3, ordinal % products))
            .collect();
        match self.sequence {
            Sequence::Interleaved => {}
            Sequence::Grouped => trace.sort_by_key(|(kind, _)| *kind),
            Sequence::Permuted => {
                // Seeded Fisher-Yates using a specified SplitMix64 stream.
                let mut state = self.seed;
                for i in (1..trace.len()).rev() {
                    state = state.wrapping_add(0x9e3779b97f4a7c15);
                    let mut value = state;
                    value = (value ^ (value >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
                    value = (value ^ (value >> 27)).wrapping_mul(0x94d049bb133111eb);
                    value ^= value >> 31;
                    trace.swap(i, (value % (i as u64 + 1)) as usize);
                }
            }
        }
        trace
    }
}

/// Deliberately omit multi_get to exercise the bounded portable trait fallback.
/// The inner store is natively instrumented: every scalar read is counted.
pub struct PortableReads(pub Arc<dyn CoordinationStore>);
#[async_trait]
impl CoordinationStore for PortableReads {
    async fn initialize(&self, c: &Configuration) -> Result<String> {
        self.0.initialize(c).await
    }
    async fn get(&self, e: &EntityRef) -> Result<Option<EntityState>> {
        self.0.get(e).await
    }
    async fn compare_and_set(&self, v: Option<&Version>, s: &EntityState) -> Result<bool> {
        self.0.compare_and_set(v, s).await
    }
    async fn compare_and_set_batch(&self, w: &[CasWrite]) -> Vec<CasOutcome> {
        self.0.compare_and_set_batch(w).await
    }
    async fn delete(&self, e: &EntityRef, v: &Version) -> Result<bool> {
        self.0.delete(e, v).await
    }
    async fn scan(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.0.scan(a, n).await
    }
    async fn scan_pending(&self, a: Option<&str>, n: usize) -> Result<Vec<EntityState>> {
        self.0.scan_pending(a, n).await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sequences_preserve_full_and_partial_trace_multisets() {
        use std::collections::BTreeMap;
        for total in [13, 192, 9000] {
            let n = 64;
            let expected: BTreeMap<_, usize> = (0..total).fold(BTreeMap::new(), |mut counts, o| {
                *counts.entry((o % 3, o % n)).or_default() += 1;
                counts
            });
            for sequence in [Sequence::Interleaved, Sequence::Grouped, Sequence::Permuted] {
                let options = Options {
                    ready_queue: true,
                    checkpointed: false,
                    portable_reads: false,
                    sequence,
                    seed: 123,
                };
                options.validate(n).unwrap();
                let trace = options.trace(total, n);
                assert_eq!(trace, options.trace(total, n));
                let actual = trace
                    .into_iter()
                    .fold(BTreeMap::new(), |mut counts, coordinate| {
                        *counts.entry(coordinate).or_insert(0usize) += 1;
                        counts
                    });
                assert_eq!(actual, expected);
            }
        }
    }
    #[test]
    fn incompatible_controls_are_rejected() {
        let options = Options {
            ready_queue: true,
            checkpointed: true,
            portable_reads: false,
            sequence: Sequence::Interleaved,
            seed: 1,
        };
        assert!(options.validate(1024).is_err());
    }
}
