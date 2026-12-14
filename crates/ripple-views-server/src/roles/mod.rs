//! Four-role internal module architecture (`control_plane`, `ingestor`, `scheduler`, `housekeeper`)
//! plus structured entity diagnostics.

pub mod control_plane;
pub mod diagnostics;
pub mod housekeeper;
pub mod ingestor;
pub mod scheduler;
