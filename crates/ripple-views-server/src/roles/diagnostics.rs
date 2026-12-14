//! Structured `tracing` implementation of `EntityDiagnosticReporter`.

use ripple_views::entities::{EntityDiagnostic, EntityDiagnosticReporter};

/// Logs non-fatal routing and configuration diagnostics via `tracing`.
#[derive(Clone, Copy, Debug, Default)]
pub struct TracingDiagnosticReporter;

impl EntityDiagnosticReporter for TracingDiagnosticReporter {
    fn report(&self, diagnostics: &[EntityDiagnostic]) {
        for diag in diagnostics {
            match diag {
                EntityDiagnostic::ProjectView(err) => {
                    tracing::warn!(role = "entity_manager", error = %err, "project view configuration diagnostic");
                }
                EntityDiagnostic::UnknownRelationshipInResolution {
                    source,
                    relationship_id,
                } => {
                    tracing::warn!(
                        role = "scheduler",
                        project_id = %source.project_id,
                        entity_type = %source.entity_type,
                        entity_id = %source.entity_id,
                        relationship_id = %relationship_id,
                        "unknown relationship encountered during resolution"
                    );
                }
                EntityDiagnostic::UnknownViewInRefreshSettlement { entity } => {
                    tracing::warn!(
                        role = "scheduler",
                        project_id = %entity.project_id,
                        view_id = %entity.view_id,
                        instance_id = %entity.instance_id,
                        incarnation = %entity.incarnation,
                        entity_id = %entity.entity_id,
                        "unknown view encountered during refresh settlement"
                    );
                }
            }
        }
    }
}
