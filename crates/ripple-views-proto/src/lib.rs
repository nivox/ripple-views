//! Generated Protobuf and gRPC (`tonic`/`prost`) wire types for Ripple Views workers.

pub mod ripple {
    #[allow(clippy::all)]
    pub mod v1 {
        tonic::include_proto!("ripple.v1");
    }
}

#[cfg(test)]
mod tests {
    use super::ripple::v1::*;
    use prost::Message;

    fn round_trip<T: Message + Default + PartialEq + std::fmt::Debug>(msg: &T) {
        let encoded = msg.encode_to_vec();
        let decoded = T::decode(encoded.as_slice()).expect("decode prost message");
        assert_eq!(&decoded, msg);
    }

    #[test]
    fn demand_resolve_messages_round_trip() {
        let entity = EntityRef {
            project_id: "shop".into(),
            entity_type: "Price".into(),
            entity_id: "p-1".into(),
        };
        round_trip(&ResolveWorkerMessage {
            payload: Some(resolve_worker_message::Payload::Configure(
                ResolveConfigure {
                    relationship_ids: vec!["product_prices".into()],
                    project_ids: vec!["shop".into()],
                    max_batch_size: 32,
                },
            )),
        });
        round_trip(&ResolveWorkerMessage {
            payload: Some(resolve_worker_message::Payload::Pull(PullWork {
                request_id: "req-1".into(),
                wait_timeout_ms: 5_000,
            })),
        });
        round_trip(&ResolveWorkerMessage {
            payload: Some(resolve_worker_message::Payload::ApplyTargets(
                ApplyResolutionTargets {
                    lease_id: "lease-1".into(),
                    request_id: "req-2".into(),
                    pages: vec![ResolutionTargetPage {
                        source_entity_id: "p-1".into(),
                        target_entity_ids: vec!["prod-1".into(), "prod-2".into()],
                    }],
                },
            )),
        });
        round_trip(&ResolveWorkerMessage {
            payload: Some(resolve_worker_message::Payload::Settle(SettleResolution {
                lease_id: "lease-1".into(),
                completions: vec![ResolutionCompletion {
                    entity: Some(entity.clone()),
                    covered_through_ms: 1_734_115_200_000,
                }],
                failures: vec![ResolutionFailure {
                    entity: Some(entity.clone()),
                    last_error: Some("upstream timeout".into()),
                }],
            })),
        });
        round_trip(&ResolveWorkerMessage {
            payload: Some(resolve_worker_message::Payload::Heartbeat(
                StreamHeartbeat {
                    lease_id: "lease-1".into(),
                },
            )),
        });

        round_trip(&ResolveServerMessage {
            payload: Some(resolve_server_message::Payload::Assigned(ResolveAssigned {
                request_id: "req-1".into(),
                batch: Some(ResolutionBatchAssignment {
                    lease_id: "lease-1".into(),
                    project_id: "shop".into(),
                    relationship_id: "product_prices".into(),
                    lease_timeout_ms: 30_000,
                    items: vec![ResolutionWorkItem {
                        entity: Some(entity.clone()),
                        captured_generation: "gen-1".into(),
                        continuations: vec![ContinuationBounds {
                            continuation: Some(ImpactContinuation {
                                view_id: "ProductView".into(),
                                view_dependency_id: "price_dep".into(),
                            }),
                            bounds: Some(Bounds {
                                earliest_ms: 100,
                                latest_ms: 200,
                            }),
                        }],
                        metadata: Some(Metadata {
                            keys: vec![MetadataKeyEntries {
                                key: "region".into(),
                                entries: vec![MetadataEntry {
                                    timestamp_ms: 100,
                                    value_json: "\"eu\"".into(),
                                }],
                            }],
                        }),
                        consecutive_failures: 1,
                    }],
                }),
            })),
        });
        round_trip(&ResolveServerMessage {
            payload: Some(resolve_server_message::Payload::TargetsApplied(
                TargetsApplied {
                    lease_id: "lease-1".into(),
                    request_id: "req-2".into(),
                },
            )),
        });
        round_trip(&ResolveServerMessage {
            payload: Some(resolve_server_message::Payload::Settled(ResolveSettled {
                lease_id: "lease-1".into(),
                completions: vec![ResolutionItemOutcome {
                    entity: Some(entity.clone()),
                    status: ResolutionSettleStatus::Settled as i32,
                    remaining_pending_since_ms: None,
                }],
                failures: vec![ResolutionFailureOutcome {
                    entity: Some(entity),
                    status: FailureRecordStatus::Recorded as i32,
                    consecutive_failures: Some(2),
                    retry_after_ms: Some(1_734_115_260_000),
                }],
            })),
        });
        round_trip(&ResolveServerMessage {
            payload: Some(resolve_server_message::Payload::Drain(StreamDrain {
                reason: "shutdown".into(),
                grace_period_ms: 5_000,
            })),
        });
        round_trip(&ResolveServerMessage {
            payload: Some(resolve_server_message::Payload::Error(StreamError {
                lease_id: "lease-1".into(),
                request_id: Some("req-2".into()),
                code: "INVALID_ARGUMENT".into(),
                message: "unknown source".into(),
            })),
        });
    }

    #[test]
    fn demand_refresh_messages_round_trip() {
        let view_entity = ViewEntityRef {
            project_id: "shop".into(),
            view_id: "ProductView".into(),
            instance_id: "main".into(),
            incarnation: "inc-1".into(),
            entity_id: "prod-1".into(),
        };
        round_trip(&RefreshWorkerMessage {
            payload: Some(refresh_worker_message::Payload::Configure(
                RefreshConfigure {
                    view_ids: vec!["ProductView".into()],
                    project_ids: vec![],
                    max_batch_size: 64,
                },
            )),
        });
        round_trip(&RefreshWorkerMessage {
            payload: Some(refresh_worker_message::Payload::Settle(SettleRefresh {
                lease_id: "lease-2".into(),
                completions: vec![RefreshCompletion {
                    entity: Some(view_entity.clone()),
                    covered_through_ms: 500,
                }],
                failures: vec![RefreshFailure {
                    entity: Some(view_entity.clone()),
                    last_error: Some("dest error".into()),
                }],
            })),
        });
        round_trip(&RefreshServerMessage {
            payload: Some(refresh_server_message::Payload::Assigned(RefreshAssigned {
                request_id: "req-3".into(),
                batch: Some(RefreshBatchAssignment {
                    lease_id: "lease-2".into(),
                    project_id: "shop".into(),
                    view_id: "ProductView".into(),
                    instance_id: "main".into(),
                    incarnation: "inc-1".into(),
                    destination: "es-1/prod_v1".into(),
                    lease_timeout_ms: 30_000,
                    items: vec![RefreshWorkItem {
                        entity: Some(view_entity.clone()),
                        captured_generation: "gen-2".into(),
                        demand: Some(RefreshDemand {
                            bounds: Some(Bounds {
                                earliest_ms: 100,
                                latest_ms: 150,
                            }),
                            eligible_at_ms: 250,
                            metadata: None,
                        }),
                        coverage: Some(ViewCoverage {
                            covered_through_ms: 90,
                        }),
                        consecutive_failures: 0,
                    }],
                }),
            })),
        });
        round_trip(&RefreshServerMessage {
            payload: Some(refresh_server_message::Payload::Settled(RefreshSettled {
                lease_id: "lease-2".into(),
                completions: vec![RefreshItemOutcome {
                    entity: Some(view_entity.clone()),
                    status: RefreshSettleStatus::PartiallyCovered as i32,
                    eligible_at_ms: Some(300),
                    remaining_pending_since_ms: Some(200),
                }],
                failures: vec![RefreshFailureOutcome {
                    entity: Some(view_entity),
                    status: FailureRecordStatus::Recorded as i32,
                    consecutive_failures: Some(1),
                    retry_after_ms: Some(400),
                }],
            })),
        });
    }

    #[test]
    fn lifecycle_messages_round_trip() {
        let token = LifecycleLeaseToken {
            key: Some(LifecycleTaskKey {
                kind: ExternalLifecycleTaskKind::Initialize as i32,
                project_id: "shop".into(),
                view_id: "ProductView".into(),
                instance_id: "main".into(),
                incarnation: "inc-1".into(),
            }),
            worker_id: "w-1".into(),
            run_id: 1,
            attempt: 1,
            lease_id: "lease-lc-1".into(),
        };
        round_trip(&AcquireLifecycleRequest {
            worker_id: "w-1".into(),
            project_ids: vec!["shop".into()],
            view_ids: vec!["ProductView".into()],
            allow_initialize: true,
            allow_backfill: true,
            allow_reclaim: false,
            wait_timeout_ms: Some(5_000),
        });
        round_trip(&LifecycleClaimResponse {
            claim: Some(LifecycleClaim {
                token: Some(token.clone()),
                task: Some(LifecycleTask {
                    task: Some(lifecycle_task::Task::Initialize(
                        InitializeViewIncarnationTask {
                            project_id: "shop".into(),
                            view_id: "ProductView".into(),
                            instance_id: "main".into(),
                            incarnation: "inc-1".into(),
                        },
                    )),
                }),
                lease_expires_at_ms: 1_734_115_260_000,
                consecutive_failures: 0,
                checkpoint_json: Some("{\"destination\":\"dest-1\"}".into()),
            }),
        });
        round_trip(&HeartbeatLifecycleRequest {
            token: Some(token.clone()),
            checkpoint_json: Some("{\"cursor\":\"p-2\"}".into()),
        });
        round_trip(&HeartbeatLifecycleResponse {
            cancel_requested: true,
            lease_expires_at_ms: 1_734_115_300_000,
        });
        round_trip(&CompleteLifecycleRequest {
            token: Some(token.clone()),
            output_json: Some("{\"destination\":\"dest-1\"}".into()),
        });
        round_trip(&FailLifecycleRequest {
            token: Some(token.clone()),
            last_error: Some("disk full".into()),
            checkpoint_json: None,
        });
        round_trip(&AbandonLifecycleRequest { token: Some(token) });
    }
}
