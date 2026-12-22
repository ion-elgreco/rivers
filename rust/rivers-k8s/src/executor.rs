use std::collections::BTreeMap;

use k8s_openapi::api::batch::v1::{Job, JobSpec};
use k8s_openapi::api::core::v1::{
    Container, EnvVar, PodSpec, PodTemplateSpec, ResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, OwnerReference};
use rivers_core::execution::retry::{ENV_STEP_ATTEMPT, ENV_STEP_RETRY_POLICY};

/// Per-step pod template inputs used by [`build_step_job`]. The resulting
/// `Job` runs `rivers execute-step` in a container that inherits resources
/// and env from the parent CodeLocation.
pub struct K8sStepExecutorConfig {
    pub worker_image: String,
    pub namespace: String,
    pub service_account: String,
    pub worker_cpu: String,
    pub worker_memory: String,
    pub module: String,
    /// Where the step pod finds storage. Secrets are read by coordinate (not
    /// by value) so the step Job's `valueFrom.secretKeyRef` references the
    /// same Secret the rest of the rivers pods use — the run pod never holds
    /// the password in memory.
    pub storage_pod_cfg: crate::env::StoragePodConfig,
    pub otel_pod_cfg: crate::env::OtelPodConfig,
    pub config_file_cfg: crate::env::ConfigFilePodConfig,
    pub run_id: String,
    pub run_cr_name: String,
    pub run_cr_uid: String,
    /// Owning CodeLocation identity (UUID), stamped on every step pod as
    /// `RIVERS_CODE_LOCATION_ID` so per-step writes share the executor's scope.
    pub code_location_id: String,
    /// Structured envvars sourced from `CodeLocation.spec.env`. Forwarded
    /// verbatim onto every step pod's container so `valueFrom.secretKeyRef` /
    /// `configMapKeyRef` / `fieldRef` semantics are preserved end-to-end.
    pub extra_env: Vec<EnvVar>,
    /// Git-mode workspace, the tree and the volume it lives on: when set,
    /// each step Job mounts the materialized tree (read-only in shared mode;
    /// built per pod in fallback mode) and runs the venv's `rivers` from the
    /// checkout.
    pub workspace: Option<(
        crate::crd::run::RunSource,
        crate::workspace::WorkspaceVolume,
    )>,
}

impl K8sStepExecutorConfig {
    /// Git mode: step Jobs mount the tree this pod runs, from the
    /// `RIVERS_RUN_SOURCE` and workspace volume env the operator stamped on
    /// it; `worker_image` runs on that tree. Image mode leaves `workspace`
    /// unset.
    pub fn with_detected_workspace(mut self) -> Self {
        self.workspace = crate::env::detect_git_workspace();
        self
    }

    fn workspace_spec(&self) -> Option<crate::workspace::WorkspaceSpec<'_>> {
        self.workspace
            .as_ref()
            .map(|(source, volume)| crate::workspace::WorkspaceSpec {
                source,
                volume,
                extra_env: &self.extra_env,
            })
    }
}

/// Sanitize a string into a valid K8s label value:
/// - lowercased
/// - max 63 characters
/// - only alphanumerics, `-`, `_`, `.` (other chars replaced with `-`)
/// - must start and end with an alphanumeric character
fn sanitize_k8s_label(s: &str) -> String {
    let sanitized: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '-'
            }
        })
        .collect::<String>()
        .to_lowercase();
    let trimmed = sanitized.trim_matches(|c: char| !c.is_ascii_alphanumeric());
    if trimmed.len() > 63 {
        trimmed[..63]
            .trim_end_matches(|c: char| !c.is_ascii_alphanumeric())
            .to_string()
    } else {
        trimmed.to_string()
    }
}

fn short_hash(s: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    s.hash(&mut hasher);
    format!("{:08x}", hasher.finish() as u32)
}

fn step_job_name(run_id: &str, step_name: &str) -> String {
    format!("rivers-step-{run_id}-{}", short_hash(step_name))
}

fn mapped_step_job_name(run_id: &str, step_name: &str, mapping_key: &str) -> String {
    let key = format!("{step_name}/{mapping_key}");
    format!("rivers-step-{run_id}-{}", short_hash(&key))
}

/// Per-attempt knobs for a step Job: retry attempts get a distinct Job name
/// (a finished K8s Job can't be re-run) and possibly escalated resources.
pub struct StepJobOverrides<'a> {
    /// 1-indexed attempt; attempts > 1 append `-r<n>` to the Job name.
    pub attempt: u32,
    /// Replaces the config's worker cpu/memory per set axis; `gpu` adds
    /// `nvidia.com/gpu` to requests and limits.
    pub compute: Option<&'a rivers_core::execution::compute::Compute>,
    /// The policy of the ladder this attempt is on. Stamped on the pod so it
    /// can tell a failure the orchestrator will retry from the final one —
    /// failure hooks fire only on the latter.
    pub retry_policy: Option<&'a rivers_core::execution::retry::RetryPolicy>,
}

impl Default for StepJobOverrides<'_> {
    fn default() -> Self {
        Self {
            attempt: 1,
            compute: None,
            retry_policy: None,
        }
    }
}

/// Job name is `rivers-step-<run_id>-<8-char-hash(step_name)>` to stay
/// within K8s' 63-char resource-name limit. Owned by the parent Run pod via
/// OwnerReference so kube garbage-collects on Run delete.
pub fn build_step_job(config: &K8sStepExecutorConfig, step_name: &str) -> Job {
    let keys = [step_name.to_string()];
    build_step_job_with(config, step_name, &keys, &StepJobOverrides::default())
}

/// `step_keys` become the pod's `--step-key` args — a multi-asset step passes
/// every output so the pod materializes the whole unit, not one selection.
pub fn build_step_job_with(
    config: &K8sStepExecutorConfig,
    step_name: &str,
    step_keys: &[String],
    overrides: &StepJobOverrides,
) -> Job {
    let job_name = attempt_name(step_job_name(&config.run_id, step_name), overrides.attempt);
    build_job_inner(config, &job_name, step_name, step_keys, None, overrides)
}

/// One mapping shard of a fan-out step. Job name hashes
/// `<step_name>/<mapping_key>` so concurrent shards stay distinct while
/// still fitting K8s' name limit.
pub fn build_mapped_step_job(
    config: &K8sStepExecutorConfig,
    step_name: &str,
    mapping_key: &str,
) -> Job {
    build_mapped_step_job_with(config, step_name, mapping_key, &StepJobOverrides::default())
}

pub fn build_mapped_step_job_with(
    config: &K8sStepExecutorConfig,
    step_name: &str,
    mapping_key: &str,
    overrides: &StepJobOverrides,
) -> Job {
    let job_name = attempt_name(
        mapped_step_job_name(&config.run_id, step_name, mapping_key),
        overrides.attempt,
    );
    let keys = [step_name.to_string()];
    build_job_inner(
        config,
        &job_name,
        step_name,
        &keys,
        Some(mapping_key),
        overrides,
    )
}

/// Labels that identify a step attempt's workload, whatever runs it.
pub fn step_labels(
    run_id: &str,
    step_name: &str,
    mapping_key: Option<&str>,
) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::from([
        ("rivers.io/run-id".to_string(), run_id.to_string()),
        ("rivers.io/step".to_string(), sanitize_k8s_label(step_name)),
        ("rivers.io/component".to_string(), "step-worker".to_string()),
    ]);
    if let Some(key) = mapping_key {
        labels.insert("rivers.io/mapping-key".to_string(), sanitize_k8s_label(key));
    }
    labels
}

/// The name of attempt `attempt` of a step: what its Kubernetes Job is called,
/// and the idempotency key of the same attempt on any other backend. Unique
/// per run, step (and mapping key) and attempt, and at most 63 characters.
pub fn step_attempt_name(
    run_id: &str,
    step_name: &str,
    mapping_key: Option<&str>,
    attempt: u32,
) -> String {
    let base = match mapping_key {
        Some(key) => mapped_step_job_name(run_id, step_name, key),
        None => step_job_name(run_id, step_name),
    };
    attempt_name(base, attempt)
}

fn attempt_name(base: String, attempt: u32) -> String {
    if attempt > 1 {
        format!("{base}-r{attempt}")
    } else {
        base
    }
}

/// The pod that runs one attempt of a step: `rivers execute-step` for
/// `step_keys`, with the run's storage, tracing and config wiring. Everything
/// about the attempt that is not specific to a Kubernetes Job lives here.
pub fn build_step_pod_spec(
    config: &K8sStepExecutorConfig,
    step_keys: &[String],
    mapping_key: Option<&str>,
    overrides: &StepJobOverrides,
) -> PodSpec {
    let mut args = vec![
        "execute-step".to_string(),
        config.module.clone(),
        "--run-id".to_string(),
        config.run_id.clone(),
    ];
    for key in step_keys {
        args.extend(["--step-key".to_string(), key.clone()]);
    }
    if let Some(key) = mapping_key {
        args.extend(["--mapping-key".to_string(), key.to_string()]);
    }

    let graft = crate::workspace::PodGraft::from(
        config
            .workspace_spec()
            .as_ref()
            .map(crate::workspace::consumer_pod_pieces),
    );

    PodSpec {
        service_account_name: Some(config.service_account.clone()),
        restart_policy: Some("Never".to_string()),
        security_context: graft.security_context,
        init_containers: graft.init_containers,
        volumes: config.config_file_cfg.with_volume(graft.volumes),
        containers: vec![Container {
            name: "step".to_string(),
            image: Some(config.worker_image.clone()),
            image_pull_policy: Some("IfNotPresent".to_string()),
            command: Some(graft.command),
            working_dir: graft.working_dir,
            volume_mounts: config.config_file_cfg.with_mount(graft.volume_mounts),
            args: Some(args),
            resources: Some({
                let cpu = overrides
                    .compute
                    .and_then(|c| c.cpu.clone())
                    .unwrap_or_else(|| config.worker_cpu.clone());
                let memory = overrides
                    .compute
                    .and_then(|c| c.memory.clone())
                    .unwrap_or_else(|| config.worker_memory.clone());
                let mut quantities = BTreeMap::from([
                    ("cpu".to_string(), Quantity(cpu)),
                    ("memory".to_string(), Quantity(memory)),
                ]);
                if let Some(gpu) = overrides.compute.and_then(|c| c.gpu.clone()) {
                    quantities.insert("nvidia.com/gpu".to_string(), Quantity(gpu));
                }
                ResourceRequirements {
                    requests: Some(quantities.clone()),
                    limits: Some(quantities),
                    ..Default::default()
                }
            }),
            env: Some({
                let mut env = vec![
                    EnvVar {
                        name: "RIVERS_STEP_POD".to_string(),
                        value: Some("1".to_string()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: ENV_STEP_ATTEMPT.to_string(),
                        value: Some(overrides.attempt.to_string()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: "RIVERS_RUN_ID".to_string(),
                        value: Some(config.run_id.clone()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: "RIVERS_CODE_LOCATION_IMAGE".to_string(),
                        value: Some(config.worker_image.clone()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: "RIVERS_CODE_LOCATION_ID".to_string(),
                        value: Some(config.code_location_id.clone()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: "RIVERS_NAMESPACE".to_string(),
                        value: Some(config.namespace.clone()),
                        ..Default::default()
                    },
                    // Step Jobs run in the Run's namespace, which
                    // is its CodeLocation's.
                    EnvVar {
                        name: crate::env::ENV_CODE_LOCATION_NAMESPACE.to_string(),
                        value: Some(config.namespace.clone()),
                        ..Default::default()
                    },
                    EnvVar {
                        name: "RIVERS_MODULE".to_string(),
                        value: Some(config.module.clone()),
                        ..Default::default()
                    },
                ];
                if let Some(policy) = overrides.retry_policy {
                    env.push(EnvVar {
                        name: ENV_STEP_RETRY_POLICY.to_string(),
                        value: Some(
                            serde_json::to_string(policy)
                                .expect("a retry policy serializes to JSON"),
                        ),
                        ..Default::default()
                    });
                }
                env.extend(crate::env::build_storage_pod_env(&config.storage_pod_cfg));
                env.extend(graft.env);
                env.extend(crate::env::build_otel_pod_env(&config.otel_pod_cfg));
                env.extend(crate::env::build_config_file_env(&config.config_file_cfg));
                crate::env::merge_env(env, config.extra_env.iter().cloned())
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn build_job_inner(
    config: &K8sStepExecutorConfig,
    job_name: &str,
    step_name: &str,
    step_keys: &[String],
    mapping_key: Option<&str>,
    overrides: &StepJobOverrides,
) -> Job {
    let labels = step_labels(&config.run_id, step_name, mapping_key);

    Job {
        metadata: ObjectMeta {
            name: Some(job_name.to_string()),
            namespace: Some(config.namespace.clone()),
            labels: Some(labels),
            owner_references: Some(vec![OwnerReference {
                api_version: "rivers.io/v1alpha1".to_string(),
                kind: "Run".to_string(),
                name: config.run_cr_name.clone(),
                uid: config.run_cr_uid.clone(),
                controller: Some(false),
                block_owner_deletion: Some(true),
            }]),
            ..Default::default()
        },
        spec: Some(JobSpec {
            backoff_limit: Some(0),
            ttl_seconds_after_finished: Some(600),
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(BTreeMap::from([
                        ("rivers.io/run-id".to_string(), config.run_id.clone()),
                        ("rivers.io/step".to_string(), sanitize_k8s_label(step_name)),
                        ("rivers.io/component".to_string(), "step-worker".to_string()),
                    ])),
                    ..Default::default()
                }),
                spec: Some(build_step_pod_spec(
                    config,
                    step_keys,
                    mapping_key,
                    overrides,
                )),
            },
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> K8sStepExecutorConfig {
        K8sStepExecutorConfig {
            worker_image: "registry.example.com/my-repo:latest".to_string(),
            namespace: "rivers-test".to_string(),
            service_account: "rivers-step-worker".to_string(),
            worker_cpu: "1".to_string(),
            worker_memory: "2Gi".to_string(),
            module: "my_project.definitions".to_string(),
            storage_pod_cfg: crate::env::StoragePodConfig::Surreal(crate::env::SurrealPodConfig {
                endpoint: "ws://surrealdb:8000".to_string(),
                ..Default::default()
            }),
            otel_pod_cfg: crate::env::OtelPodConfig::default(),
            config_file_cfg: crate::env::ConfigFilePodConfig::default(),
            run_id: "abc-123".to_string(),
            run_cr_name: "rivers-run-abc-123".to_string(),
            run_cr_uid: "uid-456".to_string(),
            code_location_id: "demo-id".to_string(),
            extra_env: vec![],
            workspace: None,
        }
    }

    fn git_workspace(
        volume: crate::workspace::WorkspaceVolume,
    ) -> (
        crate::crd::run::RunSource,
        crate::workspace::WorkspaceVolume,
    ) {
        let source: crate::crd::run::RunSource = serde_json::from_value(serde_json::json!({
            "git": {
                "url": "https://forge.example/acme/pipelines.git",
                "commit": "9f3c1ab8d2e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8",
                "ref": "refs/heads/main",
                "path": "analytics",
                "secretName": "git-creds",
            },
            "dependencies": { "mode": "uvSync" },
            "runtimeImage": "ghcr.io/rt@sha256:1a2b3c4dffff",
        }))
        .unwrap();
        (source, volume)
    }

    #[test]
    fn git_step_job_shared_mounts_readonly_without_init() {
        let mut config = test_config();
        config.workspace = Some(git_workspace(
            crate::workspace::WorkspaceVolume::SharedPvc {
                claim_name: "analytics-workspace".to_string(),
            },
        ));
        let pieces = crate::workspace::consumer_pod_pieces(&config.workspace_spec().unwrap());
        let job = build_step_job(&config, "parse_document");
        let pod = job.spec.unwrap().template.spec.unwrap();

        assert!(pod.init_containers.is_none(), "shared consumers never sync");
        let vols = serde_json::to_value(pod.volumes.as_ref().unwrap()).unwrap();
        assert!(
            !vols.to_string().contains("git-credentials"),
            "no creds on consumers: {vols}"
        );
        let c = &pod.containers[0];
        assert_eq!(c.command.as_ref(), Some(&pieces.main_command));
        assert_eq!(c.working_dir.as_ref(), Some(&pieces.main_working_dir));
        let env = c.env.as_ref().unwrap();
        assert!(pieces.main_env.iter().all(|v| env.contains(v)), "{env:?}");
        let mounts = serde_json::to_value(c.volume_mounts.as_ref().unwrap()).unwrap();
        assert_eq!(
            mounts,
            serde_json::json!([{
                "name": "workspace",
                "mountPath": "/workspace",
                "subPath": "9f3c1ab8d2e4-1a2b3c4d-f2180cfa",
                "readOnly": true,
            }])
        );
    }

    #[test]
    fn git_step_job_fallback_builds_its_own_tree() {
        let mut config = test_config();
        config.workspace = Some(git_workspace(crate::workspace::WorkspaceVolume::EmptyDir {
            size_limit: None,
        }));
        let pieces = crate::workspace::consumer_pod_pieces(&config.workspace_spec().unwrap());
        let job = build_step_job(&config, "parse_document");
        let pod = job.spec.unwrap().template.spec.unwrap();

        let inits = pod.init_containers.as_ref().unwrap();
        assert_eq!(inits.len(), 1);
        assert_eq!(inits[0].name, "workspace");
        let vols = serde_json::to_value(pod.volumes.as_ref().unwrap()).unwrap();
        assert!(vols.to_string().contains("git-credentials"), "{vols}");
        let c = &pod.containers[0];
        assert_eq!(c.command.as_ref(), Some(&pieces.main_command));
        assert_eq!(c.working_dir.as_ref(), Some(&pieces.main_working_dir));
        let env = c.env.as_ref().unwrap();
        assert!(pieces.main_env.iter().all(|v| env.contains(v)), "{env:?}");
    }

    #[test]
    fn git_step_job_sets_the_runtime_fs_group() {
        for (shape, volume, secret_modes) in [
            (
                "shared",
                crate::workspace::WorkspaceVolume::SharedPvc {
                    claim_name: "analytics-workspace".to_string(),
                },
                vec![],
            ),
            (
                "fallback",
                crate::workspace::WorkspaceVolume::EmptyDir { size_limit: None },
                vec![Some(0o440)],
            ),
        ] {
            let mut config = test_config();
            config.workspace = Some(git_workspace(volume));
            let job = build_step_job(&config, "parse_document");
            let pod = job.spec.unwrap().template.spec.unwrap();

            assert_eq!(
                serde_json::to_value(&pod.security_context).unwrap(),
                serde_json::json!({ "fsGroup": 65532, "fsGroupChangePolicy": "OnRootMismatch" }),
                "{shape}"
            );
            let modes: Vec<_> = pod
                .volumes
                .unwrap()
                .into_iter()
                .filter(|v| v.name == "git-credentials")
                .map(|v| v.secret.unwrap().default_mode)
                .collect();
            assert_eq!(modes, secret_modes, "{shape}");
        }
    }

    #[test]
    fn image_mode_step_job_is_untouched_by_workspace_wiring() {
        let job = build_step_job(&test_config(), "parse_document");
        let pod = job.spec.unwrap().template.spec.unwrap();
        assert!(pod.security_context.is_none());
        assert!(pod.init_containers.is_none());
        assert!(pod.volumes.is_none());
        let c = &pod.containers[0];
        assert_eq!(c.command.as_ref().unwrap(), &vec!["rivers".to_string()]);
        assert!(c.working_dir.is_none());
        assert!(c.volume_mounts.is_none());
    }

    #[test]
    fn retry_attempt_gets_suffixed_name_and_escalated_resources() {
        let config = test_config();
        let base = build_step_job(&config, "big_join");
        let base_name = base.metadata.name.as_deref().unwrap().to_string();

        let compute = rivers_core::execution::compute::Compute {
            cpu: None,
            memory: Some("16Gi".to_string()),
            gpu: None,
        };
        let retry = build_step_job_with(
            &config,
            "big_join",
            &["big_join".to_string()],
            &StepJobOverrides {
                attempt: 3,
                compute: Some(&compute),
                retry_policy: None,
            },
        );
        assert_eq!(
            retry.metadata.name.as_deref().unwrap(),
            format!("{base_name}-r3")
        );
        assert_eq!(
            env_val(&get_env(&retry), "RIVERS_STEP_ATTEMPT"),
            Some("3".to_string())
        );

        let container = &retry
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0];
        let resources = container.resources.as_ref().unwrap();
        let requests = resources.requests.as_ref().unwrap();
        let limits = resources.limits.as_ref().unwrap();
        // memory overridden, cpu inherited from config
        assert_eq!(requests["memory"].0, "16Gi");
        assert_eq!(requests["cpu"].0, "1");
        assert_eq!(limits["memory"].0, "16Gi");
        assert!(!requests.contains_key("nvidia.com/gpu"));
    }

    #[test]
    fn step_pod_is_told_the_retry_policy_of_its_ladder() {
        use rivers_core::execution::retry::{FailureReason, RetryOn, RetryPolicy, StepLadder};

        let config = test_config();
        let policy = RetryPolicy {
            max_retries: 2,
            backoff: None,
            retry_on: RetryOn::Transient,
            escalate: None,
        };
        let job = build_step_job_with(
            &config,
            "big_join",
            &["big_join".to_string()],
            &StepJobOverrides {
                attempt: 2,
                retry_policy: Some(&policy),
                ..Default::default()
            },
        );
        let env = get_env(&job);

        // The pod rebuilds the orchestrator's ladder from these two values.
        let ladder = StepLadder::from_values(
            env_val(&env, ENV_STEP_ATTEMPT).as_deref(),
            env_val(&env, ENV_STEP_RETRY_POLICY).as_deref(),
        );
        assert_eq!(
            ladder,
            StepLadder {
                attempt: 2,
                policy: Some(policy),
                hooks_by_orchestrator: false,
            }
        );
        assert!(ladder.will_retry(FailureReason::OutOfMemory, &[]));
        assert!(!ladder.will_retry(FailureReason::Error, &[]));
    }

    #[test]
    fn step_job_runs_the_shared_step_pod_spec() {
        let config = test_config();
        let job = build_step_job(&config, "big_join");
        let pod = build_step_pod_spec(
            &config,
            &["big_join".to_string()],
            None,
            &StepJobOverrides::default(),
        );
        assert_eq!(job.spec.unwrap().template.spec.unwrap(), pod);
    }

    #[test]
    fn step_pod_without_a_policy_gets_no_policy_variable() {
        let job = build_step_job(&test_config(), "big_join");
        assert_eq!(env_val(&get_env(&job), ENV_STEP_RETRY_POLICY), None);
    }

    #[test]
    fn multi_output_step_passes_every_step_key() {
        let keys = ["mr_x".to_string(), "mr_y".to_string()];
        let job = build_step_job_with(&test_config(), "mr_x", &keys, &StepJobOverrides::default());
        let args = job
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .args
            .as_ref()
            .unwrap()
            .clone();
        let step_keys: Vec<_> = args
            .windows(2)
            .filter(|w| w[0] == "--step-key")
            .map(|w| w[1].clone())
            .collect();
        assert_eq!(step_keys, ["mr_x", "mr_y"]);
    }

    #[test]
    fn gpu_axis_adds_extended_resource() {
        let compute = rivers_core::execution::compute::Compute {
            cpu: None,
            memory: None,
            gpu: Some("1".to_string()),
        };
        let job = build_step_job_with(
            &test_config(),
            "gpu_step",
            &["gpu_step".to_string()],
            &StepJobOverrides {
                attempt: 1,
                compute: Some(&compute),
                retry_policy: None,
            },
        );
        let container = &job
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0];
        let requests = container
            .resources
            .as_ref()
            .unwrap()
            .requests
            .as_ref()
            .unwrap();
        assert_eq!(requests["nvidia.com/gpu"].0, "1");
        // unset axes fall back to config
        assert_eq!(requests["memory"].0, "2Gi");
    }

    #[test]
    fn build_step_job_basic() {
        let job = build_step_job(&test_config(), "parse_document");

        let meta = &job.metadata;
        let name = meta.name.as_deref().unwrap();
        assert!(name.starts_with("rivers-step-abc-123-"));
        assert!(name.len() <= 63);
        assert_eq!(meta.namespace.as_deref(), Some("rivers-test"));

        let labels = meta.labels.as_ref().unwrap();
        assert_eq!(labels["rivers.io/run-id"], "abc-123");
        assert_eq!(labels["rivers.io/step"], "parse_document");
        assert_eq!(labels["rivers.io/component"], "step-worker");
        assert!(!labels.contains_key("rivers.io/mapping-key"));

        let owner_refs = meta.owner_references.as_ref().unwrap();
        assert_eq!(owner_refs.len(), 1);
        assert_eq!(owner_refs[0].kind, "Run");
        assert_eq!(owner_refs[0].name, "rivers-run-abc-123");
        assert_eq!(owner_refs[0].uid, "uid-456");
        assert!(!owner_refs[0].controller.unwrap());

        let spec = job.spec.as_ref().unwrap();
        assert_eq!(spec.backoff_limit, Some(0));
        assert_eq!(spec.ttl_seconds_after_finished, Some(600));

        let pod_spec = spec.template.spec.as_ref().unwrap();
        assert_eq!(pod_spec.restart_policy.as_deref(), Some("Never"));
        assert_eq!(
            pod_spec.service_account_name.as_deref(),
            Some("rivers-step-worker")
        );

        let container = &pod_spec.containers[0];
        assert_eq!(container.name, "step");
        assert_eq!(
            container.image.as_deref(),
            Some("registry.example.com/my-repo:latest")
        );

        let args = container.args.as_ref().unwrap();
        assert!(args.contains(&"execute-step".to_string()));
        assert!(args.contains(&"my_project.definitions".to_string()));
        assert!(args.contains(&"--run-id".to_string()));
        assert!(args.contains(&"abc-123".to_string()));
        assert!(args.contains(&"--step-key".to_string()));
        assert!(args.contains(&"parse_document".to_string()));
        assert!(!args.contains(&"--surreal-endpoint".to_string()));
        assert!(!args.contains(&"--partition-key".to_string()));

        let resources = container.resources.as_ref().unwrap();
        let requests = resources.requests.as_ref().unwrap();
        assert_eq!(requests["cpu"].0, "1");
        assert_eq!(requests["memory"].0, "2Gi");
    }

    #[test]
    fn build_mapped_step_job_includes_mapping_key() {
        let job = build_mapped_step_job(&test_config(), "process_chunk", "doc_3");

        let meta = &job.metadata;
        let name = meta.name.as_deref().unwrap();
        assert!(name.starts_with("rivers-step-abc-123-"));
        assert!(name.len() <= 63);

        let labels = meta.labels.as_ref().unwrap();
        assert_eq!(labels["rivers.io/mapping-key"], "doc_3");

        let args = job
            .spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .args
            .as_ref()
            .unwrap();
        assert!(args.contains(&"--mapping-key".to_string()));
        assert!(args.contains(&"doc_3".to_string()));
    }

    #[test]
    fn job_names_are_always_within_k8s_limit() {
        let name = step_job_name("run-id", "a_very_long_step_name_that_exceeds_the_k8s_limit");
        assert!(name.len() <= 63);
    }

    #[test]
    fn different_steps_produce_different_job_names() {
        let a = step_job_name("run-id", "step_a");
        let b = step_job_name("run-id", "step_b");
        assert_ne!(a, b);
    }

    #[test]
    fn different_mapping_keys_produce_different_job_names() {
        let a = mapped_step_job_name("run-id", "step", "key_1");
        let b = mapped_step_job_name("run-id", "step", "key_2");
        assert_ne!(a, b);
    }

    #[test]
    fn sanitize_replaces_invalid_chars() {
        assert_eq!(sanitize_k8s_label("my_step/task"), "my_step-task");
        assert_eq!(sanitize_k8s_label("Step.Name"), "step.name");
    }

    #[test]
    fn sanitize_trims_non_alphanumeric_edges() {
        assert_eq!(sanitize_k8s_label("-leading"), "leading");
        assert_eq!(sanitize_k8s_label("trailing-"), "trailing");
        assert_eq!(sanitize_k8s_label("__wrapped__"), "wrapped");
    }

    #[test]
    fn sanitize_truncates_to_63_chars() {
        let long = "a".repeat(100);
        let result = sanitize_k8s_label(&long);
        assert!(result.len() <= 63);
        assert!(result.chars().last().unwrap().is_ascii_alphanumeric());
    }

    #[test]
    fn step_pod_reads_the_storage_url_from_the_secret_of_its_run() {
        let config = K8sStepExecutorConfig {
            storage_pod_cfg: crate::env::StoragePodConfig::UrlSecret(
                crate::env::StorageUrlSecretRef {
                    name: "rivers-postgresql".to_string(),
                    key: "url".to_string(),
                },
            ),
            ..test_config()
        };
        let job = build_step_job(&config, "my_step");
        let env = job.spec.unwrap().template.spec.unwrap().containers[0]
            .env
            .clone()
            .unwrap();
        assert_eq!(
            crate::env::env_secret_ref(&env, crate::env::ENV_STORAGE_URL),
            Some(("rivers-postgresql".to_string(), "url".to_string()))
        );
        assert!(
            env.iter()
                .all(|e| e.name != crate::env::ENV_SURREAL_ENDPOINT),
            "{env:?}"
        );
    }

    #[test]
    fn owner_reference_not_controller() {
        let job = build_step_job(&test_config(), "step_a");
        let owner_ref = &job.metadata.owner_references.as_ref().unwrap()[0];
        assert!(!owner_ref.controller.unwrap());
        assert!(owner_ref.block_owner_deletion.unwrap());
    }

    fn get_env(job: &Job) -> Vec<(String, String)> {
        job.spec
            .as_ref()
            .unwrap()
            .template
            .spec
            .as_ref()
            .unwrap()
            .containers[0]
            .env
            .as_ref()
            .unwrap()
            .iter()
            .map(|e| (e.name.clone(), e.value.clone().unwrap_or_default()))
            .collect()
    }

    fn env_val(env: &[(String, String)], key: &str) -> Option<String> {
        env.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone())
    }

    #[test]
    fn step_pod_env_vars() {
        let job = build_step_job(&test_config(), "my_step");
        let env = get_env(&job);

        assert_eq!(env_val(&env, "RIVERS_STEP_POD"), Some("1".to_string()));
        assert_eq!(env_val(&env, "RIVERS_STEP_ATTEMPT"), Some("1".to_string()));
        assert_eq!(env_val(&env, "RIVERS_RUN_ID"), Some("abc-123".to_string()));
        assert_eq!(
            env_val(&env, "RIVERS_SURREAL_ENDPOINT"),
            Some("ws://surrealdb:8000".to_string())
        );
        assert_eq!(
            env_val(&env, "RIVERS_CODE_LOCATION_IMAGE"),
            Some("registry.example.com/my-repo:latest".to_string())
        );
        assert_eq!(
            env_val(&env, "RIVERS_CODE_LOCATION_ID"),
            Some("demo-id".to_string())
        );
        assert_eq!(
            env_val(&env, "RIVERS_NAMESPACE"),
            Some("rivers-test".to_string())
        );
        assert_eq!(
            env_val(&env, "RIVERS_CODE_LOCATION_NAMESPACE"),
            Some("rivers-test".to_string())
        );
        assert_eq!(
            env_val(&env, "RIVERS_MODULE"),
            Some("my_project.definitions".to_string())
        );
        assert_eq!(
            env_val(&env, crate::env::ENV_CODE_LOCATION_GRPC_ENDPOINT),
            None
        );
    }

    #[test]
    fn extra_env_forwarded_to_step_pod() {
        let mut config = test_config();
        config.extra_env = vec![
            EnvVar {
                name: "AWS_ACCESS_KEY_ID".to_string(),
                value: Some("mykey".to_string()),
                ..Default::default()
            },
            EnvVar {
                name: "RIVERS_S3_BUCKET".to_string(),
                value: Some("mybucket".to_string()),
                ..Default::default()
            },
        ];
        let job = build_step_job(&config, "step");
        let env = get_env(&job);

        assert_eq!(
            env_val(&env, "AWS_ACCESS_KEY_ID"),
            Some("mykey".to_string())
        );
        assert_eq!(
            env_val(&env, "RIVERS_S3_BUCKET"),
            Some("mybucket".to_string())
        );
    }

    #[test]
    fn otel_env_forwarded_to_step_pod() {
        let mut config = test_config();
        config.otel_pod_cfg = crate::env::OtelPodConfig {
            endpoint: "https://otlp.example.com:4317".to_string(),
            headers_secret_name: "otel-headers".to_string(),
            headers_secret_key: "headers".to_string(),
        };
        let job = build_step_job(&config, "step");
        let env = get_env(&job);

        assert_eq!(
            env_val(&env, "OTEL_EXPORTER_OTLP_ENDPOINT"),
            Some("https://otlp.example.com:4317".to_string())
        );
        assert_eq!(
            env_val(&env, "RIVERS_OTEL_ENDPOINT"),
            Some("https://otlp.example.com:4317".to_string())
        );
        let envs = job.spec.unwrap().template.spec.unwrap().containers[0]
            .env
            .clone()
            .unwrap();
        assert_eq!(
            crate::env::env_secret_ref(&envs, "OTEL_EXPORTER_OTLP_HEADERS"),
            Some(("otel-headers".to_string(), "headers".to_string()))
        );
        let headers = envs
            .iter()
            .find(|e| e.name == "OTEL_EXPORTER_OTLP_HEADERS")
            .unwrap();
        assert!(headers.value.is_none());
    }

    #[test]
    fn extra_env_replaces_same_named_otel_env() {
        let mut config = test_config();
        config.otel_pod_cfg = crate::env::OtelPodConfig {
            endpoint: "https://otlp.example.com:4317".to_string(),
            ..Default::default()
        };
        config.extra_env = vec![EnvVar {
            name: "OTEL_EXPORTER_OTLP_ENDPOINT".to_string(),
            value: Some("http://team-collector:4317".to_string()),
            ..Default::default()
        }];
        let job = build_step_job(&config, "step");
        let envs = job.spec.unwrap().template.spec.unwrap().containers[0]
            .env
            .clone()
            .unwrap();

        let endpoints: Vec<_> = envs
            .iter()
            .filter(|e| e.name == "OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|e| e.value.as_deref())
            .collect();
        assert_eq!(endpoints, vec![Some("http://team-collector:4317")]);
    }

    fn config_file_step_pod(mut config: K8sStepExecutorConfig) -> serde_json::Value {
        config.config_file_cfg = crate::env::ConfigFilePodConfig {
            config_map: "rivers-config".to_string(),
            checksum: "abc123".to_string(),
        };
        let pod = build_step_job(&config, "step")
            .spec
            .unwrap()
            .template
            .spec
            .unwrap();
        serde_json::to_value(pod).unwrap()
    }

    fn names(items: &serde_json::Value) -> Vec<&str> {
        items
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect()
    }

    #[test]
    fn step_job_mounts_the_chart_config_file() {
        let pod = config_file_step_pod(test_config());
        let container = &pod["containers"][0];

        assert_eq!(
            pod["volumes"],
            serde_json::json!([{ "name": "rivers-config", "configMap": { "name": "rivers-config" } }])
        );
        assert_eq!(
            container["volumeMounts"],
            serde_json::json!([{ "name": "rivers-config", "mountPath": "/etc/rivers/config", "readOnly": true }])
        );
        assert!(container["env"].as_array().unwrap().contains(
            &serde_json::json!({ "name": "RIVERS_CONFIG", "value": "/etc/rivers/config/rivers.toml" })
        ));
    }

    #[test]
    fn git_step_job_keeps_the_workspace_next_to_the_config_file() {
        let mut config = test_config();
        config.workspace = Some(git_workspace(
            crate::workspace::WorkspaceVolume::SharedPvc {
                claim_name: "analytics-workspace".to_string(),
            },
        ));
        let pod = config_file_step_pod(config);

        let volumes = names(&pod["volumes"]);
        let mounts = names(&pod["containers"][0]["volumeMounts"]);
        assert!(
            volumes.len() > 1 && volumes.ends_with(&["rivers-config"]),
            "{volumes:?}"
        );
        assert!(
            mounts.len() > 1 && mounts.ends_with(&["rivers-config"]),
            "{mounts:?}"
        );
    }

    #[test]
    fn extra_env_replaces_the_chart_config_file() {
        let mut config = test_config();
        config.extra_env = vec![EnvVar {
            name: "RIVERS_CONFIG".to_string(),
            value: Some("/app/rivers.toml".to_string()),
            ..Default::default()
        }];
        let pod = config_file_step_pod(config);

        let values: Vec<_> = pod["containers"][0]["env"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| e["name"] == "RIVERS_CONFIG")
            .map(|e| e["value"].as_str().unwrap())
            .collect();
        assert_eq!(values, ["/app/rivers.toml"]);
    }

    #[test]
    fn extra_env_preserves_secret_key_ref() {
        use k8s_openapi::api::core::v1::{EnvVarSource, SecretKeySelector};

        let mut config = test_config();
        config.extra_env = vec![EnvVar {
            name: "AWS_ACCESS_KEY_ID".to_string(),
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: "aws-creds".to_string(),
                    key: "access-key".to_string(),
                    optional: None,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }];

        let job = build_step_job(&config, "step");
        let envs = job.spec.unwrap().template.spec.unwrap().containers[0]
            .env
            .clone()
            .unwrap();
        let secret_var = envs.iter().find(|e| e.name == "AWS_ACCESS_KEY_ID").unwrap();
        assert_eq!(
            crate::env::env_secret_ref(&envs, "AWS_ACCESS_KEY_ID"),
            Some(("aws-creds".to_string(), "access-key".to_string()))
        );
        assert!(secret_var.value.is_none());
    }

    #[test]
    fn pod_template_labels_match_job_labels() {
        let job = build_step_job(&test_config(), "my_step");
        let job_labels = job.metadata.labels.as_ref().unwrap();
        let pod_labels = job
            .spec
            .as_ref()
            .unwrap()
            .template
            .metadata
            .as_ref()
            .unwrap()
            .labels
            .as_ref()
            .unwrap();

        assert_eq!(
            pod_labels["rivers.io/run-id"],
            job_labels["rivers.io/run-id"]
        );
        assert_eq!(pod_labels["rivers.io/step"], job_labels["rivers.io/step"]);
        assert_eq!(
            pod_labels["rivers.io/component"],
            job_labels["rivers.io/component"]
        );
    }

    #[test]
    fn short_hash_is_deterministic() {
        assert_eq!(short_hash("hello"), short_hash("hello"));
        assert_ne!(short_hash("hello"), short_hash("world"));
    }

    #[test]
    fn sanitize_empty_string() {
        assert_eq!(sanitize_k8s_label(""), "");
    }

    /// The step pod reads the key from the run record.
    #[test]
    fn step_job_has_no_partition_key_argument() {
        let config = test_config();
        let job = build_step_job(&config, "raw_users");
        let args = job.spec.unwrap().template.spec.unwrap().containers[0]
            .args
            .as_ref()
            .unwrap()
            .clone();
        assert!(!args.contains(&"--partition-key".to_string()));
    }
}
