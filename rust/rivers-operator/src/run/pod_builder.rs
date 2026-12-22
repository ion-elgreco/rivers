use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{Container, EnvVar, Pod, PodSpec, ResourceRequirements};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, OwnerReference};
use kube_client::ResourceExt;
use rivers_k8s::crd::code_location::CodeLocationSpec;
use rivers_k8s::crd::run::Run;
use rivers_k8s::workspace::{self, PodGraft, WorkspacePodPieces, WorkspaceSpec};

use crate::codelocation::WorkspaceConfig;

/// Consumer-side workspace pieces for a git-mode run, or `None` for image
/// mode. Derived from the Run's stamped `spec.source`, its CodeLocation's spec
/// and the chart config; the same spec shape the step-Job builder rebuilds
/// in-pod from `RIVERS_RUN_SOURCE`. `spec.image` runs on that tree.
fn run_workspace_pieces(
    run: &Run,
    workspace_cfg: &WorkspaceConfig,
    cl_spec: &CodeLocationSpec,
) -> Option<WorkspacePodPieces> {
    let source = run.spec.source.as_ref()?;
    let volume = workspace_cfg.volume(&run.spec.code_location_ref.name, cl_spec);
    Some(workspace::consumer_pod_pieces(&WorkspaceSpec {
        source,
        volume: &volume,
        extra_env: &cl_spec.env,
    }))
}

/// `resume = true` flips the `rivers execute` invocation to resume mode
/// (skip already-completed steps); `cl_spec` is the owning CodeLocation's
/// spec: its `env` is forwarded onto the pod so `secretKeyRef` /
/// `configMapKeyRef` / `fieldRef` semantics are preserved, and in git mode
/// it sizes the workspace.
/// `storage_pod_cfg` carries the SurrealDB scope + auth-secret coordinates
/// stamped on every rivers pod — sourced from the operator's own env, so the
/// auth-secret coordinates the run pod re-emits onto step pods stay
/// consistent with the operator's view. The pod is owned by the Run CR so
/// kube garbage-collects it on Run delete.
pub fn build_executor_pod(
    run: &Run,
    pod_name: &str,
    run_id: &str,
    resume: bool,
    cl_spec: &CodeLocationSpec,
    storage_pod_cfg: &rivers_k8s::env::StoragePodConfig,
    otel_pod_cfg: &rivers_k8s::env::OtelPodConfig,
    config_file_cfg: &rivers_k8s::env::ConfigFilePodConfig,
    workspace_cfg: &WorkspaceConfig,
) -> Pod {
    let spec = &run.spec;
    let run_uid = run.metadata.uid.as_deref().unwrap_or_default();
    let run_name = run.name_any();
    let graft = PodGraft::from(run_workspace_pieces(run, workspace_cfg, cl_spec));

    Pod {
        metadata: ObjectMeta {
            name: Some(pod_name.to_string()),
            namespace: run.namespace(),
            labels: Some(BTreeMap::from([
                ("rivers.io/run-id".to_string(), run_id.to_string()),
                ("rivers.io/component".to_string(), "executor".to_string()),
                (
                    "app.kubernetes.io/managed-by".to_string(),
                    "rivers-operator".to_string(),
                ),
            ])),
            owner_references: Some(vec![OwnerReference {
                api_version: "rivers.io/v1alpha1".to_string(),
                kind: "Run".to_string(),
                name: run_name.clone(),
                uid: run_uid.to_string(),
                controller: Some(true),
                block_owner_deletion: Some(true),
            }]),
            ..Default::default()
        },
        spec: Some(PodSpec {
            service_account_name: Some(spec.service_account_name.clone()),
            restart_policy: Some("Never".to_string()),
            security_context: graft.security_context,
            init_containers: graft.init_containers,
            volumes: rivers_armada::config::with_ca_volume(
                config_file_cfg.with_volume(graft.volumes),
            ),
            containers: vec![Container {
                name: "executor".to_string(),
                image: Some(spec.image.clone()),
                image_pull_policy: Some("IfNotPresent".to_string()),
                command: Some(graft.command),
                working_dir: graft.working_dir,
                volume_mounts: rivers_armada::config::with_ca_mount(
                    config_file_cfg.with_mount(graft.volume_mounts),
                ),
                args: Some(build_execute_args(spec, run_id, resume, storage_pod_cfg)),
                resources: Some(ResourceRequirements {
                    requests: Some(BTreeMap::from([
                        ("cpu".to_string(), Quantity(spec.run_resources.cpu.clone())),
                        (
                            "memory".to_string(),
                            Quantity(spec.run_resources.memory.clone()),
                        ),
                    ])),
                    limits: Some(BTreeMap::from([
                        ("cpu".to_string(), Quantity(spec.run_resources.cpu.clone())),
                        (
                            "memory".to_string(),
                            Quantity(spec.run_resources.memory.clone()),
                        ),
                    ])),
                    ..Default::default()
                }),
                env: Some({
                    let mut env = vec![
                        EnvVar {
                            name: "RIVERS_CODE_LOCATION_IMAGE".to_string(),
                            value: Some(spec.image.clone()),
                            ..Default::default()
                        },
                        EnvVar {
                            name: "RIVERS_CODE_LOCATION_ID".to_string(),
                            value: Some(spec.code_location_ref.identity.clone()),
                            ..Default::default()
                        },
                        EnvVar {
                            name: rivers_k8s::env::ENV_CODE_LOCATION_NAME.to_string(),
                            value: Some(spec.code_location_ref.name.clone()),
                            ..Default::default()
                        },
                        // Admission rejects cross-namespace Runs, so the
                        // Run's namespace is its CodeLocation's.
                        EnvVar {
                            name: rivers_k8s::env::ENV_CODE_LOCATION_NAMESPACE.to_string(),
                            value: Some(run.namespace().unwrap_or_default()),
                            ..Default::default()
                        },
                        EnvVar {
                            name: "RIVERS_NAMESPACE".to_string(),
                            value: Some(run.namespace().unwrap_or_default()),
                            ..Default::default()
                        },
                        EnvVar {
                            name: "RIVERS_RUN_ID".to_string(),
                            value: Some(run_id.to_string()),
                            ..Default::default()
                        },
                        EnvVar {
                            name: "RIVERS_MODULE".to_string(),
                            value: Some(spec.module.clone()),
                            ..Default::default()
                        },
                        EnvVar {
                            name: "RIVERS_RUN_CR_NAME".to_string(),
                            value: Some(run_name.clone()),
                            ..Default::default()
                        },
                        EnvVar {
                            name: "RIVERS_RUN_CR_UID".to_string(),
                            value: Some(run_uid.to_string()),
                            ..Default::default()
                        },
                    ];
                    env.extend(rivers_k8s::env::build_storage_pod_env(storage_pod_cfg));
                    env.extend(graft.env);
                    env.extend(rivers_k8s::env::build_otel_pod_env(otel_pod_cfg));
                    env.extend(rivers_k8s::env::build_config_file_env(config_file_cfg));
                    env.extend(rivers_armada::config::connection_pod_env(&|name| {
                        std::env::var(name).ok()
                    }));
                    rivers_k8s::env::merge_env(env, cl_spec.env.iter().cloned())
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn build_execute_args(
    spec: &rivers_k8s::crd::run::RunSpec,
    run_id: &str,
    resume: bool,
    storage_pod_cfg: &rivers_k8s::env::StoragePodConfig,
) -> Vec<String> {
    let mut args = vec![
        "execute".to_string(),
        spec.module.clone(),
        "--run-id".to_string(),
        run_id.to_string(),
    ];
    // A storage URL reaches the pod as `RIVERS_STORAGE_URL` from its Secret,
    // never as an argument: it can hold a password.
    if let rivers_k8s::env::StoragePodConfig::Surreal(surreal) = storage_pod_cfg {
        args.extend(["--surreal-endpoint".to_string(), surreal.endpoint.clone()]);
    }

    args.extend(["--target".to_string(), spec.target.clone()]);

    if let Some(ref job) = spec.job_name {
        args.extend(["--job".to_string(), job.clone()]);
    }

    if let Some(ref pk) = spec.partition_key {
        args.extend(["--partition-key".to_string(), pk.clone()]);
    }

    if resume {
        args.push("--resume".to_string());
    }

    args
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run::test_helpers::{emptydir_limits, git_code_location};
    use rivers_k8s::crd::run::{CodeLocationRef, Executor, ResourceSpec, RunSpec};

    fn test_run() -> Run {
        let spec = RunSpec {
            job_name: None,
            action: None,
            code_location_ref: CodeLocationRef {
                name: "demo".to_string(),
                identity: "demo-id".to_string(),
            },
            image: "registry.example.com/my-repo:latest".to_string(),
            module: "my_project.definitions".to_string(),
            target: "my_job".to_string(),
            executor: Executor::Kubernetes,
            parameters: None,
            partition_key: None,
            run_id: Some("test-run-id".to_string()),
            timeout_seconds: None,
            max_restarts: 3,
            cancel_grace_period_seconds: 300,
            source: None,
            run_resources: ResourceSpec {
                cpu: "500m".to_string(),
                memory: "512Mi".to_string(),
            },
            worker_resources: ResourceSpec {
                cpu: "1".to_string(),
                memory: "2Gi".to_string(),
            },
            max_concurrent_steps: 10,
            service_account_name: "rivers-executor".to_string(),
        };

        Run::new("test-run", spec)
    }

    fn build(run: &Run, pod_name: &str, run_id: &str, resume: bool, cl_env: &[EnvVar]) -> Pod {
        build_executor_pod(
            run,
            pod_name,
            run_id,
            resume,
            &CodeLocationSpec {
                env: cl_env.to_vec(),
                ..Default::default()
            },
            &rivers_k8s::env::StoragePodConfig::default(),
            &rivers_k8s::env::OtelPodConfig::default(),
            &Default::default(),
            &WorkspaceConfig::default(),
        )
    }

    const RUNTIME: &str = "ghcr.io/acme/rivers-runtime@sha256:\
                           1a2b3c4d1a2b3c4d1a2b3c4d1a2b3c4d1a2b3c4d1a2b3c4d1a2b3c4d1a2b3c4d";
    const COMMIT: &str = "9f3c1ab8d2e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8";

    fn git_run() -> Run {
        let mut run = test_run();
        run.spec.source = Some(
            serde_json::from_value(serde_json::json!({
                "git": {
                    "url": "https://forge.example/acme/pipelines.git",
                    "commit": COMMIT,
                    "ref": "refs/heads/main",
                    "path": "analytics",
                },
                "dependencies": { "mode": "uvSync" },
                "runtimeImage": RUNTIME,
            }))
            .unwrap(),
        );
        run
    }

    #[test]
    fn git_run_executor_pod_runs_its_image_on_the_tree_its_runtime_image_built() {
        // RunBackendConfig.kubernetes(image=...) in a git CodeLocation: the
        // run carries the code-location pod's source and another image.
        let image = format!("ghcr.io/acme/gpu-worker@sha256:{}", "ffee0011".repeat(8));
        let mut run = git_run();
        run.spec.image = image.clone();

        for (shared_enabled, init_images) in
            [(true, vec![]), (false, vec![Some(RUNTIME.to_string())])]
        {
            let pod = build_executor_pod(
                &run,
                "p",
                "run-123",
                false,
                &CodeLocationSpec::default(),
                &rivers_k8s::env::StoragePodConfig::default(),
                &rivers_k8s::env::OtelPodConfig::default(),
                &Default::default(),
                &WorkspaceConfig {
                    shared_enabled,
                    ..Default::default()
                },
            );
            let pod_spec = pod.spec.unwrap();
            let c = &pod_spec.containers[0];

            assert_eq!(c.image.as_deref(), Some(image.as_str()));
            let sub_paths: Vec<_> = c
                .volume_mounts
                .iter()
                .flatten()
                .map(|m| m.sub_path.clone())
                .collect();
            assert_eq!(
                sub_paths,
                vec![Some(run.spec.source.as_ref().unwrap().workspace_key())],
                "shared_enabled={shared_enabled}"
            );
            let inits: Vec<_> = pod_spec
                .init_containers
                .iter()
                .flatten()
                .map(|c| c.image.clone())
                .collect();
            assert_eq!(inits, init_images, "shared_enabled={shared_enabled}");
            // …and hands the same tree to its step Jobs.
            let hop = c
                .env
                .iter()
                .flatten()
                .find(|e| e.name == rivers_k8s::env::ENV_RUN_SOURCE)
                .and_then(|e| e.value.as_deref())
                .map(|json| serde_json::from_str::<serde_json::Value>(json).unwrap());
            assert_eq!(
                hop.map(|source| source["runtimeImage"].clone()),
                Some(serde_json::json!(RUNTIME)),
                "shared_enabled={shared_enabled}"
            );
        }
    }

    #[test]
    fn git_run_executor_pod_mounts_shared_tree_and_stamps_the_hop() {
        let run = git_run();
        let shared = WorkspaceConfig {
            shared_enabled: true,
            ..Default::default()
        };
        let pod = build_executor_pod(
            &run,
            "p",
            "run-123",
            false,
            &CodeLocationSpec::default(),
            &rivers_k8s::env::StoragePodConfig::default(),
            &rivers_k8s::env::OtelPodConfig::default(),
            &Default::default(),
            &shared,
        );
        let pieces = run_workspace_pieces(&run, &shared, &CodeLocationSpec::default()).unwrap();
        let pod_spec = pod.spec.unwrap();
        assert!(pod_spec.init_containers.is_none(), "shared consumer");
        let c = &pod_spec.containers[0];
        assert_eq!(c.command.as_ref(), Some(&pieces.main_command));
        assert_eq!(c.working_dir.as_ref(), Some(&pieces.main_working_dir));
        let all_env = c.env.as_ref().unwrap();
        assert!(
            pieces.main_env.iter().all(|v| all_env.contains(v)),
            "{all_env:?}"
        );

        let env: std::collections::HashMap<&str, &str> = all_env
            .iter()
            .map(|e| (e.name.as_str(), e.value.as_deref().unwrap_or("")))
            .collect();
        // The hop: the in-pod step-job builder rebuilds the workspace from
        // these two.
        assert_eq!(env["RIVERS_WORKSPACE_PVC"], "demo-workspace");
        let hop: rivers_k8s::crd::run::RunSource =
            serde_json::from_str(env["RIVERS_RUN_SOURCE"]).unwrap();
        assert_eq!(hop, run.spec.source.clone().unwrap());

        let mounts = serde_json::to_value(c.volume_mounts.as_ref().unwrap()).unwrap();
        assert!(mounts.to_string().contains("\"readOnly\":true"), "{mounts}");
    }

    #[test]
    fn git_run_fallback_carries_init_container_and_emptydir_limit() {
        let run = git_run();
        let pod = build_executor_pod(
            &run,
            "p",
            "run-123",
            false,
            &CodeLocationSpec::default(),
            &rivers_k8s::env::StoragePodConfig::default(),
            &rivers_k8s::env::OtelPodConfig::default(),
            &Default::default(),
            &WorkspaceConfig::default(), // shared_enabled: false
        );
        let pod_spec = pod.spec.unwrap();
        assert_eq!(pod_spec.init_containers.as_ref().unwrap().len(), 1);
        let env: std::collections::HashMap<&str, &str> = pod_spec.containers[0]
            .env
            .as_ref()
            .unwrap()
            .iter()
            .map(|e| (e.name.as_str(), e.value.as_deref().unwrap_or("")))
            .collect();
        assert!(!env.contains_key("RIVERS_WORKSPACE_PVC"));
        assert_eq!(env["RIVERS_WORKSPACE_EMPTYDIR_LIMIT"], "2Gi");
    }

    #[test]
    fn git_run_fallback_caps_the_workspace_at_the_code_locations_size() {
        for (workspace_size, limit) in [(Some("10Gi"), "10Gi"), (None, "2Gi")] {
            let pod = build_executor_pod(
                &git_run(),
                "p",
                "run-123",
                false,
                &git_code_location(workspace_size).spec,
                &rivers_k8s::env::StoragePodConfig::default(),
                &rivers_k8s::env::OtelPodConfig::default(),
                &Default::default(),
                &WorkspaceConfig::default(), // fallback, sizeLimit 2Gi
            );

            assert_eq!(
                emptydir_limits(&pod),
                (Some(limit.to_string()), Some(limit.to_string())),
                "workspaceSize {workspace_size:?}"
            );
        }
    }

    #[test]
    fn git_run_shared_mode_ignores_the_workspace_size() {
        let pod = build_executor_pod(
            &git_run(),
            "p",
            "run-123",
            false,
            &git_code_location(Some("10Gi")).spec,
            &rivers_k8s::env::StoragePodConfig::default(),
            &rivers_k8s::env::OtelPodConfig::default(),
            &Default::default(),
            &WorkspaceConfig {
                shared_enabled: true,
                ..Default::default()
            },
        );

        assert_eq!(
            serde_json::to_value(&pod.spec.as_ref().unwrap().volumes).unwrap(),
            serde_json::json!([{ "name": "workspace", "persistentVolumeClaim": {
                "claimName": "demo-workspace", "readOnly": true } }])
        );
        assert_eq!(emptydir_limits(&pod), (None, None));
    }

    #[test]
    fn git_run_executor_pod_sets_the_runtime_fs_group() {
        let mut run = git_run();
        run.spec.source.as_mut().unwrap().git.secret_name = Some("git-creds".to_string());
        for (shared_enabled, secret_modes) in [(true, vec![]), (false, vec![Some(0o440)])] {
            let pod = build_executor_pod(
                &run,
                "p",
                "run-123",
                false,
                &CodeLocationSpec::default(),
                &rivers_k8s::env::StoragePodConfig::default(),
                &rivers_k8s::env::OtelPodConfig::default(),
                &Default::default(),
                &WorkspaceConfig {
                    shared_enabled,
                    ..Default::default()
                },
            );
            let pod_spec = pod.spec.unwrap();

            assert_eq!(
                serde_json::to_value(&pod_spec.security_context).unwrap(),
                serde_json::json!({ "fsGroup": 65532, "fsGroupChangePolicy": "OnRootMismatch" }),
                "shared_enabled={shared_enabled}"
            );
            let modes: Vec<_> = pod_spec
                .volumes
                .unwrap()
                .into_iter()
                .filter(|v| v.name == "git-credentials")
                .map(|v| v.secret.unwrap().default_mode)
                .collect();
            assert_eq!(modes, secret_modes, "shared_enabled={shared_enabled}");
        }
    }

    /// What a main container runs, from where, and its `PYTHONPATH` entries.
    fn launch(c: &Container) -> (Option<&[String]>, Option<&str>, Vec<Option<&str>>) {
        let pythonpath = c
            .env
            .iter()
            .flatten()
            .filter(|e| e.name == "PYTHONPATH")
            .map(|e| e.value.as_deref())
            .collect();
        (c.command.as_deref(), c.working_dir.as_deref(), pythonpath)
    }

    #[test]
    fn code_location_run_and_step_pods_start_the_tree_alike() {
        use crate::codelocation::resources::build_deployment;
        use rivers_k8s::executor::{K8sStepExecutorConfig, build_step_job};

        let run = git_run();
        let source = run.spec.source.clone().unwrap();
        let user_pythonpath = EnvVar {
            name: "PYTHONPATH".to_string(),
            value: Some("/opt/team-libs".to_string()),
            ..Default::default()
        };
        for (shared_enabled, user_env) in [
            (true, vec![]),
            (false, vec![]),
            (true, vec![user_pythonpath.clone()]),
            (false, vec![user_pythonpath]),
        ] {
            let shape = format!("shared_enabled={shared_enabled}, spec.env={user_env:?}");
            let workspace_cfg = WorkspaceConfig {
                shared_enabled,
                ..Default::default()
            };
            let mut cl = git_code_location(None);
            cl.spec.git.as_mut().unwrap().path = source.git.path.clone();
            cl.spec.env = user_env.clone();
            let volume = workspace_cfg.volume(&cl.name_any(), &cl.spec);
            let tree = || WorkspaceSpec {
                source: &source,
                volume: &volume,
                extra_env: &cl.spec.env,
            };

            // The code-location pod that built the tree the run is stamped with.
            let cl_pod = build_deployment(
                &cl,
                &source.runtime_image,
                "rivers-code-location",
                &Default::default(),
                &Default::default(),
                &Default::default(),
                Some(workspace::builder_pod_pieces(
                    &tree(),
                    &workspace_cfg.prune(&cl.name_any()),
                )),
            )
            .spec
            .template
            .spec
            .unwrap();
            let run_pod = build_executor_pod(
                &run,
                "p",
                "run-123",
                false,
                &cl.spec,
                &Default::default(),
                &Default::default(),
                &Default::default(),
                &workspace_cfg,
            )
            .spec
            .unwrap();
            // What the run pod's Kubernetes executor builds from its env.
            let step_pod = build_step_job(
                &K8sStepExecutorConfig {
                    worker_image: run.spec.image.clone(),
                    namespace: "default".to_string(),
                    service_account: "rivers-step-worker".to_string(),
                    worker_cpu: "1".to_string(),
                    worker_memory: "2Gi".to_string(),
                    module: run.spec.module.clone(),
                    storage_pod_cfg: Default::default(),
                    otel_pod_cfg: Default::default(),
                    config_file_cfg: Default::default(),
                    run_id: "run-123".to_string(),
                    run_cr_name: run.name_any(),
                    run_cr_uid: String::new(),
                    code_location_id: run.spec.code_location_ref.identity.clone(),
                    extra_env: cl.spec.env.clone(),
                    workspace: Some((source.clone(), volume.clone())),
                },
                "train",
            )
            .spec
            .unwrap()
            .template
            .spec
            .unwrap();

            let cl_launch = launch(&cl_pod.containers[0]);
            assert_eq!(
                launch(&run_pod.containers[0]),
                cl_launch,
                "run pod, {shape}"
            );
            assert_eq!(
                launch(&step_pod.containers[0]),
                cl_launch,
                "step pod, {shape}"
            );
            // The project directory, unless spec.env sets its own.
            let pythonpath = user_env.first().map_or(cl_launch.1, |e| e.value.as_deref());
            assert_eq!(cl_launch.2, vec![pythonpath], "{shape}");
        }
    }

    #[test]
    fn image_mode_executor_pod_untouched_by_workspace_wiring() {
        let run = test_run();
        let pod = build(&run, "p", "run-123", false, &[]);
        let pod_spec = pod.spec.unwrap();
        assert!(pod_spec.security_context.is_none());
        assert!(pod_spec.init_containers.is_none());
        assert!(pod_spec.volumes.is_none());
        let c = &pod_spec.containers[0];
        assert_eq!(c.command.as_ref().unwrap(), &vec!["rivers".to_string()]);
        assert!(c.working_dir.is_none());
        assert!(
            !c.env
                .as_ref()
                .unwrap()
                .iter()
                .any(|e| e.name == "RIVERS_RUN_SOURCE")
        );
    }

    fn env_secret_ref(env: &[EnvVar], name: &str) -> Option<(String, String)> {
        env.iter()
            .find(|e| e.name == name)
            .and_then(|e| e.value_from.as_ref())
            .and_then(|src| src.secret_key_ref.as_ref())
            .map(|sk| (sk.name.clone(), sk.key.clone()))
    }

    #[test]
    fn otel_settings_are_stamped_on_the_run_pod() {
        let run = test_run();
        let pod = build_executor_pod(
            &run,
            "test-pod",
            "run-123",
            false,
            &CodeLocationSpec::default(),
            &rivers_k8s::env::StoragePodConfig::default(),
            &rivers_k8s::env::OtelPodConfig {
                endpoint: "https://otlp.example.com:4317".to_string(),
                headers_secret_name: "otel-headers".to_string(),
                headers_secret_key: "headers".to_string(),
            },
            &Default::default(),
            &WorkspaceConfig::default(),
        );
        let envs = pod.spec.unwrap().containers[0].env.clone().unwrap();

        let endpoint = envs
            .iter()
            .find(|e| e.name == "OTEL_EXPORTER_OTLP_ENDPOINT")
            .unwrap();
        assert_eq!(
            endpoint.value.as_deref(),
            Some("https://otlp.example.com:4317")
        );

        assert_eq!(
            env_secret_ref(&envs, "OTEL_EXPORTER_OTLP_HEADERS"),
            Some(("otel-headers".to_string(), "headers".to_string()))
        );
        let headers = envs
            .iter()
            .find(|e| e.name == "OTEL_EXPORTER_OTLP_HEADERS")
            .unwrap();
        assert!(headers.value.is_none());

        // Coordinates the run pod re-emits on step pods.
        let coord = envs
            .iter()
            .find(|e| e.name == "RIVERS_OTEL_HEADERS_SECRET_NAME")
            .unwrap();
        assert_eq!(coord.value.as_deref(), Some("otel-headers"));
        let endpoint_coord = envs
            .iter()
            .find(|e| e.name == "RIVERS_OTEL_ENDPOINT")
            .unwrap();
        assert_eq!(
            endpoint_coord.value.as_deref(),
            Some("https://otlp.example.com:4317")
        );
    }

    #[test]
    fn test_build_executor_pod_basic() {
        let run = test_run();
        let pod = build(&run, "test-run-executor", "test-run-id", false, &[]);

        assert_eq!(pod.metadata.name.as_deref(), Some("test-run-executor"));

        let labels = pod.metadata.labels.as_ref().unwrap();
        assert_eq!(labels.get("rivers.io/run-id").unwrap(), "test-run-id");
        assert_eq!(labels.get("rivers.io/component").unwrap(), "executor");

        let owner_refs = pod.metadata.owner_references.as_ref().unwrap();
        assert_eq!(owner_refs.len(), 1);
        assert_eq!(owner_refs[0].kind, "Run");
        assert_eq!(owner_refs[0].name, "test-run");
        assert!(owner_refs[0].controller.unwrap());

        let pod_spec = pod.spec.as_ref().unwrap();
        assert_eq!(pod_spec.restart_policy.as_deref(), Some("Never"));
        assert_eq!(
            pod_spec.service_account_name.as_deref(),
            Some("rivers-executor")
        );

        let container = &pod_spec.containers[0];
        assert_eq!(container.name, "executor");
        assert_eq!(
            container.image.as_deref(),
            Some("registry.example.com/my-repo:latest")
        );
        assert_eq!(
            container.command.as_ref().unwrap(),
            &vec!["rivers".to_string()]
        );

        let args = container.args.as_ref().unwrap();
        assert!(args.contains(&"execute".to_string()));
        assert!(args.contains(&"my_project.definitions".to_string()));
        assert!(args.contains(&"--run-id".to_string()));
        assert!(args.contains(&"test-run-id".to_string()));
        assert!(args.contains(&"--surreal-endpoint".to_string()));
        assert!(args.contains(&"--target".to_string()));
        assert!(args.contains(&"my_job".to_string()));

        let env = container.env.as_ref().unwrap();
        let env_map: std::collections::HashMap<&str, &str> = env
            .iter()
            .map(|e| (e.name.as_str(), e.value.as_deref().unwrap_or("")))
            .collect();
        assert_eq!(env_map["RIVERS_RUN_ID"], "test-run-id");
        assert_eq!(
            env_map["RIVERS_SURREAL_ENDPOINT"],
            "ws://surrealdb.rivers.svc:8000"
        );
        assert_eq!(env_map["RIVERS_MODULE"], "my_project.definitions");
        assert_eq!(env_map["RIVERS_RUN_CR_NAME"], "test-run");
    }

    #[test]
    fn test_build_executor_pod_with_partition_key() {
        let mut run = test_run();
        run.spec.partition_key = Some("2026-04-14".to_string());

        let pod = build(&run, "test-pod", "run-123", false, &[]);
        let args = pod.spec.unwrap().containers[0]
            .args
            .as_ref()
            .unwrap()
            .clone();

        assert!(args.contains(&"--partition-key".to_string()));
        assert!(args.contains(&"2026-04-14".to_string()));
    }

    #[test]
    fn test_build_executor_pod_resources() {
        let run = test_run();
        let pod = build(&run, "test-pod", "run-123", false, &[]);

        let resources = pod.spec.unwrap().containers[0]
            .resources
            .as_ref()
            .unwrap()
            .clone();
        let requests = resources.requests.unwrap();
        assert_eq!(requests.get("cpu").unwrap().0, "500m");
        assert_eq!(requests.get("memory").unwrap().0, "512Mi");
    }

    #[test]
    fn test_build_executor_pod_env_vars() {
        let run = test_run();
        let pod = build(&run, "test-pod", "run-123", false, &[]);
        let env = pod.spec.unwrap().containers[0]
            .env
            .as_ref()
            .unwrap()
            .clone();
        let env_map: std::collections::HashMap<&str, &str> = env
            .iter()
            .map(|e| (e.name.as_str(), e.value.as_deref().unwrap_or("")))
            .collect();

        assert_eq!(
            env_map["RIVERS_CODE_LOCATION_IMAGE"],
            "registry.example.com/my-repo:latest"
        );
        assert_eq!(env_map["RIVERS_CODE_LOCATION_ID"], "demo-id");
        assert_eq!(env_map["RIVERS_CODE_LOCATION_NAMESPACE"], "");
        assert_eq!(env_map["RIVERS_NAMESPACE"], "");
        assert_eq!(env_map["RIVERS_RUN_ID"], "run-123");
        assert_eq!(
            env_map["RIVERS_SURREAL_ENDPOINT"],
            "ws://surrealdb.rivers.svc:8000"
        );
        assert_eq!(env_map["RIVERS_MODULE"], "my_project.definitions");
        assert_eq!(env_map["RIVERS_RUN_CR_NAME"], "test-run");
        assert_eq!(env_map["RIVERS_RUN_CR_UID"], "");
        assert!(!env_map.contains_key(rivers_k8s::env::ENV_CODE_LOCATION_GRPC_ENDPOINT));
    }

    #[test]
    fn executor_pod_takes_the_surreal_endpoint_and_the_scope_of_the_operator() {
        let run = test_run();
        let surreal =
            rivers_k8s::env::StoragePodConfig::Surreal(rivers_k8s::env::SurrealPodConfig {
                endpoint: "ws://operator-only:8000".to_string(),
                namespace: "team-ns".to_string(),
                database: "team-db".to_string(),
                ..Default::default()
            });
        let pod = build_executor_pod(
            &run,
            "test-pod",
            "run-123",
            false,
            &CodeLocationSpec::default(),
            &surreal,
            &rivers_k8s::env::OtelPodConfig::default(),
            &Default::default(),
            &WorkspaceConfig::default(),
        );
        let container = pod.spec.unwrap().containers.remove(0);
        let env = container.env.unwrap();
        let value = |name: &str| {
            env.iter()
                .find(|e| e.name == name)
                .and_then(|e| e.value.clone())
        };

        assert_eq!(
            value(rivers_k8s::env::ENV_SURREAL_ENDPOINT).as_deref(),
            Some("ws://operator-only:8000")
        );
        let args = container.args.unwrap();
        let flag = args.iter().position(|a| a == "--surreal-endpoint").unwrap();
        assert_eq!(args[flag + 1], "ws://operator-only:8000");
        assert_eq!(
            value(rivers_k8s::env::ENV_SURREAL_NAMESPACE).as_deref(),
            Some("team-ns")
        );
        assert_eq!(
            value(rivers_k8s::env::ENV_SURREAL_DATABASE).as_deref(),
            Some("team-db")
        );
    }

    #[test]
    fn executor_pod_reads_the_storage_url_from_its_secret_only() {
        let run = test_run();
        let storage =
            rivers_k8s::env::StoragePodConfig::UrlSecret(rivers_k8s::env::StorageUrlSecretRef {
                name: "rivers-postgresql".to_string(),
                key: "url".to_string(),
            });
        let pod = build_executor_pod(
            &run,
            "test-pod",
            "run-123",
            false,
            &CodeLocationSpec::default(),
            &storage,
            &rivers_k8s::env::OtelPodConfig::default(),
            &Default::default(),
            &WorkspaceConfig::default(),
        );
        let container = &pod.spec.unwrap().containers[0];
        let env = container.env.clone().unwrap();
        let url = env
            .iter()
            .find(|e| e.name == rivers_k8s::env::ENV_STORAGE_URL)
            .unwrap();
        assert!(url.value.is_none(), "the URL must not be a plain value");
        let secret = url
            .value_from
            .as_ref()
            .and_then(|v| v.secret_key_ref.as_ref())
            .unwrap();
        assert_eq!(
            (secret.name.as_str(), secret.key.as_str()),
            ("rivers-postgresql", "url")
        );
        assert!(
            env.iter()
                .all(|e| e.name != rivers_k8s::env::ENV_SURREAL_ENDPOINT),
            "{env:?}"
        );
        let args = container.args.as_ref().unwrap();
        assert!(
            !args.contains(&"--surreal-endpoint".to_string()),
            "{args:?}"
        );
    }

    #[test]
    fn test_build_executor_pod_image_pull_policy() {
        let run = test_run();
        let pod = build(&run, "test-pod", "run-123", false, &[]);
        let container = &pod.spec.unwrap().containers[0];
        assert_eq!(container.image_pull_policy.as_deref(), Some("IfNotPresent"));
    }

    #[test]
    fn test_build_executor_pod_restart_policy() {
        let run = test_run();
        let pod = build(&run, "test-pod", "run-123", false, &[]);
        assert_eq!(pod.spec.unwrap().restart_policy.as_deref(), Some("Never"));
    }

    #[test]
    fn test_build_executor_pod_resume_flag() {
        let run = test_run();
        let pod = build(&run, "test-pod", "run-123", true, &[]);
        let args = pod.spec.unwrap().containers[0]
            .args
            .as_ref()
            .unwrap()
            .clone();
        assert!(args.contains(&"--resume".to_string()));

        let pod_no_resume = build(&run, "test-pod", "run-123", false, &[]);
        let args_no = pod_no_resume.spec.unwrap().containers[0]
            .args
            .as_ref()
            .unwrap()
            .clone();
        assert!(!args_no.contains(&"--resume".to_string()));
    }

    #[test]
    fn cl_env_replaces_same_named_otel_env() {
        let run = test_run();
        let cl_env = vec![EnvVar {
            name: "OTEL_EXPORTER_OTLP_ENDPOINT".to_string(),
            value: Some("http://team-collector:4317".to_string()),
            ..Default::default()
        }];
        let pod = build_executor_pod(
            &run,
            "test-pod",
            "run-123",
            false,
            &CodeLocationSpec {
                env: cl_env,
                ..Default::default()
            },
            &rivers_k8s::env::StoragePodConfig::default(),
            &rivers_k8s::env::OtelPodConfig {
                endpoint: "https://otlp.example.com:4317".to_string(),
                ..Default::default()
            },
            &Default::default(),
            &WorkspaceConfig::default(),
        );
        let envs = pod.spec.unwrap().containers[0].env.clone().unwrap();

        let endpoints: Vec<_> = envs
            .iter()
            .filter(|e| e.name == "OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|e| e.value.as_deref())
            .collect();
        assert_eq!(endpoints, vec![Some("http://team-collector:4317")]);
    }

    #[test]
    fn run_pod_mounts_the_chart_config_file() {
        let pod = build_executor_pod(
            &test_run(),
            "test-pod",
            "run-123",
            false,
            &CodeLocationSpec::default(),
            &Default::default(),
            &Default::default(),
            &rivers_k8s::env::ConfigFilePodConfig {
                config_map: "rivers-config".to_string(),
                checksum: "abc123".to_string(),
            },
            &WorkspaceConfig::default(),
        );
        let spec = serde_json::to_value(pod.spec.unwrap()).unwrap();
        let container = &spec["containers"][0];
        let env_value = |name: &str| {
            container["env"]
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["name"] == name)
                .map(|e| e["value"].clone())
        };

        assert_eq!(
            spec["volumes"],
            serde_json::json!([{ "name": "rivers-config", "configMap": { "name": "rivers-config" } }])
        );
        assert_eq!(
            container["volumeMounts"],
            serde_json::json!([{ "name": "rivers-config", "mountPath": "/etc/rivers/config", "readOnly": true }])
        );
        assert_eq!(
            env_value("RIVERS_CONFIG"),
            Some("/etc/rivers/config/rivers.toml".into())
        );
        // The run pod's executor reads this back to mount the file in step pods.
        assert_eq!(
            env_value("RIVERS_CONFIG_MAP_NAME"),
            Some("rivers-config".into())
        );
    }

    #[test]
    fn test_build_executor_pod_propagates_cl_env() {
        use k8s_openapi::api::core::v1::{EnvVarSource, SecretKeySelector};

        let run = test_run();
        let cl_env = vec![
            EnvVar {
                name: "RIVERS_S3_BUCKET".to_string(),
                value: Some("my-bucket".to_string()),
                ..Default::default()
            },
            EnvVar {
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
            },
        ];

        let pod = build(&run, "test-pod", "run-123", false, &cl_env);
        let envs = pod.spec.unwrap().containers[0].env.clone().unwrap();

        let bucket = envs.iter().find(|e| e.name == "RIVERS_S3_BUCKET").unwrap();
        assert_eq!(bucket.value.as_deref(), Some("my-bucket"));

        let key = envs.iter().find(|e| e.name == "AWS_ACCESS_KEY_ID").unwrap();
        assert_eq!(
            env_secret_ref(&envs, "AWS_ACCESS_KEY_ID"),
            Some(("aws-creds".to_string(), "access-key".to_string()))
        );
        assert!(key.value.is_none());

        let cl_name = envs
            .iter()
            .find(|e| e.name == "RIVERS_CODE_LOCATION_NAME")
            .unwrap();
        assert_eq!(cl_name.value.as_deref(), Some("demo"));
    }
}
