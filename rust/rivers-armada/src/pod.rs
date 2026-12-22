//! The step pod in Armada's Kubernetes types.
//!
//! Armada's API embeds `PodSpec` as generated from the upstream Kubernetes
//! protos, while rivers builds pods with `k8s-openapi`. The conversion covers
//! what a step pod uses and refuses the rest, so a field added to the step
//! pod later cannot be dropped silently on its way to Armada.

use std::collections::{BTreeMap, HashMap};

use anyhow::ensure;
use armada_client::k8s::io::api::core::v1 as armada;
use armada_client::k8s::io::apimachinery::pkg::api::resource::Quantity as ArmadaQuantity;
use k8s_openapi::api::core::v1 as k8s;
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use prost::Message as _;

/// Armada's default `maxPodSpecSizeBytes`. An Armada administrator can change
/// it; rivers checks against the default so an oversized spec fails with a
/// clear message instead of a submission error.
pub const MAX_POD_SPEC_BYTES: usize = 65_535;

/// The label Kubernetes puts on every node with the node's name.
const HOSTNAME_LABEL: &str = "kubernetes.io/hostname";

/// Keep the pod off `nodes`: a required node anti-affinity on the host name.
/// Armada accepts required node affinity (it rejects only the preferred
/// kind). Node names are per cluster, so a node of the same name elsewhere is
/// avoided too, which costs nothing.
pub fn avoid_nodes<'a>(spec: &mut armada::PodSpec, nodes: impl IntoIterator<Item = &'a String>) {
    let values: Vec<String> = nodes.into_iter().cloned().collect();
    if values.is_empty() {
        return;
    }
    let requirement = armada::NodeSelectorRequirement {
        key: Some(HOSTNAME_LABEL.to_string()),
        operator: Some("NotIn".to_string()),
        values,
    };
    let selector = spec
        .affinity
        .get_or_insert_with(Default::default)
        .node_affinity
        .get_or_insert_with(Default::default)
        .required_during_scheduling_ignored_during_execution
        .get_or_insert_with(Default::default);
    // Terms are alternatives: the requirement has to hold in each of them.
    if selector.node_selector_terms.is_empty() {
        selector.node_selector_terms.push(Default::default());
    }
    for term in &mut selector.node_selector_terms {
        term.match_expressions.push(requirement.clone());
    }
}

pub fn to_armada_pod_spec(spec: &k8s::PodSpec) -> anyhow::Result<armada::PodSpec> {
    ensure!(
        spec.volumes.as_ref().is_none_or(Vec::is_empty),
        "a step pod on Armada cannot mount volumes"
    );
    ensure!(
        spec.init_containers.as_ref().is_none_or(Vec::is_empty),
        "a step pod on Armada cannot have init containers"
    );
    ensure!(
        spec.security_context.is_none(),
        "a step pod on Armada cannot set a pod security context"
    );
    let containers = spec
        .containers
        .iter()
        .map(container)
        .collect::<anyhow::Result<Vec<_>>>()?;
    Ok(armada::PodSpec {
        service_account_name: spec.service_account_name.clone(),
        restart_policy: spec.restart_policy.clone(),
        priority_class_name: spec.priority_class_name.clone(),
        node_selector: spec
            .node_selector
            .clone()
            .map(|m| m.into_iter().collect())
            .unwrap_or_default(),
        containers,
        ..Default::default()
    })
}

/// Size of the spec as Armada measures it for its limit.
pub fn encoded_size(spec: &armada::PodSpec) -> usize {
    spec.encoded_len()
}

fn container(c: &k8s::Container) -> anyhow::Result<armada::Container> {
    ensure!(
        c.volume_mounts.as_ref().is_none_or(Vec::is_empty),
        "a step pod on Armada cannot mount volumes"
    );
    Ok(armada::Container {
        name: Some(c.name.clone()),
        image: c.image.clone(),
        image_pull_policy: c.image_pull_policy.clone(),
        command: c.command.clone().unwrap_or_default(),
        args: c.args.clone().unwrap_or_default(),
        working_dir: c.working_dir.clone(),
        env: c
            .env
            .iter()
            .flatten()
            .map(env_var)
            .collect::<anyhow::Result<Vec<_>>>()?,
        resources: c.resources.as_ref().map(|r| armada::ResourceRequirements {
            requests: quantities(r.requests.as_ref()),
            limits: quantities(r.limits.as_ref()),
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn quantities(q: Option<&BTreeMap<String, Quantity>>) -> HashMap<String, ArmadaQuantity> {
    q.into_iter()
        .flatten()
        .map(|(name, value)| {
            (
                name.clone(),
                ArmadaQuantity {
                    string: Some(value.0.clone()),
                },
            )
        })
        .collect()
}

fn env_var(e: &k8s::EnvVar) -> anyhow::Result<armada::EnvVar> {
    Ok(armada::EnvVar {
        name: Some(e.name.clone()),
        value: e.value.clone(),
        value_from: e.value_from.as_ref().map(env_source).transpose()?,
    })
}

fn env_source(s: &k8s::EnvVarSource) -> anyhow::Result<armada::EnvVarSource> {
    Ok(armada::EnvVarSource {
        resource_field_ref: s
            .resource_field_ref
            .as_ref()
            .map(|r| armada::ResourceFieldSelector {
                container_name: r.container_name.clone(),
                resource: Some(r.resource.clone()),
                divisor: r.divisor.as_ref().map(|d| ArmadaQuantity {
                    string: Some(d.0.clone()),
                }),
            }),
        secret_key_ref: s
            .secret_key_ref
            .as_ref()
            .map(|r| armada::SecretKeySelector {
                local_object_reference: Some(armada::LocalObjectReference {
                    name: Some(r.name.clone()),
                }),
                key: Some(r.key.clone()),
                optional: r.optional,
            }),
        config_map_key_ref: s
            .config_map_key_ref
            .as_ref()
            .map(|r| armada::ConfigMapKeySelector {
                local_object_reference: Some(armada::LocalObjectReference {
                    name: Some(r.name.clone()),
                }),
                key: Some(r.key.clone()),
                optional: r.optional,
            }),
        field_ref: s.field_ref.as_ref().map(|r| armada::ObjectFieldSelector {
            api_version: r.api_version.clone(),
            field_path: Some(r.field_path.clone()),
        }),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_resource_field_reference_survives_the_conversion() {
        let source = k8s::EnvVarSource {
            resource_field_ref: Some(k8s::ResourceFieldSelector {
                container_name: None,
                resource: "limits.memory".to_string(),
                divisor: None,
            }),
            ..Default::default()
        };
        let converted = env_source(&source).unwrap();
        let reference = converted.resource_field_ref.unwrap();
        assert_eq!(reference.resource.as_deref(), Some("limits.memory"));
        assert_eq!(reference.divisor, None);
    }

    #[test]
    fn avoided_nodes_become_a_required_anti_affinity() {
        let mut spec = armada::PodSpec::default();
        avoid_nodes(&mut spec, &[]);
        assert!(spec.affinity.is_none(), "nothing to avoid, nothing set");

        avoid_nodes(&mut spec, &["node-a".to_string(), "node-b".to_string()]);
        let node_affinity = spec
            .affinity
            .as_ref()
            .unwrap()
            .node_affinity
            .as_ref()
            .unwrap();
        assert!(
            node_affinity
                .preferred_during_scheduling_ignored_during_execution
                .is_empty(),
            "Armada rejects preferred node affinity"
        );
        let terms = &node_affinity
            .required_during_scheduling_ignored_during_execution
            .as_ref()
            .unwrap()
            .node_selector_terms;
        assert_eq!(terms.len(), 1);
        let requirement = &terms[0].match_expressions[0];
        assert_eq!(requirement.key.as_deref(), Some("kubernetes.io/hostname"));
        assert_eq!(requirement.operator.as_deref(), Some("NotIn"));
        assert_eq!(requirement.values, ["node-a", "node-b"]);
    }

    fn step_pod() -> k8s::PodSpec {
        let resources = BTreeMap::from([
            ("cpu".to_string(), Quantity("500m".into())),
            ("memory".to_string(), Quantity("512Mi".into())),
        ]);
        k8s::PodSpec {
            service_account_name: Some("rivers-executor".into()),
            restart_policy: Some("Never".into()),
            containers: vec![k8s::Container {
                name: "step".into(),
                image: Some("registry/pipelines:1".into()),
                command: Some(vec!["rivers".into()]),
                args: Some(vec!["execute-step".into(), "pkg.mod".into()]),
                env: Some(vec![
                    k8s::EnvVar {
                        name: "RIVERS_STEP_POD".into(),
                        value: Some("1".into()),
                        ..Default::default()
                    },
                    k8s::EnvVar {
                        name: "RIVERS_STORAGE_URL".into(),
                        value_from: Some(k8s::EnvVarSource {
                            secret_key_ref: Some(k8s::SecretKeySelector {
                                name: "rivers-storage".into(),
                                key: "url".into(),
                                optional: None,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                ]),
                resources: Some(k8s::ResourceRequirements {
                    requests: Some(resources.clone()),
                    limits: Some(resources),
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn converts_what_a_step_pod_uses() {
        let pod = to_armada_pod_spec(&step_pod()).unwrap();
        assert_eq!(pod.service_account_name.as_deref(), Some("rivers-executor"));
        assert_eq!(pod.restart_policy.as_deref(), Some("Never"));
        let c = &pod.containers[0];
        assert_eq!(c.name.as_deref(), Some("step"));
        assert_eq!(c.command, ["rivers"]);
        assert_eq!(c.args, ["execute-step", "pkg.mod"]);
        let resources = c.resources.as_ref().unwrap();
        assert_eq!(resources.requests, resources.limits);
        assert_eq!(
            resources.requests["memory"].string.as_deref(),
            Some("512Mi")
        );
        assert_eq!(c.env[0].value.as_deref(), Some("1"));
        let secret = c.env[1]
            .value_from
            .as_ref()
            .unwrap()
            .secret_key_ref
            .as_ref()
            .unwrap();
        assert_eq!(
            secret
                .local_object_reference
                .as_ref()
                .unwrap()
                .name
                .as_deref(),
            Some("rivers-storage")
        );
        assert_eq!(secret.key.as_deref(), Some("url"));
        assert!(encoded_size(&pod) < MAX_POD_SPEC_BYTES);
    }

    #[test]
    fn refuses_what_does_not_exist_in_a_worker_cluster() {
        let mut with_volume = step_pod();
        with_volume.volumes = Some(vec![k8s::Volume {
            name: "workspace".into(),
            ..Default::default()
        }]);
        assert!(to_armada_pod_spec(&with_volume).is_err());

        let mut with_init = step_pod();
        with_init.init_containers = Some(vec![k8s::Container::default()]);
        assert!(to_armada_pod_spec(&with_init).is_err());
    }
}
