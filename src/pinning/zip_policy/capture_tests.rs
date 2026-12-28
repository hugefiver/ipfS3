use http::{HeaderMap, HeaderValue};

use super::{fixture, rule};
use crate::{
    config::{DecompressZipConfig, OptionalPinControlMode},
    pinning::{
        config::ValidatedPinningConfig, decision::DecisionOrigin, policy::LeaseSource,
        tags::ObjectTag, zip_policy::*,
    },
    zip::{
        batch::{FinalZipManifest, ManifestFailure, ManifestFile},
        options::parse_authenticated_zip_controls,
    },
};

fn bound(key: &str, id: &str) -> ZipBoundOutput {
    ZipBoundOutput {
        object_id: id.into(),
        bucket: "photos".into(),
        key: key.into(),
        version_id: "null".into(),
        cid: "shared-cid".into(),
        logical_size: 5,
    }
}

fn manifest(outputs: &[ZipBoundOutput]) -> FinalZipManifest {
    FinalZipManifest {
        successful: outputs
            .iter()
            .map(|output| ManifestFile {
                relative_path: output.key.trim_start_matches("exports/").into(),
                object_key: output.key.clone(),
                cid: output.cid.clone(),
                size: output.logical_size,
            })
            .collect(),
        failed: vec![ManifestFailure {
            path: "failed/bad".into(),
            code: "entry_failed",
        }],
        root_error: Some("file_directory_conflict"),
    }
}

fn capture(
    config: &ValidatedPinningConfig,
    zip: &DecompressZipConfig,
    v2: bool,
    extras: &[(&str, &str)],
    tags: &[ObjectTag],
) -> anyhow::Result<CapturedZipIntent> {
    let mut headers = HeaderMap::new();
    if v2 {
        headers.insert("x-ipfs3-zip-contract", HeaderValue::from_static("v2"));
    }
    for (name, value) in extras {
        headers.insert(
            http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    let controls = parse_authenticated_zip_controls(
        &headers,
        &[("decompress-zip".into(), "exports/".into())],
        tags,
        true,
        true,
    )?
    .unwrap();
    capture_zip_intent(
        config,
        zip,
        OptionalPinControlMode::Warn,
        ZipCaptureContext {
            bucket: "photos",
            source_key: "exports/archive.zip",
            target_prefix: "exports/",
            tags,
        },
        &controls,
        DecisionOrigin::new("tenant", "admission"),
    )
}

fn enabled() -> DecompressZipConfig {
    DecompressZipConfig {
        auto_pin_outputs: Some(true),
        ..Default::default()
    }
}

#[test]
fn r25_same_policy_v1_v2_default_is_per_exact_output_and_selection_is_pure() {
    let config = fixture();
    let source = bound("exports/archive.zip", "source");
    let outputs = [bound("exports/a", "first"), bound("exports/b", "second")];
    let final_manifest = manifest(&outputs);
    for v2 in [false, true] {
        let captured = capture(&config, &enabled(), v2, &[], &[]).unwrap();
        assert!(!captured.controls().targets.source);
        assert!(captured.source_decision().effective_intents.is_empty());
        let selected =
            select_zip_intents(&captured, &final_manifest, Some(&source), &outputs).unwrap();
        assert_eq!(
            selected,
            select_zip_intents(&captured, &final_manifest, Some(&source), &outputs).unwrap()
        );
        assert_eq!(selected.leases.len(), 2);
        for (lease, output) in selected.leases.iter().zip(&outputs) {
            assert_eq!(&lease.owner, output);
            assert_eq!(lease.targets, std::slice::from_ref(output));
            assert_eq!(lease.intent.source, LeaseSource::Automatic);
            assert_eq!(lease.intent.duration, config.policies[0].default_duration);
        }
        assert_ne!(
            selected.leases[0].owner.object_id,
            selected.leases[1].owner.object_id
        );
        assert_eq!(selected.leases[0].owner.cid, selected.leases[1].owner.cid);
        assert_eq!(selected.output_decisions.len(), 2);
        if v2 {
            assert_eq!(
                captured.v2_options().unwrap().targets,
                crate::zip::options::ZipTargets::Extracted
            );
        }
    }
}

#[test]
fn cross_bucket_capture_resolves_manual_and_automatic_outputs_at_the_destination() {
    let config = fixture();
    let zip = enabled();
    let tags = [
        ObjectTag::new("ipfs-s3:pin", "true"),
        ObjectTag::new("ipfs-s3:content", "decompressed"),
    ];
    let destination = ZipDestination {
        bucket: "photos".into(),
        incarnation: "photos-id".into(),
    };
    let controls = parse_authenticated_zip_controls(
        &HeaderMap::new(),
        &[
            ("decompress-zip".into(), "exports/".into()),
            ("ipfs3-zip-target-bucket".into(), destination.bucket.clone()),
        ],
        &tags,
        true,
        false,
    )
    .unwrap()
    .unwrap();
    let capture = capture_zip_intent_for_destination(
        &config,
        &zip,
        OptionalPinControlMode::Strict,
        ZipCaptureContext {
            bucket: "archives",
            source_key: "exports/archive.zip",
            target_prefix: "exports/",
            tags: &tags,
        },
        &controls,
        DecisionOrigin::new("tenant", "admission"),
        Some(destination.clone()),
    )
    .unwrap();
    let decoded =
        CapturedZipIntent::decode_json(&serde_json::to_string(&capture).unwrap()).unwrap();
    assert_eq!(decoded.destination(), Some(&destination));
    let current = decoded
        .resolve_current(&config, &zip, OptionalPinControlMode::Strict)
        .unwrap();
    let source = ZipBoundOutput {
        bucket: "archives".into(),
        ..bound("exports/archive.zip", "source")
    };
    let mut outputs = [bound(&source.key, "extracted")];
    let files = manifest(&outputs);
    for known in [None, Some(&files)] {
        assert_eq!(current.io_provider_candidates(known).len(), 2);
    }
    let selected = select_zip_intents(&current, &files, Some(&source), &outputs).unwrap();
    assert_eq!(selected.leases.len(), 2);
    assert!(
        selected
            .leases
            .iter()
            .all(|lease| lease.owner == outputs[0])
    );
    assert!(
        selected
            .leases
            .iter()
            .any(|lease| lease.intent.source == LeaseSource::Manual)
    );
    assert!(
        selected
            .leases
            .iter()
            .any(|lease| lease.intent.source == LeaseSource::Automatic)
    );
    outputs[0].bucket = "elsewhere".into();
    assert!(select_zip_intents(&current, &files, Some(&source), &outputs).is_err());
}

#[test]
fn manual_decompressed_uses_each_successful_owner_without_copying_source_control() {
    let config = fixture();
    let tags = [
        ObjectTag::new("ipfs-s3:pin", "true"),
        ObjectTag::new("ipfs-s3:content", "decompressed"),
    ];
    let zip = DecompressZipConfig {
        auto_pin_outputs: Some(false),
        ..Default::default()
    };
    let source = bound("exports/archive.zip", "source");
    let outputs = [bound("exports/a", "first"), bound("exports/b", "second")];
    let final_manifest = manifest(&outputs);
    for v2 in [false, true] {
        let captured = capture(&config, &zip, v2, &[], &tags).unwrap();
        let selected =
            select_zip_intents(&captured, &final_manifest, Some(&source), &outputs).unwrap();
        assert_eq!(selected.leases.len(), outputs.len());
        assert_eq!(
            selected.source_decision.as_ref(),
            Some(captured.source_decision())
        );
        for (lease, output) in selected.leases.iter().zip(&outputs) {
            assert_eq!(&lease.owner, output);
            assert_eq!(lease.targets, std::slice::from_ref(output));
            assert_eq!(
                lease.intent,
                captured.source_decision().effective_intents[0]
            );
        }
        for (_, decision) in selected.output_decisions {
            assert!(decision.replay_policy(vec![]).unwrap().leases.is_empty());
        }
        assert!(
            select_zip_intents(&captured, &FinalZipManifest::default(), Some(&source), &[])
                .unwrap()
                .leases
                .is_empty()
        );
        let both = capture(&config, &enabled(), v2, &[], &tags).unwrap();
        let selected = select_zip_intents(&both, &final_manifest, Some(&source), &outputs).unwrap();
        assert_eq!(selected.leases.len(), 2 * outputs.len());
        assert!(selected.output_decisions.iter().all(|(_, decision)| {
            let intents = &decision.effective_intents;
            intents.len() == 1 && intents[0].source == LeaseSource::Automatic
        }));
    }
}

#[test]
fn r25_source_false_is_ownerless_and_explicit_source_is_not_disabled_by_auto_switch() {
    let config = fixture();
    let outputs = [bound("exports/a", "output")];
    let source = bound("exports/archive.zip", "source");
    let no_source = capture(
        &config,
        &enabled(),
        true,
        &[
            ("x-ipfs3-zip-publish-source", "false"),
            ("x-ipfs3-zip-token", "retry"),
        ],
        &[],
    )
    .unwrap();
    let selected = select_zip_intents(&no_source, &manifest(&outputs), None, &outputs).unwrap();
    assert_eq!(selected.leases[0].owner, outputs[0]);
    assert!(selected.source_decision.is_none());
    assert!(select_zip_intents(&no_source, &manifest(&outputs), Some(&source), &outputs).is_err());
    assert!(
        capture(
            &config,
            &enabled(),
            true,
            &[
                ("x-ipfs3-zip-publish-source", "false"),
                ("x-ipfs3-zip-token", "retry")
            ],
            &[ObjectTag::new("ipfs-s3:pin", "true")]
        )
        .is_err()
    );
    let off = DecompressZipConfig {
        auto_pin_outputs: Some(false),
        ..Default::default()
    };
    for (targets, expected) in [("none", 0), ("source", 1), ("extracted", 1), ("both", 2)] {
        let explicit = capture(
            &config,
            &off,
            true,
            &[("x-ipfs3-zip-targets", targets)],
            &[],
        )
        .unwrap();
        let selected =
            select_zip_intents(&explicit, &manifest(&outputs), Some(&source), &outputs).unwrap();
        assert_eq!(selected.leases.len(), expected);
        assert_eq!(
            selected.source_decision.as_ref().unwrap(),
            explicit.source_decision()
        );
        assert_eq!(
            selected
                .leases
                .iter()
                .filter(|lease| lease.owner == source)
                .count(),
            usize::from(matches!(targets, "source" | "both"))
        );
    }
}

#[test]
fn r25_manifest_binding_rejects_nonfinal_root_directory_failed_and_wrong_versions() {
    let source = bound("exports/archive.zip", "source");
    let outputs = [bound("exports/a", "output")];
    let captured = capture(&fixture(), &enabled(), false, &[], &[])
        .unwrap()
        .resolve_current(&fixture(), &enabled(), OptionalPinControlMode::Warn)
        .unwrap();
    let final_manifest = manifest(&outputs);
    for bad in [
        bound("exports/", "root"),
        bound("exports/dir/", "directory"),
        bound("exports/failed", "failed"),
        bound("exports/archive.zip", "source"),
        ZipBoundOutput {
            cid: "wrong-cid".into(),
            ..outputs[0].clone()
        },
        ZipBoundOutput {
            logical_size: 6,
            ..outputs[0].clone()
        },
        ZipBoundOutput {
            object_id: "".into(),
            ..outputs[0].clone()
        },
    ] {
        assert!(select_zip_intents(&captured, &final_manifest, Some(&source), &[bad]).is_err());
    }
    assert!(select_zip_intents(&captured, &final_manifest, Some(&source), &[]).is_err());
    assert!(
        select_zip_intents(
            &captured,
            &final_manifest,
            Some(&source),
            &[outputs[0].clone(), outputs[0].clone()]
        )
        .is_err()
    );
    assert!(
        select_zip_intents(&captured, &FinalZipManifest::default(), Some(&source), &[])
            .unwrap()
            .leases
            .is_empty()
    );
}

#[test]
fn current_config_edits_change_execution_without_rewriting_capture_receipts() {
    let mut config = fixture();
    let source = bound("exports/archive.zip", "source");
    let outputs = [bound("exports/a", "output")];
    let captured = capture(&config, &enabled(), true, &[], &[]).unwrap();
    let frozen = serde_json::to_string(&captured).unwrap();
    let decoded = CapturedZipIntent::decode_json(&frozen).unwrap();
    assert_eq!(decoded.output_bucket(), decoded.bucket());
    assert!(
        serde_json::to_value(&decoded)
            .unwrap()
            .get("destination")
            .is_none()
    );
    config.policies[0].default_duration =
        crate::pinning::config::LeaseDuration::parse("90m").unwrap();
    config.policies[0].max_duration = crate::pinning::config::LeaseDuration::parse("3h").unwrap();
    config.providers[0].limits.max_bytes = 42;
    let current = decoded
        .resolve_current(&config, &enabled(), OptionalPinControlMode::Warn)
        .unwrap();
    let selected =
        select_zip_intents(&current, &manifest(&outputs), Some(&source), &outputs).unwrap();
    assert_eq!(
        selected.leases[0].intent.duration,
        config.policies[0].default_duration
    );
    assert_eq!(
        current
            .provider_limits(&selected.leases[0].providers[0].route.provider_id)
            .unwrap()
            .max_bytes,
        42
    );
    assert_eq!(current.source_decision(), decoded.source_decision());
    assert_eq!(current.controls(), decoded.controls());
    assert_eq!(serde_json::to_string(&decoded).unwrap(), frozen);
    config.providers[0].limits.enabled = false;
    let current = decoded
        .resolve_current(&config, &enabled(), OptionalPinControlMode::Warn)
        .unwrap();
    assert!(
        select_zip_intents(&current, &manifest(&outputs), Some(&source), &outputs)
            .unwrap()
            .leases
            .is_empty()
    );
    config.policies.clear();
    let current = decoded
        .resolve_current(&config, &enabled(), OptionalPinControlMode::Warn)
        .unwrap();
    assert!(
        select_zip_intents(&current, &manifest(&outputs), Some(&source), &outputs)
            .unwrap()
            .leases
            .is_empty()
    );
    assert!(
        !capture(&config, &enabled(), true, &[], &[])
            .unwrap()
            .controls()
            .targets
            .extracted
    );
    let skipped = capture(
        &config,
        &enabled(),
        false,
        &[],
        &[ObjectTag::new("ipfs-s3:pin", "true")],
    )
    .unwrap();
    assert_eq!(
        skipped.source_decision().effect,
        crate::pinning::decision::DecisionEffect::Skipped
    );
    let current = fixture();
    assert_eq!(current.policies.len(), 1);
    let skipped_raw = serde_json::to_string(&skipped).unwrap();
    let retained = CapturedZipIntent::decode_json(&skipped_raw)
        .unwrap()
        .resolve_current(&current, &enabled(), OptionalPinControlMode::Warn)
        .unwrap();
    assert_eq!(
        retained.source_decision().effect,
        crate::pinning::decision::DecisionEffect::Skipped
    );
    assert!(
        select_zip_intents(&retained, &manifest(&outputs), Some(&source), &outputs)
            .unwrap()
            .leases
            .is_empty()
    );
    assert!(
        CapturedZipIntent::decode_json(
            &frozen.replace("\"schema_version\":1", "\"schema_version\":99")
        )
        .is_err()
    );
    assert!(
        decode_legacy_v2_intent(
            "{\"options\":{},\"target_prefix\":\"exports/\",\"rule_revision\":\"old\"}"
        )
        .unwrap_err()
        .to_string()
        .contains("needs_attention")
    );
}

#[test]
fn explicit_output_rules_select_distinct_always_policies_for_shared_cid() {
    let mut config = fixture();
    let mut beta = config.providers[0].clone();
    beta.name = "beta".into();
    beta.identity =
        crate::pinning::identity::ProviderIdentity::legacy("beta", "noop", None, "noop", "cid");
    config
        .provider_limits
        .insert(beta.name.clone(), beta.limits.clone());
    config.providers.push(beta);
    let mut second = config.policies[0].clone();
    second.providers = vec!["beta".into()];
    second.refresh_identity(1);
    config.policies.push(second);
    let mut zip = enabled();
    zip.pin_output_rules = vec![
        rule(
            "first",
            "exports/first.txt",
            ZipRuleEffect::Allow,
            Some(config.policies[0].identity.clone()),
        ),
        rule(
            "second",
            "exports/second.txt",
            ZipRuleEffect::Allow,
            Some(config.policies[1].identity.clone()),
        ),
    ];
    let captured = capture(&config, &zip, true, &[], &[]).unwrap();
    let current = captured
        .resolve_current(&config, &zip, OptionalPinControlMode::Warn)
        .unwrap();
    let source = bound("exports/archive.zip", "source");
    let outputs = [
        bound("exports/first.txt", "first"),
        bound("exports/second.txt", "second"),
    ];
    let selected =
        select_zip_intents(&current, &manifest(&outputs), Some(&source), &outputs).unwrap();
    assert_eq!(selected.leases.len(), 2);
    for (index, lease) in selected.leases.iter().enumerate() {
        assert_eq!(lease.owner, outputs[index]);
        assert_eq!(lease.intent.policy_id, config.policies[index].identity);
        assert_eq!(lease.intent.providers, config.policies[index].providers);
        assert_eq!(lease.targets, vec![outputs[index].clone()]);
    }
    assert_eq!(selected.leases[0].owner.cid, selected.leases[1].owner.cid);
    assert_ne!(
        selected.leases[0].providers[0].config_name,
        selected.leases[1].providers[0].config_name
    );
}
