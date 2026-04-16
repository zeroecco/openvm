use eyre::{bail, Context, ContextCompat, Result};
use openvm_circuit::arch::instructions::exe::VmExe;
use openvm_sdk::{
    config::SdkVmConfig,
    fs::{encode_to_file, read_object_from_file, write_object_to_file, write_to_file_json},
    keygen::{AggProvingKey, AppProvingKey},
    types::VersionedVmStarkProof,
    Sdk, StdIn, F,
};
use openvm_stark_backend::p3_field::{PrimeCharacteristicRing, PrimeField32};

use crate::job::{JobResult, JobSpec, ProofKind, StdInChunk};

pub fn execute_job(spec: &JobSpec) -> Result<JobResult> {
    let openvm_toml = std::fs::read_to_string(&spec.openvm_toml_path).with_context(|| {
        format!(
            "failed reading openvm.toml {}",
            spec.openvm_toml_path.display()
        )
    })?;
    let app_config = SdkVmConfig::from_toml(&openvm_toml)
        .context("failed parsing openvm.toml into AppConfig")?;

    let mut sdk = Sdk::new(app_config).context("failed constructing OpenVM SDK")?;
    if let Some(tree) = spec.aggregation_tree {
        sdk = sdk.with_agg_tree_config(tree);
    }

    let app_pk_path = spec
        .app_pk_path
        .as_ref()
        .context("job is missing app_pk_path")?;
    let app_pk = load_or_generate_app_pk(&sdk, app_pk_path)?;
    sdk = sdk.with_app_pk(app_pk);

    if matches!(spec.kind, ProofKind::Stark) {
        let agg_pk_path = spec
            .agg_pk_path
            .as_ref()
            .context("stark job is missing agg_pk_path")?;
        let agg_pk = load_or_generate_agg_pk(&sdk, agg_pk_path)?;
        sdk = sdk.with_agg_pk(agg_pk);
    }

    let exe: VmExe<F> = read_object_from_file(&spec.exe_path)
        .with_context(|| format!("failed reading {}", spec.exe_path.display()))?;
    let stdin = build_stdin(&spec.stdin)?;
    let proof_path = spec
        .output_path
        .as_ref()
        .context("job is missing output_path")?;

    match spec.kind {
        ProofKind::App => {
            let mut prover = sdk.app_prover(exe).context("failed creating app prover")?;
            let app_commit = prover.app_commit();
            let proof = prover.prove(stdin).context("app proving failed")?;
            encode_to_file(proof_path, proof)
                .with_context(|| format!("failed writing {}", proof_path.display()))?;

            Ok(JobResult {
                proof_path: proof_path.clone(),
                app_exe_commit: app_commit.app_exe_commit.to_string(),
                app_vm_commit: app_commit.app_vm_commit.to_string(),
            })
        }
        ProofKind::Stark => {
            let mut prover = sdk.prover(exe).context("failed creating stark prover")?;
            let app_commit = prover.app_commit();
            let proof = prover.prove(stdin).context("stark proving failed")?;
            let versioned = VersionedVmStarkProof::new(proof)?;
            write_to_file_json(proof_path, versioned)
                .with_context(|| format!("failed writing {}", proof_path.display()))?;

            Ok(JobResult {
                proof_path: proof_path.clone(),
                app_exe_commit: app_commit.app_exe_commit.to_string(),
                app_vm_commit: app_commit.app_vm_commit.to_string(),
            })
        }
    }
}

fn load_or_generate_app_pk(
    sdk: &Sdk,
    path: &std::path::Path,
) -> Result<AppProvingKey<SdkVmConfig>> {
    if path.exists() {
        return read_object_from_file(path)
            .with_context(|| format!("failed reading app proving key {}", path.display()));
    }

    let (app_pk, _) = sdk.app_keygen();
    write_object_to_file(path, app_pk.clone())
        .with_context(|| format!("failed writing app proving key {}", path.display()))?;
    Ok(app_pk)
}

fn load_or_generate_agg_pk(sdk: &Sdk, path: &std::path::Path) -> Result<AggProvingKey> {
    if path.exists() {
        return read_object_from_file(path)
            .with_context(|| format!("failed reading agg proving key {}", path.display()));
    }

    let (agg_pk, _) = sdk.agg_keygen().context("aggregation keygen failed")?;
    write_object_to_file(path, agg_pk.clone())
        .with_context(|| format!("failed writing agg proving key {}", path.display()))?;
    Ok(agg_pk)
}

fn build_stdin(chunks: &[StdInChunk]) -> Result<StdIn> {
    let mut stdin = StdIn::default();
    for chunk in chunks {
        match chunk {
            StdInChunk::Bytes { hex } => {
                let data = decode_hex(hex)?;
                stdin.write_bytes(&data);
            }
            StdInChunk::Fields { values } => {
                let fields = values
                    .iter()
                    .map(|value| parse_u32_like(value).map(F::from_u32))
                    .collect::<Result<Vec<_>>>()?;
                stdin.write_field(&fields);
            }
        }
    }
    Ok(stdin)
}

fn decode_hex(value: &str) -> Result<Vec<u8>> {
    let trimmed = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value);
    hex::decode(trimmed).with_context(|| format!("invalid hex input `{value}`"))
}

fn parse_u32_like(value: &str) -> Result<u32> {
    let parsed = if let Some(hex) = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
    {
        u32::from_str_radix(hex, 16)
            .with_context(|| format!("invalid field hex value `{value}`"))?
    } else {
        value
            .parse::<u32>()
            .with_context(|| format!("invalid field value `{value}`"))?
    };

    if parsed >= F::ORDER_U32 {
        bail!(
            "field value `{value}` is out of range for BabyBear (must be < {})",
            F::ORDER_U32
        );
    }
    Ok(parsed)
}
