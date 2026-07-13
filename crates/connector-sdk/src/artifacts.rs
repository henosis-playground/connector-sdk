//! Immutable plan approval and atomic private/review persistence.

use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use tempfile::NamedTempFile;

use crate::RuntimeError;

/// Connector-supplied redacted review views for an executable plan.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReviewProjection {
    /// Canonical redacted machine view.
    pub json: serde_json::Value,
    /// Human review document.
    pub markdown: String,
}

/// A private plan plus safe review views.
pub struct PlanProposal<P> {
    /// Private executable target plan.
    pub plan: P,
    /// Redacted projections safe for reviewers.
    pub review: ReviewProjection,
}

/// A plan can reach `Connector::apply` only after atomic persistence and an
/// integrity check by the runtime.
pub struct Approved<P> {
    plan: P,
    digest: String,
}

impl<P> Approved<P> {
    /// Borrow the connector-owned private plan.
    pub fn plan(&self) -> &P {
        &self.plan
    }

    /// Runtime-generated digest over the exact serialized private plan.
    pub fn digest(&self) -> &str {
        &self.digest
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PlanReference {
    pub(crate) private_path: PathBuf,
    pub(crate) digest: String,
}

pub(crate) fn persist<P: Serialize>(
    root: &Path,
    graph: [u8; 16],
    sequence: u64,
    proposal: &PlanProposal<P>,
) -> Result<PlanReference, RuntimeError> {
    let private = serde_json::to_vec(&proposal.plan).map_err(RuntimeError::state)?;
    let digest = format!("blake3:{}", hex::encode(blake3::hash(&private).as_bytes()));
    let token = digest.replace(':', "-");
    let private_dir = root.join("plans");
    let review_dir = root
        .join("reviews")
        .join(hex::encode(graph))
        .join(sequence.to_string())
        .join(token);
    fs::create_dir_all(&private_dir).map_err(RuntimeError::state)?;
    fs::create_dir_all(&review_dir).map_err(RuntimeError::state)?;
    let private_path = private_dir.join(format!("{}.json", digest.replace(':', "-")));
    atomic_write(&private_path, &private)?;
    atomic_write(
        &review_dir.join("plan.json"),
        &serde_json::to_vec_pretty(&proposal.review.json).map_err(RuntimeError::state)?,
    )?;
    atomic_write(
        &review_dir.join("plan.md"),
        proposal.review.markdown.as_bytes(),
    )?;
    Ok(PlanReference {
        private_path,
        digest,
    })
}

pub(crate) fn load<P>(reference: &PlanReference) -> Result<Approved<P>, RuntimeError>
where
    P: for<'de> Deserialize<'de>,
{
    let bytes = fs::read(&reference.private_path).map_err(RuntimeError::state)?;
    let actual = format!("blake3:{}", hex::encode(blake3::hash(&bytes).as_bytes()));
    if actual != reference.digest {
        return Err(RuntimeError::State(
            "private plan digest does not match checkpoint".into(),
        ));
    }
    let plan = serde_json::from_slice(&bytes).map_err(RuntimeError::state)?;
    Ok(Approved {
        plan,
        digest: reference.digest.clone(),
    })
}

pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), RuntimeError> {
    let parent = path
        .parent()
        .ok_or_else(|| RuntimeError::State("durable path has no parent".into()))?;
    let mut temporary = NamedTempFile::new_in(parent).map_err(RuntimeError::state)?;
    temporary.write_all(bytes).map_err(RuntimeError::state)?;
    temporary
        .as_file_mut()
        .sync_all()
        .map_err(RuntimeError::state)?;
    temporary
        .persist(path)
        .map_err(|error| RuntimeError::state(error.error))?;
    fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(RuntimeError::state)
}
