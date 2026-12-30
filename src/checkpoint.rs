use anyhow::{ensure, Context, Result};
use serde_json::Value;
use std::{
    fs,
    io::{Read, Write},
    path::Path,
};

const MAGIC: &[u8; 8] = b"STRCP01\0";
const HEADER_LEN: usize = 20;
const MAX_CHECKPOINT_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Checkpoint {
    pub sequence: u64,
    pub input_offset: u64,
    pub state: Value,
}

/// Durable, integrity-checked checkpoint storage.
/// The caller owns serialization of operator state and source-offset semantics.
pub struct CheckpointStore;

impl CheckpointStore {
    pub fn save(path: &Path, checkpoint: &Checkpoint) -> Result<()> {
        if path.exists() {
            let previous =
                Self::load(path).context("refusing to replace an invalid existing checkpoint")?;
            ensure!(
                checkpoint.sequence > previous.sequence,
                "checkpoint sequence must increase monotonically"
            );
            ensure!(
                checkpoint.input_offset >= previous.input_offset,
                "checkpoint input offset cannot move backwards"
            );
        }
        let payload = serde_json::to_vec(checkpoint)?;
        ensure!(
            payload.len() as u64 <= MAX_CHECKPOINT_BYTES,
            "checkpoint exceeds size limit"
        );
        let crc = crc32c::crc32c(&payload);
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut temporary = tempfile::NamedTempFile::new_in(parent).with_context(|| {
            format!("creating checkpoint temporary file in {}", parent.display())
        })?;
        temporary.write_all(MAGIC)?;
        temporary.write_all(&(payload.len() as u64).to_le_bytes())?;
        temporary.write_all(&crc.to_le_bytes())?;
        temporary.write_all(&payload)?;
        temporary.as_file().sync_all()?;
        temporary
            .persist(path)
            .map_err(|error| error.error)
            .with_context(|| format!("committing checkpoint {}", path.display()))?;
        sync_parent_directory(path)?;
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Checkpoint> {
        let file = fs::File::open(path)
            .with_context(|| format!("opening checkpoint {}", path.display()))?;
        let mut bytes = Vec::new();
        file.take(HEADER_LEN as u64 + MAX_CHECKPOINT_BYTES + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() >= HEADER_LEN, "checkpoint header is truncated");
        ensure!(&bytes[..8] == MAGIC, "invalid checkpoint magic");
        let length = u64::from_le_bytes(bytes[8..16].try_into()?);
        ensure!(
            length <= MAX_CHECKPOINT_BYTES,
            "checkpoint exceeds size limit"
        );
        let length = usize::try_from(length).context("checkpoint length exceeds address space")?;
        ensure!(
            bytes.len() == HEADER_LEN + length,
            "checkpoint length mismatch"
        );
        let expected_crc = u32::from_le_bytes(bytes[16..20].try_into()?);
        let payload = &bytes[HEADER_LEN..];
        ensure!(
            crc32c::crc32c(payload) == expected_crc,
            "checkpoint CRC32C mismatch"
        );
        serde_json::from_slice(payload).context("decoding checkpoint payload")
    }
}

#[cfg(unix)]
fn sync_parent_directory(path: &Path) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::File::open(parent)
        .with_context(|| format!("opening checkpoint directory {}", parent.display()))?
        .sync_all()
        .with_context(|| format!("syncing checkpoint directory {}", parent.display()))?;
    Ok(())
}

#[cfg(not(unix))]
fn sync_parent_directory(_path: &Path) -> Result<()> {
    // std does not expose portable directory fsync on Windows.
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn path(label: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("stratum-{label}-{}.checkpoint", std::process::id()))
    }

    #[test]
    fn checkpoint_round_trips_sequence_offset_and_state() {
        let path = path("roundtrip");
        let checkpoint = Checkpoint {
            sequence: 9,
            input_offset: 2048,
            state: json!({"sum": 42}),
        };
        CheckpointStore::save(&path, &checkpoint).unwrap();
        assert_eq!(CheckpointStore::load(&path).unwrap(), checkpoint);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn checkpoint_rejects_corrupted_payload() {
        let path = path("corrupt");
        CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 1,
                input_offset: 1,
                state: json!({"value": "safe"}),
            },
        )
        .unwrap();
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 0x40;
        fs::write(&path, bytes).unwrap();
        assert!(CheckpointStore::load(&path).is_err());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn atomically_replaces_checkpoint_with_newer_state() {
        let path = path("replace");
        CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 1,
                input_offset: 10,
                state: json!({"sum": 1}),
            },
        )
        .unwrap();
        CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 2,
                input_offset: 20,
                state: json!({"sum": 3}),
            },
        )
        .unwrap();
        let current = CheckpointStore::load(&path).unwrap();
        assert_eq!(current.sequence, 2);
        assert_eq!(current.input_offset, 20);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn checkpoint_rejects_sequence_and_offset_regressions() {
        let path = path("monotonic");
        CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 4,
                input_offset: 100,
                state: json!({"sum": 1}),
            },
        )
        .unwrap();
        let stale_sequence = CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 4,
                input_offset: 101,
                state: json!({"sum": 2}),
            },
        );
        let stale_offset = CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 5,
                input_offset: 99,
                state: json!({"sum": 2}),
            },
        );
        assert!(stale_sequence.is_err());
        assert!(stale_offset.is_err());
        assert_eq!(CheckpointStore::load(&path).unwrap().input_offset, 100);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn every_truncated_checkpoint_prefix_is_rejected() {
        let path = path("all-truncations");
        CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 7,
                input_offset: 77,
                state: json!({"payload": "bounded-data"}),
            },
        )
        .unwrap();
        let original = fs::read(&path).unwrap();
        for length in 0..original.len() {
            fs::write(&path, &original[..length]).unwrap();
            assert!(
                CheckpointStore::load(&path).is_err(),
                "accepted truncated length {length}"
            );
        }
        fs::write(&path, &original).unwrap();
        assert!(CheckpointStore::load(&path).is_ok());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn every_single_bit_flip_is_rejected() {
        let path = path("bit-flips");
        CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 8,
                input_offset: 88,
                state: json!({"payload": "integrity"}),
            },
        )
        .unwrap();
        let original = fs::read(&path).unwrap();
        for byte_index in 0..original.len() {
            for bit in 0..8 {
                let mut corrupted = original.clone();
                corrupted[byte_index] ^= 1 << bit;
                fs::write(&path, corrupted).unwrap();
                assert!(
                    CheckpointStore::load(&path).is_err(),
                    "accepted bit flip at byte {byte_index}, bit {bit}"
                );
            }
        }
        fs::write(&path, original).unwrap();
        let _ = fs::remove_file(path);
    }

    #[test]
    fn checkpoint_rejects_crc32c_mismatch() {
        let path = path("crc-mismatch");
        CheckpointStore::save(
            &path,
            &Checkpoint {
                sequence: 1,
                input_offset: 1,
                state: json!({"payload": "crc"}),
            },
        )
        .unwrap();
        let mut bytes = fs::read(&path).unwrap();
        bytes[16] ^= 0x80;
        fs::write(&path, bytes).unwrap();
        let error = CheckpointStore::load(&path).unwrap_err();
        assert!(error.to_string().contains("CRC32C mismatch"));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn checkpoint_rejects_truncated_header() {
        let path = path("truncated");
        fs::write(&path, b"STRCP").unwrap();
        assert!(CheckpointStore::load(&path).is_err());
        let _ = fs::remove_file(path);
    }
}
