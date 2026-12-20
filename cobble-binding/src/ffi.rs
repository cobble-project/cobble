//! FFI-only helpers re-exported for language bridge crates.

pub use cobble::ffi::*;

/// Language bindings require complete, non-overlapping bucket assignments before
/// handing a caller-supplied set of shards to the coordinator.
pub fn validate_shard_coverage(
    total_buckets: u32,
    shards: &[cobble::ShardSnapshotMetadata],
) -> Result<(), &'static str> {
    if total_buckets == 0 || total_buckets > u32::from(u16::MAX) + 1 {
        return Err("total_buckets must be in range 1..=65536");
    }
    if shards.is_empty() {
        return Err("shard snapshots must not be empty");
    }
    let mut covered = vec![false; total_buckets as usize];
    for shard in shards {
        for range in &shard.ranges {
            if u32::from(*range.end()) >= total_buckets {
                return Err("shard range exceeds total_buckets");
            }
            for bucket in range.clone() {
                let slot = &mut covered[usize::from(bucket)];
                if *slot {
                    return Err("shard ranges overlap");
                }
                *slot = true;
            }
        }
    }
    if covered.contains(&false) {
        return Err("shard ranges must cover every bucket exactly once");
    }
    Ok(())
}
