//! Piece range helpers matching Go `torr/storage/torrstor/ranges.go`.

/// Inclusive piece range `[start..=end]` associated with an active reader's file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PieceRange {
    pub start: usize,
    pub end: usize,
    pub file_offset: u64,
    pub file_length: u64,
}

pub fn in_ranges(ranges: &[PieceRange], piece_id: usize) -> bool {
    ranges
        .iter()
        .any(|r| piece_id >= r.start && piece_id <= r.end)
}

pub fn merge_ranges(ranges: &[PieceRange]) -> Vec<PieceRange> {
    if ranges.len() <= 1 {
        return ranges.to_vec();
    }
    let mut merged = ranges.to_vec();
    merged.sort_unstable_by(|a, b| a.start.cmp(&b.start).then_with(|| a.end.cmp(&b.end)));

    let mut out: Vec<PieceRange> = Vec::with_capacity(merged.len());
    for r in merged {
        if let Some(last) = out.last_mut()
            && last.end >= r.start
        {
            if last.end < r.end {
                last.end = r.end;
            }
            continue;
        }
        out.push(r);
    }
    out
}

/// Protects the beginning and end (`max(piece_length, 8 MiB)`) of files currently being read
/// (matching Go `Cache.isIdInFileBE`).
pub fn is_id_in_file_be(ranges: &[PieceRange], piece_id: usize, piece_length: u64) -> bool {
    is_id_in_file_be_capped(ranges, piece_id, piece_length, piece_length.max(8 << 20))
}

/// Same as `is_id_in_file_be`, but allows capping the per-edge protection window for small caches
/// and prevents spilling past the last byte of a piece-aligned file into the next file.
pub fn is_id_in_file_be_capped(
    ranges: &[PieceRange],
    piece_id: usize,
    piece_length: u64,
    keep_bytes: u64,
) -> bool {
    if piece_length == 0 || keep_bytes == 0 {
        return false;
    }
    for rng in ranges {
        if rng.file_length == 0 {
            continue;
        }
        let ss = (rng.file_offset / piece_length) as usize;
        let file_end = rng.file_offset.saturating_add(rng.file_length);
        let ee = (file_end.saturating_sub(1) / piece_length) as usize;
        let se = (rng
            .file_offset
            .saturating_add(keep_bytes)
            .min(file_end.saturating_sub(1))
            / piece_length) as usize;
        let es = (file_end.saturating_sub(keep_bytes).max(rng.file_offset) / piece_length) as usize;

        if (piece_id >= ss && piece_id <= se) || (piece_id >= es && piece_id <= ee) {
            return true;
        }
    }
    false
}
