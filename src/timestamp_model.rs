//! Built-in block-number-to-time models for datasets whose recorded block timestamps cannot
//! serve a timestamp lookup over part of their history: missing, or not ordered by block.
//!
//! A model is a piecewise-linear, non-decreasing function from block number to Unix
//! milliseconds, given by knots and defined from the first knot up to and including the last.
//! The last knot is the model's end block: at and above it the dataset's own timestamps are
//! used. Lookups compare whole seconds: a block's model time is floored to the second, as
//! recorded timestamps are.

use std::{collections::BTreeMap, io::Read, sync::LazyLock};

/// `(name, knots)` of every built-in model. The knots are a gzipped TSV of
/// `block<TAB>unix_ms`, sorted by block, with `#` comment lines; `zcat` shows it.
const BUILT_IN: &[(&str, &[u8])] = &[(
    "solana-mainnet",
    include_bytes!("../resources/timestamp-models/solana-mainnet.tsv.gz"),
)];

static MODELS: LazyLock<BTreeMap<&'static str, TimestampModel>> = LazyLock::new(|| {
    BUILT_IN
        .iter()
        .map(|(name, gz)| {
            let model = decode(gz)
                .unwrap_or_else(|e| panic!("built-in timestamp model {name} is invalid: {e}"));
            (*name, model)
        })
        .collect()
});

fn decode(gz: &[u8]) -> anyhow::Result<TimestampModel> {
    let mut tsv = String::new();
    flate2::read::GzDecoder::new(gz).read_to_string(&mut tsv)?;
    TimestampModel::parse(&tsv)
}

/// The built-in model with this name, if there is one.
pub fn built_in(name: &str) -> Option<&'static TimestampModel> {
    MODELS.get(name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimestampModel {
    /// `(block, unix_ms)`, strictly increasing in block, non-decreasing in time.
    knots: Vec<(u64, u64)>,
}

impl TimestampModel {
    pub fn parse(tsv: &str) -> anyhow::Result<Self> {
        let mut knots: Vec<(u64, u64)> = Vec::new();
        for (i, line) in tsv.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut fields = line.split('\t');
            let (Some(block), Some(ms), None) = (fields.next(), fields.next(), fields.next())
            else {
                anyhow::bail!("line {}: expected `block<TAB>unix_ms`", i + 1);
            };
            let knot: (u64, u64) = (block.parse()?, ms.parse()?);
            if let Some(&(prev_block, prev_ms)) = knots.last() {
                anyhow::ensure!(
                    knot.0 > prev_block,
                    "line {}: block {} does not increase",
                    i + 1,
                    knot.0
                );
                anyhow::ensure!(
                    knot.1 >= prev_ms,
                    "line {}: time {} decreases",
                    i + 1,
                    knot.1
                );
            }
            knots.push(knot);
        }
        anyhow::ensure!(knots.len() >= 2, "a model needs at least two knots");
        Ok(Self { knots })
    }

    pub fn first_block(&self) -> u64 {
        self.knots[0].0
    }

    /// Blocks at and above this one are looked up by their recorded timestamps.
    pub fn end_block(&self) -> u64 {
        self.knots[self.knots.len() - 1].0
    }

    /// The model time of `block` in Unix milliseconds, for `first_block() <= block <= end_block()`.
    pub fn millis_at(&self, block: u64) -> Option<u64> {
        if block < self.first_block() || block > self.end_block() {
            return None;
        }
        let i = self.knots.partition_point(|&(b, _)| b <= block);
        let (b0, t0) = self.knots[i - 1];
        if b0 == block {
            return Some(t0);
        }
        let (b1, t1) = self.knots[i];
        let offset = u128::from(t1 - t0) * u128::from(block - b0) / u128::from(b1 - b0);
        Some(t0 + offset as u64)
    }

    /// The model time of `block` floored to the second, in Unix milliseconds.
    fn floored_millis_at(&self, block: u64) -> Option<u64> {
        self.millis_at(block).map(|ms| ms - ms % 1000)
    }

    /// The first block whose model time, floored to the second, is at or after `ts_millis`.
    ///
    /// `None` when no block below `end_block()` qualifies: the lookup then belongs to the
    /// recorded timestamps, from `end_block()` on.
    pub fn first_block_at_or_after(&self, ts_millis: u64) -> Option<u64> {
        let last = self.end_block() - 1;
        if self.floored_millis_at(last)? < ts_millis {
            return None;
        }
        // The floored model time is non-decreasing in block: binary search for the first hit.
        let (mut lo, mut hi) = (self.first_block(), last);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.floored_millis_at(mid)? >= ts_millis {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        Some(lo)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(tsv: &str) -> TimestampModel {
        TimestampModel::parse(tsv).unwrap()
    }

    #[test]
    fn interpolates_between_knots_in_millis() {
        let m = model("# block\tunix_ms\n100\t1000000\n200\t1050000\n");
        assert_eq!(m.millis_at(100), Some(1_000_000));
        assert_eq!(m.millis_at(150), Some(1_025_000));
        assert_eq!(m.millis_at(101), Some(1_000_500));
        assert_eq!(m.millis_at(200), Some(1_050_000));
        assert_eq!(m.millis_at(99), None);
        assert_eq!(m.millis_at(201), None);
    }

    #[test]
    fn a_downtime_is_a_step_between_adjacent_knots() {
        let m = model("0\t0\n10\t4000\n11\t7204000\n21\t7208000\n");
        assert_eq!(m.millis_at(10), Some(4_000));
        assert_eq!(m.millis_at(11), Some(7_204_000));
        // anything in the gap answers with the first block after the restart
        assert_eq!(m.first_block_at_or_after(5_000), Some(11));
        assert_eq!(m.first_block_at_or_after(7_204_000), Some(11));
    }

    #[test]
    fn lookups_compare_whole_seconds() {
        // 400 ms per block: blocks 0..=2 are in second 1000, block 3 starts second 1001
        let m = model("0\t1000000\n10\t1004000\n");
        assert_eq!(m.first_block_at_or_after(1_000_000), Some(0));
        assert_eq!(m.first_block_at_or_after(1_000_001), Some(3));
        assert_eq!(m.first_block_at_or_after(1_001_000), Some(3));
        assert_eq!(m.first_block_at_or_after(1_001_500), Some(5));
        assert_eq!(m.first_block_at_or_after(999_000), Some(0));
    }

    #[test]
    fn the_end_block_belongs_to_the_recorded_timestamps() {
        let m = model("0\t1000000\n10\t1010000\n");
        assert_eq!(m.end_block(), 10);
        assert_eq!(m.first_block_at_or_after(1_009_000), Some(9));
        assert_eq!(m.first_block_at_or_after(1_009_001), None);
        assert_eq!(m.first_block_at_or_after(1_010_000), None);
    }

    #[test]
    fn rejects_unordered_or_malformed_knots() {
        assert!(TimestampModel::parse("0\t10\n0\t20\n").is_err());
        assert!(TimestampModel::parse("0\t10\n5\t9\n").is_err());
        assert!(TimestampModel::parse("0\t10\n").is_err());
        assert!(TimestampModel::parse("0 10\n5 20\n").is_err());
        assert!(TimestampModel::parse("0\t10\t1\n5\t20\n").is_err());
    }

    #[test]
    fn built_in_models_load() {
        for (name, _) in BUILT_IN {
            let m = built_in(name).unwrap();
            assert!(m.end_block() > m.first_block());
        }
        assert!(built_in("no-such-model").is_none());
    }

    #[test]
    fn solana_mainnet_model_joins_the_recorded_times_and_steps_over_the_halts() {
        let m = built_in("solana-mainnet").unwrap();
        assert_eq!(m.first_block(), 0);
        // slot 78,530,776 is recorded at 2021-05-15 17:56:26 UTC
        assert_eq!(m.end_block(), 78_530_776);
        assert_eq!(m.millis_at(78_530_776), Some(1_621_101_386_000));
        assert_eq!(m.first_block_at_or_after(1_621_101_386_000), None);
        // 2020-12-04: last block before the halt at 13:44 UTC, restart at about 19:30 UTC
        let (halt, restart) = (53_180_900, 53_180_905);
        let gap = m.millis_at(restart).unwrap() - m.millis_at(halt).unwrap();
        assert!((5 * 3_600_000..6 * 3_600_000).contains(&gap), "{gap}");
        // 16:00 UTC that day falls inside the halt: the answer is the restart block
        assert_eq!(m.first_block_at_or_after(1_607_097_600_000), Some(restart));
        // 2020-05-27/28: about 13.5 hours
        let gap = m.millis_at(13_334_480).unwrap() - m.millis_at(13_334_463).unwrap();
        assert!((13 * 3_600_000..14 * 3_600_000).contains(&gap), "{gap}");
    }
}
