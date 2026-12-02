const READ_BYTES_PERIOD: u64 = 1 << 20;

/// Decides which reads are sampled for seek compaction: about one per `READ_BYTES_PERIOD` bytes
/// read. The period is drawn from a generator seeded by the caller, so the same seed and reads
/// give the same samples.
pub(super) struct ReadSampler {
    state: u64,
    byte_count: isize,
}

impl ReadSampler {
    pub(super) fn new(seed: u64) -> ReadSampler {
        let mut sampler = ReadSampler {
            state: seed,
            byte_count: 0,
        };
        sampler.byte_count = sampler.period();
        sampler
    }

    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn period(&mut self) -> isize {
        isize::try_from(self.next() % (2 * READ_BYTES_PERIOD))
            .expect("the period is far below isize::MAX")
    }

    /// Counts `len` bytes read against the current period and returns whether this read is the
    /// one to sample.
    pub(super) fn charge(&mut self, len: usize) -> bool {
        self.byte_count = self
            .byte_count
            .saturating_sub(isize::try_from(len).unwrap_or(isize::MAX));
        if self.byte_count >= 0 {
            return false;
        }
        while self.byte_count < 0 {
            self.byte_count += self.period();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_sampler_is_deterministic_and_samples_about_once_per_period() {
        let run = |seed| {
            let mut sampler = ReadSampler::new(seed);
            let mut hits = Vec::new();
            for read in 0..4000_u64 {
                if sampler.charge(4096) {
                    hits.push(read);
                }
            }
            hits
        };
        assert_eq!(run(7), run(7));
        assert_ne!(run(7), run(8));
        let hits = run(7).len();
        assert!((8..=32).contains(&hits), "{hits} samples in 16 MiB");
    }
}
