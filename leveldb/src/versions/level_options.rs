use crate::util::cmp::KeyOrder;
use crate::versions::level::Level;

/// What shaping the levels of a database needs from its options.
#[derive(Clone)]
pub struct LevelOptions {
    pub(crate) cmp: KeyOrder,
    pub(crate) max_file_size: usize,
    pub(crate) l0_compaction_trigger: usize,
    pub(crate) level_base_bytes: usize,
    pub(crate) level_size_multiplier: usize,
}

impl LevelOptions {
    /// How many bytes level `level` may hold before it is due for a size compaction.
    #[allow(clippy::cast_precision_loss)]
    pub(crate) fn target_bytes(&self, level: Level) -> f64 {
        (1..level.as_usize()).fold(self.level_base_bytes as f64, |bytes, _| {
            bytes * self.level_size_multiplier as f64
        })
    }
}
