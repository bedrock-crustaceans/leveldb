use crate::engine::core::Core;
use crate::property::Property;
use crate::versions::level::Level;

use std::fmt::Write as _;

#[allow(clippy::cast_precision_loss)]
fn megabytes(bytes: usize) -> f64 {
    bytes as f64 / 1_048_576.0
}

#[allow(clippy::cast_precision_loss)]
fn seconds(micros: u64) -> f64 {
    micros as f64 / 1e6
}

impl Core {
    pub(super) fn property(&self, property: Property) -> Option<String> {
        match property {
            Property::NumFilesAtLevel(level) => {
                let level = Level::new(level)?;
                Some(self.versions.current().num_level_files(level).to_string())
            }
            Property::SsTables => Some(self.versions.current().debug_string()),
            Property::Stats => {
                let version = self.versions.current();
                let mut out = String::from(
                    "                               Compactions\n\
                     Level  Files Size(MB) Time(sec) Read(MB) Write(MB)\n\
                     --------------------------------------------------\n",
                );
                for (level, stats) in self.stats.iter_levels() {
                    let files = version.num_level_files(level);
                    if stats.micros > 0 || files > 0 {
                        let _ = writeln!(
                            out,
                            "{:3} {:8} {:8.0} {:9.0} {:8.0} {:9.0}",
                            level,
                            files,
                            megabytes(version.num_level_bytes(level)),
                            seconds(stats.micros),
                            megabytes(stats.read),
                            megabytes(stats.written),
                        );
                    }
                }
                Some(out)
            }
            Property::ApproximateMemoryUsage => {
                let memtables = self.memtables.active.approx_mem_usage()
                    + self
                        .memtables
                        .immutable()
                        .map_or(0, |imm| imm.approx_mem_usage());
                Some((memtables + self.reads.block_usage()).to_string())
            }
            Property::BlockCache => {
                let stats = self.reads.block_stats;
                let lookups = stats.hits + stats.misses;
                #[allow(clippy::cast_precision_loss)]
                let rate = if lookups == 0 {
                    0.0
                } else {
                    stats.hits as f64 * 100.0 / lookups as f64
                };
                Some(format!(
                    "hits {} misses {} hit-rate {:.1}% hit-bytes {} miss-bytes {} usage {} capacity {}",
                    stats.hits,
                    stats.misses,
                    rate,
                    stats.hit_bytes,
                    stats.miss_bytes,
                    self.reads.block_usage(),
                    self.reads.block_capacity(),
                ))
            }
            Property::NumIterators => Some(self.reads.iters.len().to_string()),
            Property::NumSnapshots => Some(self.snapshots.len().to_string()),
            Property::MemtablePins => Some(self.memtables.pin_count().to_string()),
        }
    }
}

#[cfg(test)]
mod tests;
