use std::fmt;
use std::ops::{Index, IndexMut};

pub const NUM_LEVELS: usize = 7;

/// A level of the LSM tree. Always below `NUM_LEVELS`.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Level(u8);

const LEVELS: [Level; NUM_LEVELS] = [
    Level(0),
    Level(1),
    Level(2),
    Level(3),
    Level(4),
    Level(5),
    Level(6),
];

impl Level {
    /// The first level, whose files may overlap.
    pub const ZERO: Level = LEVELS[0];

    /// Returns `index` as a level if it is below `NUM_LEVELS`.
    #[allow(clippy::cast_possible_truncation)]
    pub const fn new(index: usize) -> Option<Level> {
        if index < NUM_LEVELS {
            Some(Level(index as u8))
        } else {
            None
        }
    }

    /// Unwraps `Level::new(index)`; for tests that name levels by number.
    #[cfg(test)]
    pub fn of(index: usize) -> Level {
        Level::new(index).expect("level out of range")
    }

    /// The level as a number.
    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }

    /// The level below this one, unless this is the last level.
    pub fn next(self) -> Option<Level> {
        Level::new(self.as_usize().saturating_add(1))
    }

    /// Every level, from level 0 down.
    pub fn all() -> impl Iterator<Item = Level> + Clone {
        LEVELS.into_iter()
    }

    /// This level and every level below it.
    pub fn and_below(self) -> impl Iterator<Item = Level> + Clone {
        LEVELS
            .get(self.as_usize()..)
            .unwrap_or_default()
            .iter()
            .copied()
    }
}

impl fmt::Display for Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// One `T` per level, indexed by `Level`.
#[derive(Clone, Copy, Debug, Default)]
pub struct PerLevel<T>([T; NUM_LEVELS]);

impl<T> PerLevel<T> {
    /// Iterates over the values, from level 0 down.
    pub fn iter(&self) -> std::slice::Iter<'_, T> {
        self.0.iter()
    }

    /// Iterates over `(level, value)` pairs, from level 0 down.
    pub fn iter_levels(&self) -> impl Iterator<Item = (Level, &T)> {
        Level::all().zip(&self.0)
    }
}

#[allow(clippy::indexing_slicing)]
impl<T> Index<Level> for PerLevel<T> {
    type Output = T;

    fn index(&self, level: Level) -> &T {
        &self.0[level.as_usize()]
    }
}

#[allow(clippy::indexing_slicing)]
impl<T> IndexMut<Level> for PerLevel<T> {
    fn index_mut(&mut self, level: Level) -> &mut T {
        &mut self.0[level.as_usize()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_levels_stop_at_the_last_one() {
        let last = Level::of(NUM_LEVELS - 1);
        assert_eq!(Level::new(NUM_LEVELS), None);
        assert_eq!(Level::new(usize::MAX), None);
        assert_eq!(last.next(), None);
        assert_eq!(Level::ZERO.next(), Some(Level::of(1)));
        assert_eq!(last.as_usize(), 6);
    }

    #[test]
    fn test_all_and_and_below_list_levels_in_order() {
        let numbers =
            |levels: Vec<Level>| levels.into_iter().map(Level::as_usize).collect::<Vec<_>>();
        assert_eq!(numbers(Level::all().collect()), [0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(numbers(Level::of(5).and_below().collect()), [5, 6]);
        assert_eq!(numbers(Level::of(6).and_below().collect()), [6]);
    }

    #[test]
    fn test_per_level_indexes_and_pairs_values_with_levels() {
        let mut counts = PerLevel::<usize>::default();
        counts[Level::of(2)] = 5;
        counts[Level::of(6)] += 1;
        let pairs: Vec<(usize, usize)> = counts
            .iter_levels()
            .map(|(level, count)| (level.as_usize(), *count))
            .collect();
        assert_eq!(pairs[2], (2, 5));
        assert_eq!(pairs[6], (6, 1));
        assert_eq!(counts.iter().sum::<usize>(), 6);
        assert_eq!(format!("{}", Level::of(3)), "3");
    }
}
