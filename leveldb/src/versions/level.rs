pub const NUM_LEVELS: usize = 7;

/// A level of the LSM tree. Always below `NUM_LEVELS`.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct Level(u8);

impl Level {
    /// The first level, whose files may overlap.
    pub const ZERO: Level = Level(0);

    /// Returns `level` if it is below `NUM_LEVELS`.
    #[allow(clippy::cast_possible_truncation)]
    pub const fn new(level: usize) -> Option<Level> {
        if level < NUM_LEVELS {
            Some(Level(level as u8))
        } else {
            None
        }
    }

    /// Unwraps `Level::new(level)`; for tests that name levels by number.
    #[cfg(test)]
    pub fn of(level: usize) -> Level {
        Level::new(level).expect("level out of range")
    }

    /// The level as a number.
    pub const fn as_usize(self) -> usize {
        self.0 as usize
    }

    /// The level below this one, unless this is the last level.
    pub const fn next(self) -> Option<Level> {
        Level::new(self.as_usize() + 1)
    }

    /// Every level, from level 0 down.
    pub fn all() -> impl Iterator<Item = Level> {
        Level::ZERO.and_below()
    }

    /// This level and every level below it.
    pub fn and_below(self) -> impl Iterator<Item = Level> {
        (self.as_usize()..NUM_LEVELS).filter_map(Level::new)
    }
}

impl std::fmt::Display for Level {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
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
        Level::all().zip(self.0.iter())
    }
}

#[allow(clippy::indexing_slicing)]
impl<T> std::ops::Index<Level> for PerLevel<T> {
    type Output = T;

    fn index(&self, level: Level) -> &T {
        &self.0[level.as_usize()]
    }
}

#[allow(clippy::indexing_slicing)]
impl<T> std::ops::IndexMut<Level> for PerLevel<T> {
    fn index_mut(&mut self, level: Level) -> &mut T {
        &mut self.0[level.as_usize()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_types_level_is_bounded() {
        assert_eq!(Some(6), Level::new(NUM_LEVELS - 1).map(Level::as_usize));
        assert_eq!(None, Level::new(NUM_LEVELS));
        assert_eq!(None, Level::new(9));
        assert_eq!(Some(Level::of(1)), Level::ZERO.next());
        assert_eq!(None, Level::of(NUM_LEVELS - 1).next());
        assert_eq!(NUM_LEVELS, Level::all().count());
        assert_eq!(
            vec![5, 6],
            Level::of(5)
                .and_below()
                .map(Level::as_usize)
                .collect::<Vec<_>>()
        );
    }
}
