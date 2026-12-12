/// Which way a cursor moves through its entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Forward,
    Backward,
}

/// Where a cursor lands in a newly entered run of entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Landing {
    Seek,
    First,
    Last,
}

impl Direction {
    pub(crate) fn landing(self) -> Landing {
        match self {
            Direction::Forward => Landing::First,
            Direction::Backward => Landing::Last,
        }
    }
}
