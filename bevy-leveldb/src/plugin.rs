use crate::db::LevelDb;
use bevy_app::{App, Plugin, PreUpdate};
use bevy_ecs::prelude::*;

use std::time::{Duration, Instant};

/// The frame budget [`LevelDbPlugin`] uses unless told otherwise: 2 ms.
pub const DEFAULT_BUDGET: Duration = Duration::from_millis(2);

/// The set holding the system that drives the [`LevelDb`] resource. Order your systems
/// `.after(LevelDbSet)` to see the results of this frame.
#[derive(SystemSet, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LevelDbSet;

/// How long the system of [`LevelDbPlugin`] may spend advancing compaction per frame.
#[derive(Resource, Clone, Copy, Debug, PartialEq, Eq)]
pub struct LevelDbBudget(pub Duration);

/// Drives the [`LevelDb`] resource in `PreUpdate`, within a time budget, whenever it has work.
///
/// Insert the resource yourself, for instance with [`LevelDb::open`]. The budget bounds the
/// compaction slices of one frame, and a frame overruns it by at most one slice.
#[derive(Clone, Copy, Debug)]
pub struct LevelDbPlugin {
    /// The time per frame the driving system may spend on compaction.
    pub budget: Duration,
}

impl Default for LevelDbPlugin {
    fn default() -> Self {
        LevelDbPlugin {
            budget: DEFAULT_BUDGET,
        }
    }
}

impl LevelDbPlugin {
    /// Creates the plugin with a different per-frame budget.
    #[must_use]
    pub fn with_budget(budget: Duration) -> LevelDbPlugin {
        LevelDbPlugin { budget }
    }

    #[allow(clippy::needless_pass_by_value)]
    fn drive(mut db: ResMut<LevelDb>, budget: Res<LevelDbBudget>) {
        db.drive(Instant::now() + budget.0);
    }
}

fn has_work(db: Option<Res<LevelDb>>) -> bool {
    db.is_some_and(|db| db.wants_drive())
}

impl Plugin for LevelDbPlugin {
    fn build(&self, app: &mut App) {
        app.insert_resource(LevelDbBudget(self.budget));
        app.add_systems(PreUpdate, Self::drive.in_set(LevelDbSet).run_if(has_work));
    }
}
