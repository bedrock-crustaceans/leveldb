use crate::db::{Lending, LevelDb};
use crate::runner::JobRunner;
use bevy_app::{App, Plugin, PreUpdate};
use bevy_ecs::prelude::*;
use bevy_tasks::{AsyncComputeTaskPool, IoTaskPool};

use std::time::{Duration, Instant};

/// The frame budget [`LevelDbPlugin`] uses unless told otherwise: 2 ms.
pub const DEFAULT_BUDGET: Duration = Duration::from_millis(2);

/// The set holding the system that drives the [`LevelDb`] resource. Order your systems
/// `.after(LevelDbSet)` to see the results of this frame.
#[derive(SystemSet, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LevelDbSet;

/// How long the system of [`LevelDbPlugin`] may spend on the database per frame.
#[derive(Resource, Clone, Copy, Debug, PartialEq, Eq)]
pub struct LevelDbBudget(pub Duration);

/// Where [`LevelDbPlugin`] runs flushes, compactions and the slow file operations.
#[derive(Resource, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Offload {
    /// Everything runs in the driving system within the frame budget. One fsync or disk read can
    /// overrun it. Work that a policy set with [`LevelDb::set_lending`] lends is yours to run.
    #[default]
    Frame,
    /// Flushes and compactions run as tasks on the [`AsyncComputeTaskPool`], yielding after every
    /// slice, lent with [`LevelDb::lend_job`]. Syncs, opens, listings, disk reads and table writes
    /// run as tasks on the [`IoTaskPool`], lent with [`LevelDb::lend_io`], each blocking its pool
    /// thread for one file operation. The frame keeps log and MANIFEST appends, closes and block
    /// decodes, so a disk read answers a frame or two later than with [`Frame`](Offload::Frame).
    /// Falls back to [`Frame`](Offload::Frame) while either pool is not initialized.
    ///
    /// This sets [`Lending::JobsAndIo`] on a database whose policy is [`Lending::Off`]. A policy you
    /// set yourself stays, and the pools run what it lends.
    TaskPools,
}

/// Drives the [`LevelDb`] resource in `PreUpdate`, within a time budget, whenever it has work.
///
/// Insert the resource yourself, for instance with [`LevelDb::open`]. A frame overruns the budget by
/// at most one item, a job slice or a file operation. With [`Offload::TaskPools`] the slow work runs
/// as tasks instead.
#[derive(Clone, Copy, Debug)]
pub struct LevelDbPlugin {
    /// The time per frame the driving system may spend.
    pub budget: Duration,
    /// Where flushes, compactions and the slow file operations run.
    pub offload: Offload,
}

impl Default for LevelDbPlugin {
    fn default() -> Self {
        LevelDbPlugin {
            budget: DEFAULT_BUDGET,
            offload: Offload::Frame,
        }
    }
}

impl LevelDbPlugin {
    /// Creates the plugin with a different per-frame budget.
    #[must_use]
    pub fn with_budget(budget: Duration) -> LevelDbPlugin {
        LevelDbPlugin {
            budget,
            ..LevelDbPlugin::default()
        }
    }

    /// Sets where flushes, compactions and the slow file operations run.
    #[must_use]
    pub fn with_offload(mut self, offload: Offload) -> LevelDbPlugin {
        self.offload = offload;
        self
    }

    #[allow(clippy::needless_pass_by_value)]
    fn drive(
        mut db: ResMut<LevelDb>,
        budget: Res<LevelDbBudget>,
        offload: Res<Offload>,
        mut warned: Local<bool>,
        mut raised: Local<bool>,
    ) {
        let wanted = *offload == Offload::TaskPools;
        let pools = AsyncComputeTaskPool::try_get()
            .zip(IoTaskPool::try_get())
            .filter(|_| wanted);
        if wanted && pools.is_none() && !*warned {
            *warned = true;
            tracing::warn!(
                "Offload::TaskPools is set but the AsyncComputeTaskPool or IoTaskPool is not initialized; everything runs in the frame"
            );
        }
        let mut policy = db.lending();
        if pools.is_some() && policy == Lending::Off {
            policy = Lending::JobsAndIo;
            *raised = true;
        } else if !wanted && std::mem::take(&mut *raised) && policy == Lending::JobsAndIo {
            policy = Lending::Off;
        }
        db.set_lending(if wanted && pools.is_none() {
            Lending::Off
        } else {
            policy
        });
        lend(&mut db, pools);
        let now = Instant::now();
        db.drive(now.checked_add(budget.0).unwrap_or(now));
        lend(&mut db, pools);
        db.set_lending(policy);
    }
}

fn lend(db: &mut LevelDb, pools: Option<(&AsyncComputeTaskPool, &IoTaskPool)>) {
    let Some((compute, io)) = pools else {
        return;
    };
    while let Some(runner) = db.lend_job() {
        compute.spawn(run(runner)).detach();
    }
    while let Some(runner) = db.lend_io() {
        io.spawn(async move { runner.run() }).detach();
    }
}

async fn run(mut runner: JobRunner) {
    while runner.step() {
        futures_lite::future::yield_now().await;
    }
}

fn has_work(db: Option<Res<LevelDb>>) -> bool {
    db.is_some_and(|db| db.wants_drive())
}

impl Plugin for LevelDbPlugin {
    fn build(&self, app: &mut App) {
        app.insert_resource(LevelDbBudget(self.budget));
        app.insert_resource(self.offload);
        app.add_systems(PreUpdate, Self::drive.in_set(LevelDbSet).run_if(has_work));
    }
}
