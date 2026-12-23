#![allow(clippy::all, clippy::pedantic)]

mod direct;
mod fs;
mod knobs;
mod model;
mod regressions;
mod rng;
mod runner;
mod scenarios;
mod simulator;
mod trace;

use bytes::Bytes;
use leveldb::Comparator;
use leveldb::cursor::Bounds;
use leveldb::engine::{
    Engine, FileId, Input, IoDone, IoId, IoRequest, IoResult, IterId, IterStep, Job, JobKind,
    JobReport, JobStep, OpId, Output, Request, Response, Snapshot, Status, Time, WorkId,
};
use leveldb::maintenance::{Destroy, Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
use leveldb::{Durability, Error, ErrorKind, Options, Property, ReadOptions, WriteBatch};
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Bound;
use std::rc::Rc;
use std::time::Duration;

pub use direct::*;
pub use fs::*;
pub use knobs::*;
pub use model::*;
pub use rng::*;
pub use runner::*;
pub use scenarios::*;
pub use simulator::*;
pub use trace::*;

#[test]
fn sim() {
    run_sim();
}

#[test]
fn sim2() {
    install_hook();
    let scen = std::env::var("SIM2_SCEN").unwrap_or_else(|_| "all".into());
    let all = scen == "all";
    if all || scen == "cycles" {
        run_scen("cycles", scen_cycles);
    }
    if all || scen == "faults" {
        run_scen("faults", scen_faults);
    }
    if all || scen == "multi" {
        run_scen("multi", scen_multi);
    }
    if all || scen == "repair" {
        run_scen("repair", scen_repair);
    }
    if all || scen == "destroy" {
        run_scen("destroy", scen_destroy);
    }
}
