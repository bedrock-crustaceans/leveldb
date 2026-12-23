use crate::support::*;
use bevy_app::App;
use bevy_ecs::prelude::*;
use bevy_leveldb::{Lending, LevelDb, LevelDbPlugin, LevelDbSet, Offload, Ticket};
use bevy_tasks::{AsyncComputeTaskPool, IoTaskPool, TaskPool};
use std::time::{Duration, Instant};

#[derive(Resource, Default)]
struct Outcome(Vec<Option<Vec<u8>>>);

#[derive(Resource)]
struct Pending(Ticket<Option<Vec<u8>>>);

fn collect(
    mut db: ResMut<LevelDb>,
    pending: Option<ResMut<Pending>>,
    mut outcome: ResMut<Outcome>,
) {
    if let Some(mut pending) = pending
        && let Some(result) = db.take(&mut pending.0)
    {
        outcome.0.push(result.unwrap());
    }
}

#[test]
fn repeated_updates_resolve_tickets() {
    let mut app = App::new();
    app.add_plugins(LevelDbPlugin::with_budget(Duration::from_millis(1)));
    app.init_resource::<Outcome>();
    app.add_systems(bevy_app::PreUpdate, collect.after(LevelDbSet));

    let mut db = LevelDb::open_in_memory(small_options()).unwrap();
    for i in 0..400 {
        let ticket = db.put(key(i), value(i));
        db.discard(ticket);
    }
    let flush = db.flush();
    db.discard(flush);
    app.insert_resource(db);

    for _ in 0..2000 {
        app.update();
        if !app.world().resource::<LevelDb>().wants_drive() {
            break;
        }
    }
    let get = app.world_mut().resource_mut::<LevelDb>().get(key(399));
    app.insert_resource(Pending(get));
    for _ in 0..2000 {
        app.update();
        if !app.world().resource::<Outcome>().0.is_empty() {
            break;
        }
    }
    assert_eq!(app.world().resource::<Outcome>().0, vec![Some(value(399))]);

    for _ in 0..2000 {
        app.update();
        if !app.world().resource::<LevelDb>().wants_drive() {
            break;
        }
    }
    assert!(!app.world().resource::<LevelDb>().wants_drive());
}

#[test]
fn jobs_run_on_the_async_compute_pool() {
    AsyncComputeTaskPool::get_or_init(TaskPool::new);
    IoTaskPool::get_or_init(TaskPool::new);
    let mut app = App::new();
    app.add_plugins(LevelDbPlugin::default().with_offload(Offload::TaskPools));

    let mut db = LevelDb::open_in_memory(small_options()).unwrap();
    for i in 0..400 {
        let ticket = db.put(key(i), value(i));
        db.discard(ticket);
    }
    let mut compact = db.compact_range(None, None);
    app.insert_resource(db);

    let mut lent = false;
    let mut done = None;
    let started = Instant::now();
    while done.is_none() {
        app.update();
        let mut db = app.world_mut().resource_mut::<LevelDb>();
        lent |= db.lent_jobs() > 0;
        done = db.take(&mut compact);
        assert!(started.elapsed() < Duration::from_secs(60), "stalled");
        std::thread::sleep(Duration::from_micros(200));
    }
    done.unwrap().unwrap();
    assert!(lent);
    let mut db = app.world_mut().resource_mut::<LevelDb>();
    for i in [0, 199, 399] {
        assert_eq!(get(&mut db, &key(i)), Some(value(i)));
    }
}

#[test]
fn the_plugin_keeps_the_lending_policy_the_user_set() {
    for (offload, set, kept) in [
        (Offload::Frame, Lending::Off, Lending::Off),
        (Offload::Frame, Lending::Jobs, Lending::Jobs),
        (Offload::TaskPools, Lending::Off, Lending::JobsAndIo),
        (Offload::TaskPools, Lending::Jobs, Lending::Jobs),
        (Offload::TaskPools, Lending::Everything, Lending::Everything),
    ] {
        AsyncComputeTaskPool::get_or_init(TaskPool::new);
        IoTaskPool::get_or_init(TaskPool::new);
        let mut db = open_ready(LevelDb::open_in_memory(small_options()).unwrap());
        db.set_lending(set);
        let _write = db.put(b"k", b"v");
        let mut app = App::new();
        app.add_plugins(LevelDbPlugin::default().with_offload(offload));
        app.insert_resource(db);
        app.update();
        let mut db = app.world_mut().resource_mut::<LevelDb>();
        assert_eq!(db.lending(), kept, "{offload:?} {set:?}");

        let _write = db.put(b"k", b"v");
        app.insert_resource(Offload::Frame);
        app.update();
        let after = app.world().resource::<LevelDb>().lending();
        assert_eq!(after, set, "{offload:?} {set:?} back in the frame");
    }
}
