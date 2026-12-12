use super::*;

#[test]
fn levels_stop_at_the_last_one() {
    let last = Level::of(NUM_LEVELS - 1);
    assert_eq!(Level::new(NUM_LEVELS), None);
    assert_eq!(Level::new(usize::MAX), None);
    assert_eq!(last.next(), None);
    assert_eq!(Level::ZERO.next(), Some(Level::of(1)));
    assert_eq!(last.as_usize(), 6);
}

#[test]
fn all_and_and_below_list_levels_in_order() {
    let numbers = |levels: Vec<Level>| levels.into_iter().map(Level::as_usize).collect::<Vec<_>>();
    assert_eq!(numbers(Level::all().collect()), [0, 1, 2, 3, 4, 5, 6]);
    assert_eq!(numbers(Level::of(5).and_below().collect()), [5, 6]);
    assert_eq!(numbers(Level::of(6).and_below().collect()), [6]);
}

#[test]
fn per_level_indexes_and_pairs_values_with_levels() {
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
