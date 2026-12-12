use super::*;

#[test]
fn read_sampler_is_deterministic_and_samples_about_once_per_period() {
    let run = |seed| {
        let mut sampler = ReadSampler::new(seed);
        let mut hits = Vec::new();
        for read in 0..4000_u64 {
            if sampler.charge(4096) {
                hits.push(read);
            }
        }
        hits
    };
    assert_eq!(run(7), run(7));
    assert_ne!(run(7), run(8));
    let hits = run(7).len();
    assert!((8..=32).contains(&hits), "{hits} samples in 16 MiB");
}
