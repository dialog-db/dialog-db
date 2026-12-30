//! Compares the ranges a live query watches before and after #2629.
//! `scope SEEDS STEPS`: random additions and removals, every answer compared.
//! `src/old.rs` and `src/new.rs` are `differential/scope.rs` at 1c8fb4927 and
//! da8f67e63 without their tests.
#![allow(dead_code)]
#[allow(clippy::all)] mod new;
#[allow(clippy::all)] mod old;
pub trait Key: Clone + Ord + AsRef<[u8]> + std::fmt::Debug {}
impl Key for Vec<u8> {}

struct Dice(u64);
impl Dice {
    fn up_to(&mut self, n: u64) -> u64 { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 >> 11) % n }
}
fn main() {
    let mut args = std::env::args().skip(1).map(|it| it.parse::<u64>().unwrap());
    if std::env::args().nth(1).as_deref() == Some("0") { args.next(); return time(args.next().unwrap()); }
    if std::env::args().nth(1).as_deref() == Some("1") && std::env::args().len() == 4 { args.next(); return swing(args.next().unwrap(), args.next().unwrap()); }
    let (seeds, steps) = (args.next().unwrap(), args.next().unwrap());
    let (mut asked, mut runs, mut wide, mut removed) = (0u64, 0usize, 0u64, 0usize);
    for seed in 1..=seeds {
        let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let space = [20_000, 400_000, 4_000_000, 4_000_000_000][dice.up_to(4) as usize];
        let order = dice.up_to(4);
        // Keys of several lengths, so that one may be the beginning of another.
        let long = dice.up_to(2) == 0;
        let key = |dice: &mut Dice, at: u64| -> Vec<u8> {
            let mut key = (at as u32).to_be_bytes().to_vec();
            if long { key.extend(std::iter::repeat_n(dice.up_to(2) as u8 * 255, dice.up_to(3) as usize)); }
            key
        };
        let (mut a, mut b) = (old::KeyRanges::<Vec<u8>>::new(), new::KeyRanges::<Vec<u8>>::new());
        for step in 0..steps {
            let start = match order { 0 => step * space / steps, 1 => (steps - step) * space / steps, _ => dice.up_to(space) };
            // Now and then one over several runs, seldom one over half of all.
            let len = match dice.up_to(steps.max(3000) * 2) { 0 => dice.up_to(space / 2), 1..=5 => dice.up_to(space / 8 + 1), 6..=30 => dice.up_to(space / 100 + 1), 31..=1500 => 0, n if n % 2 == 0 => 0, _ => dice.up_to(space / steps / 4 + 2) };
            // Often a border of a range that is held: the last or first of one.
            let (mut from, mut to) = (key(&mut dice, start), key(&mut dice, start + len));
            if dice.up_to(4) == 0 && a.len() > 0 {
                let at = dice.up_to(a.len() as u64) as usize;
                let (s, e) = a.iter().nth(at).unwrap();
                let (s, e) = (s.clone(), e.clone());
                // Up to the start of one a few places on, or of the next run's.
                let reach = if dice.up_to(40) == 0 { 700 } else { 3 };
                let far = at + dice.up_to(reach) as usize;
                let on = a.iter().nth(far).map_or(e.clone(), |it| it.0.clone());
                match dice.up_to(5) {
                    0 => { from = e; to = on }
                    1 => { from = s.clone(); to = s }
                    2 => { from = s; to = e }
                    3 => { from = e.clone(); from.push(0); to = from.clone() }
                    _ => { from = e; from.push(0); to = on }
                }
            }
            let range = from.clone()..=to.clone();
            assert_eq!(a.contains_range(&range), b.contains_range(&range), "{seed} {step}");
            if dice.up_to(400) == 0 {
                let (x, y) = (a.remove_within(&range), b.remove_within(&range));
                assert_eq!(x, y, "{seed} {step} removed");
                removed += x;
            } else {
                assert_eq!(a.insert(range.clone()), b.insert(range), "{seed} {step} changed");
            }
            for _ in 0..3 {
                let at = dice.up_to(space + 2);
                let low = key(&mut dice, at);
                let probe = match dice.up_to(3) { 0 => from.clone(), 1 => to.clone(), _ => low };
                assert_eq!(a.contains(&probe), b.contains(&probe), "{seed} {step}");
                let more = at + dice.up_to(200);
                let high = key(&mut dice, more);
                assert_eq!(a.intersects(&probe, Some(&high)), b.intersects(&probe, Some(&high)), "{seed} {step}");
                assert_eq!(a.intersects(&probe, None), b.intersects(&probe, None), "{seed} {step}");
                asked += 3;
            }
            b.form();
            if step % 97 == 0 || step + 1 == steps {
                assert!(a.iter().eq(b.iter()), "{seed} {step} ranges");
                assert_eq!((a.len(), a.is_empty()), (b.len(), b.is_empty()));
                let copy = b.clone();
                assert!(copy.iter().eq(b.iter()));
                runs = runs.max(b.len());
            }
        }
        wide += u64::from(b.len() > 1024);
        let whole = Vec::new()..=vec![255u8; 9];
        assert_eq!(a.remove_within(&whole), b.remove_within(&whole));
        assert!(b.is_empty() && b.len() == 0 && !b.contains(&[1]) && !b.intersects(&[0], None));
    }
    println!("{seeds} sets, {} steps, {asked} questions, most ranges {runs}, {wide} sets over four runs, {removed} removed", seeds * steps);
}

/// `scope 0 COUNT`: how long COUNT additions and searches take.
fn time(count: u64) {
    macro_rules! each { ($which:ident, $name:expr) => { for (order, name) in ["rising", "falling", "no order"].iter().enumerate() {
        let mut dice = Dice(7);
        let keys: Vec<Vec<u8>> = (0..count).map(|at| (match order { 0 => 2 * at, 1 => 2 * (count - at), _ => dice.up_to(1 << 31) } as u32).to_be_bytes().to_vec()).collect();
        let mut set = $which::KeyRanges::new();
        let start = std::time::Instant::now();
        for key in &keys { set.insert(key.clone()..=key.clone()); }
        let added = start.elapsed();
        let start = std::time::Instant::now();
        let found = keys.iter().filter(|key| set.contains(key)).count();
        println!("{} {name}: {} ranges added in {added:.0?}, {found} found in {:.0?}", $name, set.len(), start.elapsed());
    } } }
    each!(old, "before"); each!(new, "after ");
}

/// `scope 1 SEEDS STEPS`: sets that grow past one run and shrink back, compared whole at every step.
fn swing(seeds: u64, steps: u64) {
    let (mut crossed, mut back, mut widest, mut emptied) = (0u64, 0u64, 0, 0u64);
    for seed in 1..=seeds {
        let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let space = [3_000, 40_000, 4_000_000][dice.up_to(3) as usize];
        let order = dice.up_to(4);
        let key = |at: u64| (at as u32).to_be_bytes().to_vec();
        let (mut a, mut b) = (old::KeyRanges::<Vec<u8>>::new(), new::KeyRanges::<Vec<u8>>::new());
        let (mut grows, mut turn, mut next) = (true, 300, 0);
        for step in 0..steps {
            let was = b.form();
            if grows {
                next = (next + 2 + dice.up_to(3)) % space;
                let at = match order { 0 => next, 1 => space - next, _ => dice.up_to(space) };
                let range = key(at)..=key(at + dice.up_to(2));
                assert_eq!(a.insert(range.clone()), b.insert(range), "{seed} {step}");
                if a.len() as u64 >= turn { grows = false; turn = dice.up_to(280); }
            } else {
                let held = a.len() as u64;
                let from = match dice.up_to(5) { 0 => 0, 1 => 255.min(held - 1), 2 => 256.min(held - 1), _ => dice.up_to(held) };
                let many = [1, 2, 128, 256, 257, held][dice.up_to(6) as usize];
                let to = (from + dice.up_to(many) ).min(held - 1);
                let ends = |at: u64| { let (s, e) = a.iter().nth(at as usize).unwrap(); (s.clone(), e.clone()) };
                let ((s, se), (es, e)) = (ends(from), ends(to));
                let range = match dice.up_to(4) { 0 => s..=es, 1 if se <= e => se..=e, _ => s..=e };
                if dice.up_to(2) == 0 { assert_eq!(a.remove_within(&range), b.remove_within(&range), "{seed} {step}"); }
                else { assert_eq!(a.insert(range.clone()), b.insert(range), "{seed} {step}"); }
                if a.len() as u64 <= turn { grows = true; turn = 250 + dice.up_to(800); next = 0; }
                emptied += u64::from(a.is_empty());
            }
            let now = b.form();
            crossed += u64::from(was == 1 && now > 1); back += u64::from(was > 1 && now == 1); widest = widest.max(now);
            assert!(a.iter().eq(b.iter()), "{seed} {step} ranges");
            assert_eq!((a.len(), a.is_empty()), (b.len(), b.is_empty()));
            for _ in 0..4 {
                let at = if a.len() > 0 && dice.up_to(2) == 0 { let n = dice.up_to(a.len() as u64) as usize; let (s, e) = a.iter().nth(n).unwrap(); if n % 2 == 0 { s.clone() } else { e.clone() } } else { key(dice.up_to(space + 9)) };
                let high = key(dice.up_to(space + 9));
                assert_eq!(a.contains(&at), b.contains(&at));
                assert_eq!(a.intersects(&at, None), b.intersects(&at, None));
                assert_eq!(a.intersects(&at, Some(&high)), b.intersects(&at, Some(&high)));
                let range = at..=high;
                assert_eq!(a.contains_range(&range), b.contains_range(&range));
            }
        }
    }
    println!("{seeds} sets, {} steps: {crossed} times past one run, {back} times back to one, {emptied} times empty, widest {widest} runs", seeds * steps);
}
