//! Review of #2404: how long symmetrical rules take, and what is refused.
//!
//! Build with `sh build.sh` (README.md), then
//!   SHAPE=ring N=200 /home/user/target-pr/release/zz_time
//! Compiles the rule in `WRITINGS` writings (default 1), and says the time and
//! the identity or the refusal of each. `STACK` is the thread's stack in KiB.
//! `BODY=1` reads the rule from a stored body, as a replica reads a peer's.


use std::time::Instant;

use dialog_query::DeductiveRule;
use dialog_query::rule::DeduceDescriptor;
use serde_json::{Value, json};

struct Random(u64);
impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % bound as u64) as usize
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            let other = self.below(at + 1);
            items.swap(at, other);
        }
    }
}

/// The edges of a graph of about `n` variables.
fn edges(shape: &str, n: usize) -> (usize, Vec<(usize, usize)>) {
    let side = (n as f64).sqrt().round() as usize;
    let both = |list: Vec<(usize, usize)>| list.iter().flat_map(|&(a, b)| [(a, b), (b, a)]).collect::<Vec<_>>();
    let pairs = || (0..n).flat_map(|a| (a + 1..n).map(move |b| (a, b)));
    match shape {
        "ring" => (n, (0..n).map(|at| (at, (at + 1) % n)).collect()),
        "ring2" => (n, both((0..n).map(|at| (at, (at + 1) % n)).collect())),
        "chain" => (n, (1..n).map(|at| (at - 1, at)).collect()),
        "rings6" => (n, (0..n).map(|at| (at, at / 6 * 6 + (at + 1) % 6)).filter(|it| it.1 < n).collect()),
        "complete" => (n, both(pairs().collect())),
        "bipartite" => (2 * n, (0..n).flat_map(|a| (0..n).map(move |b| (a, n + b))).collect()),
        "pairs" => (2 * n, (0..n).map(|at| (2 * at, 2 * at + 1)).collect()),
        // The torus of side * side.
        "grid" => (side * side, both((0..side * side).flat_map(|at| {
            let (row, column) = (at / side, at % side);
            [(at, row * side + (column + 1) % side), (at, (row + 1) % side * side + column)]
        }).collect())),
        // Two in one row or one column: strongly regular.
        "rook" => (side * side, (0..side * side).flat_map(|a| (0..side * side).map(move |b| (a, b)))
            .filter(|&(a, b)| a != b && (a / side == b / side || a % side == b % side)).collect()),
        // The Paley graph: strongly regular, n a prime that is 1 modulo 4.
        "paley" => {
            let squares: Vec<usize> = (1..n).map(|at| at * at % n).collect();
            (n, pairs().filter(|(a, b)| squares.contains(&(b - a))).flat_map(|(a, b)| [(a, b), (b, a)]).collect())
        }
        // The Paley tournament, n a prime that is 3 modulo 4.
        "tournament" => {
            let squares: Vec<usize> = (1..n).map(|at| at * at % n).collect();
            (n, (0..n).flat_map(|a| (0..n).map(move |b| (a, b))).filter(|&(a, b)| squares.contains(&((n + b - a) % n))).collect())
        }
        // The Latin square graph of the numbers modulo `side`, or of a square
        // drawn at random from it by swaps of rows, columns and signs.
        "latin" => (side * side, (0..side * side).flat_map(|a| (0..side * side).map(move |b| (a, b)))
            .filter(|&(a, b)| a != b && (a / side == b / side || a % side == b % side
                || (a / side + a % side) % side == (b / side + b % side) % side)).collect()),
        // A random graph in which every variable has three neighbours.
        "cubic" | "cubics" => {
            let mut random = Random(5);
            let size = if shape == "cubic" { n } else { 8 };
            let mut list = Vec::new();
            for part in 0..n / size {
                loop {
                    let mut ends: Vec<usize> = (0..3 * size).map(|at| at / 3).collect();
                    random.shuffle(&mut ends);
                    let some: Vec<(usize, usize)> = ends.chunks(2).filter(|it| it.len() == 2).map(|it| (it[0], it[1])).collect();
                    let fine = some.iter().enumerate().all(|(at, &(a, b))| a != b
                        && !some[..at].contains(&(a, b)) && !some[..at].contains(&(b, a)));
                    if fine {
                        list.extend(some.into_iter().map(|(a, b)| (part * size + a, part * size + b)));
                        break;
                    }
                }
            }
            (n / size * size, both(list))
        }
        // The hypercube of the least dimension that holds n.
        "cube" => {
            let d = n.next_power_of_two().trailing_zeros();
            (1 << d, (0..1usize << d).flat_map(|a| (0..d).map(move |b| (a, a ^ (1 << b)))).collect())
        }
        // Cai, Fürer and Immerman's gadgets over a cubic graph (a ladder closed
        // in a ring): refining tells nothing apart until many are tried.
        "cfi" => {
            let rungs = n;
            let base: Vec<(usize, usize)> = (0..rungs).flat_map(|at| {
                let next = (at + 1) % rungs;
                [(2 * at, 2 * next), (2 * at + 1, 2 * next + 1), (2 * at, 2 * at + 1)]
            }).collect();
            let mut next = 0;
            let mut fresh = || { next += 1; next - 1 };
            let ports: Vec<Vec<[usize; 2]>> = (0..2 * rungs).map(|_| (0..3).map(|_| [fresh(), fresh()]).collect()).collect();
            let mut list = Vec::new();
            for port in &ports {
                for even in [[0, 0, 0], [0, 1, 1], [1, 0, 1], [1, 1, 0]] {
                    let middle = fresh();
                    for (port, bit) in port.iter().zip(even) {
                        list.push((middle, port[bit]));
                    }
                }
            }
            let mut used = vec![0; 2 * rungs];
            for (a, b) in base {
                let (one, other) = (ports[a][used[a]], ports[b][used[b]]);
                used[a] += 1;
                used[b] += 1;
                list.extend([(one[0], other[0]), (one[1], other[1]), (other[0], one[0]), (other[1], one[1])]);
            }
            (next, list)
        }
        other => panic!("{other}"),
    }
}

fn written(shape: &str, n: usize, random: &mut Random) -> Value {
    let v = |name: &str| json!({"?": {"name": name}});
    let read = |name: &str, of: Value, is: Value| json!({"assert": {"the": {"symbol:": name}, "cardinality": "many"}, "where": {"of": of, "is": is}});
    let head = |is: Value| json!([{"attribute": {"the": "out/x", "cardinality": "many"}, "of": v("this"), "is": is}]);
    let mut when = vec![read("log/v", v("this"), v("v"))];
    let mut is = v("v");
    let names = |count: usize, random: &mut Random| {
        let mut names: Vec<String> = (0..count).map(|at| format!("a{at}")).collect();
        random.shuffle(&mut names);
        names
    };
    match shape {
        "quotients" => {
            let names = names(2 * n, random);
            when.push(read("log/n", v("this"), v("v")));
            for at in 0..n {
                let (one, other) = (v(&names[2 * at]), v(&names[2 * at + 1]));
                when.push(read("log/ns", v("this"), one.clone()));
                when.push(json!({"assert": "math/quotient", "where": {"of": v("v"), "by": one, "is": other}}));
            }
        }
        "alike" => {
            for name in names(n, random) {
                when.push(read("log/ns", v("this"), v(&name)));
                when.push(read("log/ms", v("this"), v(&name)));
            }
        }
        "set" | "setring" => {
            let names = names(n, random);
            let mut members: Vec<Value> = (0..n).map(|at| match shape {
                "set" => v(&names[at]),
                _ => json!({"tuple": [v(&names[at]), v(&names[(at + 1) % n])]}),
            }).collect();
            random.shuffle(&mut members);
            is = json!({"match": {"members": members}});
            when.extend(names.iter().map(|name| read("log/kept", json!({"?": {}}), v(name))));
        }
        "fields" => {
            let names = names(n, random);
            let mut with = serde_json::Map::new();
            let mut bound = serde_json::Map::new();
            bound.insert("this".into(), v("this"));
            for (at, name) in names.iter().enumerate() {
                with.insert(format!("f{at}"), json!({"the": "log/a", "cardinality": "many"}));
                bound.insert(format!("f{at}"), v(name));
            }
            when.push(json!({"assert": {"with": with}, "where": bound}));
            when.extend(names.iter().map(|name| read("log/kept", json!({"?": {}}), v(name))));
        }
        _ => {
            let (count, edges) = edges(shape, n);
            let names = names(count, random);
            when.extend(edges.iter().map(|(a, b)| read("log/to", v(&names[*a]), v(&names[*b]))));
        }
    }
    random.shuffle(&mut when);
    json!({"deduce": head(is), "when": when})
}

fn env(name: &str, or: usize) -> usize {
    std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or)
}


fn main() {
    let shape = std::env::var("SHAPE").unwrap_or("ring".into());
    let (n, writings, stack) = (env("N", 20), env("WRITINGS", 1), env("STACK", 8192));
    std::thread::Builder::new().stack_size(stack * 1024).spawn(move || {
        let mut random = Random(env("SEED", 1) as u64);
        for _ in 0..writings {
            let written = written(&shape, n, &mut random);
            let premises = written["when"].as_array().unwrap().len();
            if env("BODY", 0) == 1 {
                let body = serde_ipld_dagcbor::to_vec(&json!({"format": 6, "rule": written})).unwrap();
                println!("a body of {} bytes", body.len());
                let start = Instant::now();
                let what = DeductiveRule::decode(&body).map(|it| it.this().to_string());
                println!("{shape} n={n} read in {:.3}s {what:?}", start.elapsed().as_secs_f64());
                continue;
            }
            let rule: DeduceDescriptor = serde_json::from_value(written).unwrap();
            let start = Instant::now();
            let what = match rule.compile() {
                Ok(rule) => rule.this().to_string(),
                Err(error) => format!("REFUSED {error}").chars().take(90).collect(),
            };
            let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
            let memory: String = status.lines().filter(|it| it.starts_with("VmHWM")).collect();
            println!("{shape} n={n} premises={premises} {:.3}s {what} {memory}", start.elapsed().as_secs_f64());
        }
    }).unwrap().join().unwrap();
}
