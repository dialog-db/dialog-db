# usage: rounds2.sh tree [trace]
S=${S:?the directory holding the worktrees and these files}; T=$1; D=$S/$T/rust/dialog-repository/src
cp $D/stack.rs $S/st.bak; cp $D/helpers.rs $S/hh.bak; cp $S/h.rounds $D/helpers.rs; cp $S/trips_probe.rs $D/stack/trips_probe.rs
grep -q "^mod derived_errors_tests;" $D/stack.rs && sed -i 's/^mod derived_errors_tests;/mod derived_errors_tests;\n#[cfg(test)]\nmod trips_probe;/' $D/stack.rs || printf '\n#[cfg(test)]\nmod trips_probe;\n' >> $D/stack.rs
[ -n "$2" ] && sed -i 's|issued = Some(rounds.answered.len());|issued = Some(rounds.answered.len()); { let t = std::backtrace::Backtrace::force_capture().to_string(); let f: Vec<_> = t.lines().filter(\|l\| l.contains("dialog_") \&\& !l.contains(" at ") \&\& !l.contains("helpers") \&\& !l.contains("dialog_capability")).map(\|l\| l.split("::").skip(1).collect::<Vec<_>>().join("::").replace("::{{closure}}", "")).collect(); println!("READ r{} {}", rounds.answered.len(), f.join(" < ")); }|' $D/helpers.rs
cd $S/$T/rust; find dialog-*/src -name '*.rs' | xargs touch
export CARGO_TARGET_DIR=$S/w-target CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_OPT_LEVEL=0 RUST_MIN_STACK=33554432
cargo test -p dialog-repository --lib --message-format short -- trips_probe --nocapture > $S/rounds-$T$2.log 2>&1
grep -E "TRIPS|error|test result" $S/rounds-$T$2.log | head -90
cp $S/st.bak $D/stack.rs; cp $S/hh.bak $D/helpers.rs; rm $D/stack/trips_probe.rs
