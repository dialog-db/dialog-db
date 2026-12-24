export CARGO_BUILD_JOBS=2
bash /tmp/claude-0/s/610851845494/scratchpad/sweep.sh footprint sfoot sessions.rs
bash /tmp/claude-0/s/610851845494/scratchpad/sweep.sh dialog-db s1315 sessions.rs
bash /tmp/claude-0/s/610851845494/scratchpad/sweep.sh merge-fix sbase sessions.rs
echo finished
