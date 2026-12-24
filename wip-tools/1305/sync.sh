S=/tmp/claude-0/s/610851845494/scratchpad
for w in probe-main probe-integration; do cd /home/user/$w; git checkout -q -- .; git clean -fdq rust; done; cd /home/user/probe-integration; git checkout -q --detach 616148a167f534538708bc6f27a10791605e0afb
cd /home/user/footprint; H=$(git rev-parse HEAD); git diff HEAD > $S/wt.patch; cd /home/user/probe-main; git checkout -q --detach $H; [ -s $S/wt.patch ] && git apply $S/wt.patch
python3 $S/setup.py probe-main new; python3 $S/variants.py;  python3 $S/setup.py probe-integration base

sed -i 's/#\[cfg(zz_alone)\]//' /home/user/probe-main/rust/dialog-repository/src/repository/branch/unused_rules_tests/zzw.rs
