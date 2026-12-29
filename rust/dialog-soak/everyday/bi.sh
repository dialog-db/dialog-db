# bi.sh SHA : builds and counts the repeated small sync there
set -e
cd /tmp/bi; git checkout -q -f $1; git clean -fdq rust
if grep -rq "enum Pick" rust/dialog-corpus/src; then V=05; else V=06; fi
cp -r /tmp/v051/rust/dialog-remote-fs/src/fs/simulation* rust/dialog-remote-fs/src/fs/
[ $V = 05 ] || { rm -rf rust/dialog-remote-fs/src/fs/simulation*; cp -r /tmp/s1/rust/dialog-remote-fs/src/fs/simulation* rust/dialog-remote-fs/src/fs/; }
sh /tmp/ev/build.sh /tmp/bi $V /tmp/target-v051 bi-$1 || true
tail -n1 /tmp/ev/bbi-$1.log
cd /tmp/ev; TREES=2 APP=plain timeout 200 ./binbi-$1 everyday_tests --nocapture > bi-$1.txt 2>&1 || true
echo "$1 $V $(grep -P 'demand\t(5|6)' bi-$1.txt | cut -f5,6 | tr '\t\n' ' ;')" | tee -a /tmp/ev/bi.res
