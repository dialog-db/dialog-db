cd /home/user/tools; mkdir -p out
for s in 3 4 5 6; do SEED=$s RULES=24000 MAXV=6 DUMP=out/pr-$s.tsv timeout 900 /home/user/target-pr/release/zz_random > out/pr-$s.txt 2>&1; done
SEED=7 RULES=16000 MAXV=5 NUMBERS=1 timeout 900 /home/user/target-pr/release/zz_random > out/pr-numbers.txt 2>&1
SEED=7 RULES=8000 MAXV=5 NUMBERS=1 timeout 900 /home/user/target-base/release/zz_random > out/base-numbers.txt 2>&1
echo DONE > out/done
