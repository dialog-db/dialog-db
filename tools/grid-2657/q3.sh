cd /tmp/claude-0/s/885255843343/scratchpad/grid
rep(){ cut -c1-200 $1/$3.txt; python3 -I versus.py $1 $2 $3 | cut -c1-230; python3 -I split.py $1 $2 $3; python3 -I per.py $1 $3; python3 -I odd.py $1 $3; }
while pgrep -f "t.sh synced" >/dev/null; do sleep 2; done
bash build.sh 07 40 grid07s > b07s.txt 2>&1
grep -q "cure: [1-9]" b07s.txt || { echo "no cure in it"; exit 1; }
GRID_SIDE=from bash all.sh two ./grid07s cureside > side.run 2>&1; rep two cure cureside > q.cureside 2>&1
GRID_BACK=1 bash all.sh three ./grid06s back > back.run 2>&1; rep three int back > q.back 2>&1
echo queue done
