# Times of symmetrical shapes, on both commits. sh shapes.sh > shapes.txt
for it in "ring 200" "ring 1000" "ring2 500" "chain 1000" "rings6 600" "complete 24" "complete 40" "bipartite 20" "bipartite 40" "pairs 500" "grid 100" "grid 400" "rook 64" "rook 100" "paley 61" "paley 101" "tournament 59" "latin 64" "latin 100" "cubic 200" "cubic 600" "cubics 800" "cube 128" "cube 512" "cficubic 12" "cficubic 20" "cficubic 26" "cficubic 40" "plane 3" "plane 5" "plane 7" "multipede 10" "multipede 20" "multipede 40" "multipede 80" "petersens 40" "ringsof 30" "alike 1000" "set 200" "set 1000" "setring 100" "setring 300" "fields 60" "fields 200" "quotients 1000"; do set -- $it
  for d in b2404 b2404-base; do
    got=$(WRITINGS=${WRITINGS:-1} SHAPE=$1 N=$2 timeout 45 /home/user/tools/$d/zz_time2 2>&1 | tail -1 | cut -c1-110)
    echo "$d	$it	${got:-over 45 s}"
  done
done
