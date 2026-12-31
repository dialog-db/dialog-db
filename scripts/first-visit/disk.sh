# disk.sh ARM(now|kept) PORT: Chromium on a 6 GB disk that is nearly full
set -e; arm=$1; port=$2; M=/home/user/br/d-$arm; umount $M 2>/dev/null || true; rm -f $M.img; truncate -s 6G $M.img; mkfs.ext4 -q -m 0 $M.img; mkdir -p $M; mount -o loop $M.img $M
cd /home/user/pages/scripts; node disk.mjs http://localhost:$port $M
