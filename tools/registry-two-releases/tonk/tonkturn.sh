S=/tmp/claude-0/s/632662052882/scratchpad
rm -rf $S/tonkhome; cp -r $S/tonkhome.fresh $S/tonkhome
export HOME=$S/tonkhome TONK_DAEMON=0 DO_NOT_TRACK=1 TONK_TELEMETRY=0
D=$S/tonkhome/.local/share/dialog; SITE=$S/tonkhome/.local/share/tonk/spaces/trial
cd $S/tonkhome/site
t() { echo "\$ tonk $*"; timeout 60 $S/ttonk/debug/tonk "$@" 2>&1 | grep -v "is available" | head -${L:-12} | cut -c1-220; }
six() { echo "0.6 $1"; STEP=$1 DIR=$D SITE=$SITE timeout 60 $S/tonk6.bin --nocapture 2>&1 | grep -vE "^$|^running|^test|note:" | cut -c1-400 | head -20; }
