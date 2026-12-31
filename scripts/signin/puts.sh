# writes the service saw since line $1, by whose they are
tail -n +$(( $1 + 1 )) $T/access.log | grep -a ACCESS_UCAN | grep -a "object=PUT\|command=/use/put\|DELETE\|revoke" | sed -e 's/did:key:z6MkqtcMRw69dwNjuTRK9jQwgwg9FrGpA4GNY1zxAKhhi4yd/ACCOUNT/g' -e 's/did:key:z6MktkASpzYbU3mNaxaJf6zoUQ21YM7UbyohL1NcgKiA7v1D/GARDEN/g' | sed 's/.*command=\(\S*\) subject=\(\S*\) .*/\1 \2/' | sort | uniq -c
