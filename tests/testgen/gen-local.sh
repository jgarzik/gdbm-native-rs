#!/bin/sh
#
# Regenerate the le64 legacy fixtures with a testgen built against the local
# libgdbm: g++ -O2 -o testgen testgen.cc -lgdbm

# Runs from any directory: testgen and the fixtures are found relative to
# this script.

here=$(dirname "$0")
TESTGEN=$here/testgen
DATA=$here/../data
SFX=.le64

for plan in basic empty hash avail
do
	"$TESTGEN" -o "$DATA/$plan.db$SFX" -j "$DATA/$plan.json$SFX" -p $plan || exit 1
done
