#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

if [[ $# != 1 || ! -f $1 ]]; then
    echo "Usage: bash $0 /path/to/regular_ll_sfc_grib1.tmpl" >&2
    exit 2
fi

work=$(mktemp -d "${TMPDIR:-/tmp}/fdb-overlay-demo.XXXXXX")
work=$(cd "$work" && pwd -P)
echo "Sandbox (kept for inspection): $work"
cp -- "$1" "$work/sample.grib"
cd "$work"
export FDB_HOME="$work"

cat > schema <<'EOF'
date: Date;
time: Time;
expver: Expver;
param: Param;
step: Step;
[class,expver,stream,date,time,domain?g
    [type,levtype [step,param]]]
EOF

make_config() {
    mkdir "$1"
    cat > "$1.yaml" <<EOF
type: local
engine: toc
schema: "$work/schema"
spaces:
  - regex: ".*"
    handler: Default
    roots:
      - path: "$work/$1"
EOF
}
make_config archive
make_config materialized
make_config from-list
config="$work/archive.yaml"

section() { printf '\n=== %s ===\n' "$1"; }
fail() { echo "Check failed: $*" >&2; exit 1; }
expect_failure() {
    local message=$1
    shift
    if "$@" > expected-error.log 2>&1; then
        fail "unexpected success: $*"
    fi
    grep -F -m1 -- "$message" expected-error.log
}
request() { printf 'retrieve,%s,type=fc,levtype=sfc,step=0,param=130\n' "$1"; }
metadata() { grib_get -p class,expver,min,max "$1"; }

cycle=stream=oper,date=20250115,time=0000,domain=g
source="class=rd,expver=abcd,$cycle"
alias="class=rd,expver=abce,$cycle"
oper="class=od,expver=0001,$cycle"
existing="class=od,expver=0002,$cycle"
experiment_toc_dir=rd:abcd:oper:20250115:0000:g
oper_toc=archive/od:0001:oper:20250115:0000:g/toc
request "$source" > experiment.mars
request "$alias" > alias.mars
request "$oper" > operational.mars
request "$existing" > existing.mars

section '1. Mount one experimental cycle under another expver'
grib_set -s localDefinitionNumber=1,class=rd,expver=abcd,stream=oper,type=fc,dataDate=20250115,dataTime=0,step=0,paramId=130 \
    -d 280 sample.grib experiment.grib
grib_set -s dataTime=1200 experiment.grib noon.grib
fdb-write --config="$config" experiment.grib noon.grib
fdb-overlay --config="$config" --variable-keys=expver "$source" "$alias"
fdb-list --config="$config" --porcelain --ignore-no-data "$alias" "${alias/time=0000/time=1200}" > alias.list
[[ $(wc -l < alias.list) -eq 1 ]] || fail 'only one cycle should be listed under abce'
grep -F 'time=0000' alias.list

section '2. Present experimental data as class=od, expver=0001'
expect_failure 'Key class not allowed to differ' \
    fdb-overlay --config="$config" --variable-keys=expver "$source" "$oper"
fdb-overlay --config="$config" "$source" "$oper"
fdb-dump-toc "$oper_toc" | grep -F "$experiment_toc_dir/toc"
fdb-list --config="$config" --porcelain --location "$oper" | grep -F "$experiment_toc_dir/"
fdb-read --config="$config" --raw operational.mars operational.grib
fdb-read --config="$config" --raw experiment.mars source-read.grib
grib_set -s class=od,expver=0001 experiment.grib expected.grib
grib_compare expected.grib operational.grib
grib_compare experiment.grib source-read.grib
metadata source-read.grib
metadata operational.grib

if [[ ${WITH_GRIBJUMP:-0} == 1 ]]; then
    section 'Optional: extract values via the expver-only alias with GribJump'
    printf '{}\n' > gribjump.yaml
    printf '0-4\n' > ranges
    export FDB5_CONFIG_FILE="$config" GRIBJUMP_CONFIG_FILE="$work/gribjump.yaml"
    unset FDB_CONFIG FDB5_CONFIG
    gribjump-scan --file=alias.mars
    gribjump-extract alias.mars ranges | grep -F '(0-4): 280, 280, 280, 280'
    find "archive/$experiment_toc_dir" -name '*.gribjump' -print | grep .
fi

section '3. Append to the source after mounting: the alias is live'
grib_set -s step=3 experiment.grib later.grib
fdb-write --config="$config" later.grib
fdb-list --config="$config" --porcelain "$oper" | grep -F 'step=3'

section '4. Materialize a field in a separate FDB'
fdb-copy --source="$config" --target=materialized.yaml --raw operational.mars
fdb-list --config=materialized.yaml --porcelain --location "$oper" | grep -F "$work/materialized/"
# In this build, --from-list reads the physical location without remapping.
fdb-copy --source="$config" --target=from-list.yaml --from-list "$oper,step=0"
fdb-list --config=from-list.yaml --porcelain "$source" | grep -F 'expver=abcd'

section '5. Force a mount onto an existing target and inspect a collision'
grib_set -s class=od,expver=0002 -d 295 experiment.grib native.grib
grib_set -s step=6 native.grib native-step6.grib
fdb-write --config="$config" native.grib native-step6.grib
expect_failure 'Target database already exists' fdb-overlay --config="$config" "$source" "$existing"
fdb-overlay --config="$config" --force "$source" "$existing"
fdb-list --config="$config" --porcelain --full --location "$existing" | tee collision.list
[[ $(grep -c 'step=0,' collision.list) -eq 2 ]] || fail 'expected two versions of step 0'
grep -q -F 'step=6,' collision.list
fdb-read --config="$config" --raw existing.mars winner.grib
[[ $(metadata winner.grib) == 'od 0002 280 280' ]] || fail 'expected mounted version to win'
metadata winner.grib
# Dry run only: native data is eligible for wiping; source files are protected here.
fdb-wipe --config="$config" "$existing"
fdb-overlay --config="$config" --remove "$source" "$existing"
fdb-read --config="$config" --raw existing.mars restored.grib
grib_compare native.grib restored.grib
metadata restored.grib

section '6. Unmount without deleting the source or the independent copy'
fdb-overlay --config="$config" --remove "$source" "$oper"
fdb-list --config="$config" --porcelain --ignore-no-data "$oper" > unmounted.list
[[ ! -s unmounted.list ]] || fail 'target should have no fields after unmounting'
# --force can append a record without error, but the mask still wins.
fdb-overlay --config="$config" --force "$source" "$oper"
fdb-list --config="$config" --porcelain --ignore-no-data "$oper" > reapplied.list
[[ ! -s reapplied.list ]] || fail 'expected the removed link to stay masked'
fdb-dump-toc "$oper_toc" | grep -E 'TOC_(SUB_TOC|CLEAR)'
fdb-read --config="$config" --raw experiment.mars still-source.grib
grib_compare experiment.grib still-source.grib
fdb-read --config=materialized.yaml --raw operational.mars independent.grib
grib_compare expected.grib independent.grib
printf '\nAll checks passed. Outputs and configs: %s\n' "$work"
