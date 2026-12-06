#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

if [[ $# != 2 || ! -f $2 ]] || [[ $1 != move && $1 != hide && $1 != select ]]; then
    echo "Usage: bash $0 {move|hide|select} /path/to/regular_ll_sfc_grib1.tmpl" >&2
    exit 2
fi
mode=$1
work=$(mktemp -d "${TMPDIR:-/tmp}/fdb-$mode-demo.XXXXXX")
work=$(cd "$work" && pwd -P)
echo "Sandbox (kept for inspection): $work"
cp -- "$2" "$work/sample.grib"
cd "$work"
export FDB_HOME="$work"
unset FDB_ROOT_DIRECTORY

cat > schema <<'EOF'
date: Date;
time: Time;
expver: Expver;
param: Param;
step: Step;
[class,expver,stream,date,time,domain?g
    [type,levtype [step,param]]]
EOF
mkdir hot cold archive

local_config() {
    local config=$1
    shift
    {
        printf 'type: local\nengine: toc\nschema: "%s/schema"\nspaces:\n  - handler: Default\n    roots:\n' "$work"
        local root
        for root; do printf '      - path: "%s/%s"\n' "$work" "$root"; done
    } > "$config.yaml"
}
local_config hot hot
local_config cold cold
local_config archive archive
local_config migration hot cold

section() { printf '\n=== %s ===\n' "$1"; }
fail() { echo "Check failed: $*" >&2; exit 1; }
expect_failure() {
    local message=$1
    shift
    if "$@" > expected-error.log 2>&1; then fail "unexpected success: $*"; fi
    grep -iF -m1 -- "$message" expected-error.log
}
list() { fdb-list --config="$1.yaml" --ignore-no-data --porcelain "${@:2}"; }
read_field() { fdb-read --config="$1.yaml" --raw "$2.mars" "$3.grib"; }
request() { printf 'retrieve,%s,type=fc,levtype=sfc,step=0,param=130\n' "$1"; }
cycle=stream=oper,date=20250115,time=0000,domain=g
rd="class=rd,expver=abcd,$cycle"
od="class=od,expver=0001,$cycle"
rd_db=rd:abcd:oper:20250115:0000:g
request "$rd" > rd.mars
request "$od" > od.mars
grib_set -s localDefinitionNumber=1,class=rd,expver=abcd,stream=oper,type=fc,dataDate=20250115,dataTime=0,step=0,paramId=130 \
    -d 280 sample.grib original.grib
grib_set -s dataDate=20250116 original.grib next.grib
rd_next=${rd/date=20250115/date=20250116}
request "$rd_next" > next.mars

case "$mode" in
move)
    fdb-write --config=hot.yaml original.grib next.grib
    section '1. Keep the source, but observe its archive and wipe locks'
    data=(hot/"$rd_db"/*.data)
    printf 'Example auxiliary file\n' > "${data[0]}.demo"
    FDB_AUX_EXTENSIONS=demo fdb-move --config=migration.yaml --dest="$work/cold" --keep "$rd"
    fdb-status --config=migration.yaml "$rd"
    [[ -f hot/$rd_db/archive.lock && -f hot/$rd_db/wipe.lock ]] || fail 'source locks missing'
    [[ ! -e cold/$rd_db/archive.lock && ! -e cold/$rd_db/wipe.lock ]] || fail 'unexpected destination locks'
    cmp "${data[0]}.demo" "cold/$rd_db/${data[0]##*/}.demo"
    read_field hot rd retained
    read_field cold rd copied
    grib_compare original.grib retained.grib
    grib_compare original.grib copied.grib

    section '2. Move without --keep: remove the source after copying'
    fdb-move --config=migration.yaml --dest="$work/cold" "$rd_next"
    [[ ! -e hot/${rd_db/20250115/20250116}/toc ]] || fail 'source TOC still present'
    read_field migration next relocated
    grib_compare next.grib relocated.grib
    list migration --location "$rd_next" | grep -F "$work/cold/"

    section '3. Check source locks even after a failed move'
    grib_set -s dataDate=20250117 original.grib third.grib
    fdb-write --config=hot.yaml third.grib
    mkdir unconfigured
    rd_third=${rd/date=20250115/date=20250117}
    expect_failure 'cannot be used to archive a DB' \
        fdb-move --config=migration.yaml --dest="$work/unconfigured" --keep "$rd_third"
    fdb-status --config=hot.yaml "$rd_third" | tee failed-move-status.log
    grep -q -F 'archive: LOCKED' failed-move-status.log
    grep -q -F 'wipe: LOCKED' failed-move-status.log
    ;;
hide)
    grib_set -s step=3 original.grib step3.grib
    fdb-write --config=hot.yaml original.grib step3.grib next.grib
    section '1. Preview the scope; hide acts on database keys, not individual fields'
    list hot --full "$rd" | tee before.list
    [[ $(wc -l < before.list) -eq 2 ]] || fail 'expected two initial fields'
    fdb-hide --config=hot.yaml "${rd/date=20250115/date=20250115\/20250116}" | tee hide-preview.log
    [[ $(grep -c 'Hide contents of DB:' hide-preview.log) -eq 2 ]] || fail 'expected both cycles in preview'
    list hot --full "$rd" > after-preview.list
    diff -u before.list after-preview.list
    find "hot/$rd_db" -type f \( -name '*.data' -o -name '*.index' \) -print0 | sort -z | xargs -0 sha256sum > old-files.sha256

    section '2. Mask one cycle. Even --full does not show the old fields'
    fdb-hide --config=hot.yaml --doit "$rd,step=0"
    list hot --full "$rd" > hidden.list
    [[ ! -s hidden.list ]] || fail 'both steps should be hidden'
    read_field hot rd hidden
    [[ ! -s hidden.grib ]] || fail 'hidden field was returned'
    sha256sum -c old-files.sha256
    fdb-dump-toc "hot/$rd_db/toc" | grep -F 'TOC_CLEAR'
    list hot "$rd_next" | grep -F 'date=20250116'

    section '3. Write a replacement under the same key'
    grib_set -d 290 original.grib replacement.grib
    fdb-write --config=hot.yaml replacement.grib
    read_field hot rd new
    grib_compare replacement.grib new.grib
    list hot --full "$rd" | tee replacement.list
    [[ $(wc -l < replacement.list) -eq 1 ]] || fail 'only the replacement should be visible'
    # Dry run only: a full database wipe can include the hidden files.
    fdb-wipe --config=hot.yaml "$rd"
    ;;
select)
    select_config() {
        cat > "$1.yaml" <<EOF
type: select
schema: "$work/schema"
fdbs:
  - type: local
    engine: toc
    select: class=rd
    spaces:
      - handler: Default
        roots:
          - path: "$work/$2"
  - type: local
    engine: toc
    select: class=od
    spaces:
      - handler: Default
        roots:
          - path: "$work/archive"
EOF
    }
    select_config select hot
    select_config rerouted cold
    fdb-write --config=select.yaml original.grib next.grib
    section '1. Move is not implemented through the SelectFDB router'
    expect_failure 'not implemented' fdb-move --config=select.yaml --dest="$work/cold" --keep "$rd_next"
    list select --location "$rd_next" | grep -F "$work/hot/"

    section '2. Move under a local config, then route reads to the new root'
    fdb-move --config=migration.yaml --dest="$work/cold" "$rd_next"
    list select "$rd_next" > old-route.list
    [[ ! -s old-route.list ]] || fail 'old route should no longer find the cycle'
    list rerouted --location "$rd_next" | grep -F "$work/cold/"
    read_field rerouted next routed
    grib_compare next.grib routed.grib

    section '3. Link local roots across lane boundaries, then read via the router'
    cat > maintenance.yaml <<EOF
type: local
engine: toc
schema: "$work/schema"
spaces:
  - regex: 'rd:.*'
    handler: Default
    roots:
      - path: "$work/hot"
  - regex: 'od:.*'
    handler: Default
    roots:
      - path: "$work/archive"
EOF
    fdb-overlay --config=maintenance.yaml "$rd" "$od"
    list select --location "$od" | grep -F "$work/hot/"
    read_field select od linked
    [[ $(grib_get -p class,expver,min linked.grib) == 'od 0001 280' ]] || fail 'wrong alias result'

    section '4. Rebadge an independent copy into the operational lane'
    fdb-copy --source=hot.yaml --target=select.yaml --raw --modifiers=class=od,expver=0002 rd.mars
    od_copy=${od/expver=0001/expver=0002}
    request "$od_copy" > od-copy.mars
    list select --location "$od_copy" | grep -F "$work/archive/"

    section '5. Hide only the operational alias using the lane config'
    fdb-hide --config=archive.yaml --doit "$od"
    list select "$od" > alias-hidden.list
    [[ ! -s alias-hidden.list ]] || fail 'alias still visible'
    read_field select rd source-still-visible
    grib_compare original.grib source-still-visible.grib
    read_field select od-copy independent
    [[ $(grib_get -p class,expver,min independent.grib) == 'od 0002 280' ]] || fail 'wrong copied result'

    section '6. Moving the source does not update an overlay link'
    od_link=${od/expver=0001/expver=0003}
    request "$od_link" > od-link.mars
    fdb-overlay --config=maintenance.yaml "$rd" "$od_link"
    fdb-move --config=migration.yaml --dest="$work/cold" "$rd"
    read_field rerouted rd moved-source
    grib_compare original.grib moved-source.grib
    read_field rerouted od-link dangling 2>&1 | tee dangling.log
    [[ ! -s dangling.grib ]] || fail 'overlay unexpectedly followed the move'
    grep -q -F 'overlay database that is no longer available' dangling.log
    read_field rerouted od-copy still-independent
    grib_compare independent.grib still-independent.grib
    ;;
esac
printf '\nAll checks passed. Outputs and configs: %s\n' "$work"
