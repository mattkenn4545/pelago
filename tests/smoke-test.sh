#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PELAGO="${REPO_ROOT}/bin/pelago"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

assert_exists() {
  [[ -e "$1" ]] || fail "Expected path to exist: $1"
}

assert_not_exists() {
  [[ ! -e "$1" ]] || fail "Expected path NOT to exist: $1"
}

echo "=== 1. Shell syntax checks (bash & POSIX sh) ==="
bash -n \
  "${REPO_ROOT}/bin/pelago" \
  "${REPO_ROOT}/bin/pelago-top" \
  "${REPO_ROOT}/bin/pelago-chia-reclaim-zfs" \
  "${REPO_ROOT}/lib/common.sh" \
  "${REPO_ROOT}/lib/ctl.sh" \
  "${REPO_ROOT}/lib/migrate.sh" \
  "${REPO_ROOT}/lib/rebalance.sh" \
  "${REPO_ROOT}/lib/setup.sh" \
  "${REPO_ROOT}/lib/top.sh" \
  "${REPO_ROOT}/share/hooks/post-drain.d/10-chia-harvester.sh" \
  "${REPO_ROOT}/completions/pelago" \
  "${REPO_ROOT}/tests/packaging-test.sh"

sh -n \
  "${REPO_ROOT}/debian/pelago.postinst" \
  "${REPO_ROOT}/debian/pelago.postrm" \
  "${REPO_ROOT}/debian/pelago-chia.preinst" \
  "${REPO_ROOT}/debian/pelago-chia.postinst" \
  "${REPO_ROOT}/debian/chia-plot-vault.postrm"

tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

export PELAGO_CONF_DIR="${tmpdir}/etc/pelago/vaults.d"
export PELAGO_POOL_DIR="${tmpdir}/etc/pelago/pools.d"
export PELAGO_STATE_DIR="${tmpdir}/state"
export PELAGO_SHARE_DIR="${REPO_ROOT}/share"
export PELAGO_LIB_DIR="${REPO_ROOT}/lib"
mkdir -p "${PELAGO_CONF_DIR}" "${PELAGO_POOL_DIR}" "${PELAGO_STATE_DIR}"

echo "=== 2. CLI help, presets, multi-vault init & config validation ==="
expected_ver="$(cd "${REPO_ROOT}" && dpkg-parsechangelog -S Version)"
"${PELAGO}" --help >/dev/null
"${PELAGO}" --version | grep -Fq "pelago ${expected_ver}"
"${PELAGO}" top --help >/dev/null
"${REPO_ROOT}/bin/pelago-top" --help >/dev/null
"${PELAGO}" setup --help >/dev/null
"${PELAGO}" rebalance --help >/dev/null
"${PELAGO}" migrate --help >/dev/null
"${PELAGO}" hot-add --help >/dev/null
"${PELAGO}" hot-remove --help >/dev/null
"${REPO_ROOT}/bin/pelago-chia-reclaim-zfs" --help >/dev/null

presets="$("${PELAGO}" init --list-presets)"
for p in general largefile media chia-plots; do
  grep -qx "${p}" <<< "${presets}" || fail "Missing preset: ${p}"
done

# Empty status before any vaults exist
empty_out="$("${PELAGO}" status)"
grep -Fq "No Pelago vaults configured" <<< "${empty_out}"

# Initialize two distinct vaults (multi-vault)
"${PELAGO}" init plots --preset chia-plots --mount "${tmpdir}/mnt/plots" --disks-base "${tmpdir}/mnt/plot-disks" >/dev/null
"${PELAGO}" init media --preset media --mount "${tmpdir}/mnt/media" --disks-base "${tmpdir}/mnt/media-disks" >/dev/null

assert_exists "${PELAGO_CONF_DIR}/plots.conf"
assert_exists "${PELAGO_CONF_DIR}/media.conf"
grep -Fq "COLOCATE_DEPTH=0" "${PELAGO_CONF_DIR}/plots.conf"
grep -Fq "COLOCATE_DEPTH=2" "${PELAGO_CONF_DIR}/media.conf"
grep -Fq 'BALANCE_STRATEGY="equal-used-pct"' "${PELAGO_CONF_DIR}/media.conf"

# Multi-vault status shows both vaults
status_all="$("${PELAGO}" status)"
grep -Fq "Pelago Vault: media" <<< "${status_all}"
grep -Fq "Pelago Vault: plots" <<< "${status_all}"

# Ambiguous operational command without <vault> must fail when >1 vault exists
if "${PELAGO}" rebalance --plan >/dev/null 2>&1; then
  fail "Expected 'pelago rebalance --plan' without <vault> to fail when multiple vaults exist"
fi

# Invalid COLOCATE_RULES validation test
cp "${PELAGO_CONF_DIR}/media.conf" "${PELAGO_CONF_DIR}/bad.conf"
printf '\nCOLOCATE_RULES=("a/b:1")\n' >> "${PELAGO_CONF_DIR}/bad.conf"
if "${PELAGO}" status bad >/dev/null 2>&1; then
  fail "Expected invalid COLOCATE_RULES ('a/b:1') to fail validation"
fi
cp "${PELAGO_CONF_DIR}/media.conf" "${PELAGO_CONF_DIR}/bad.conf"
printf '\nCOLOCATE_RULES=("series:2" "series:3")\n' >> "${PELAGO_CONF_DIR}/bad.conf"
if "${PELAGO}" status bad >/dev/null 2>&1; then
  fail "Expected duplicate COLOCATE_RULES prefix ('series') to fail validation"
fi
rm -f "${PELAGO_CONF_DIR}/bad.conf"

# CLI missing-arg guards, global -v on init, and --colocate-depth policy sync
for bad_cmd in "-v" "rebalance -v" "status -v" "setup -v" "migrate -v" "init foo --preset"; do
  # shellcheck disable=SC2086
  err_out="$("${PELAGO}" ${bad_cmd} 2>&1 || true)"
  grep -Fq "requires" <<< "${err_out}" || fail "Expected missing-arg error for 'pelago ${bad_cmd}', got: ${err_out}"
done
err_reclaim="$("${REPO_ROOT}/bin/pelago-chia-reclaim-zfs" --dataset 2>&1 || true)"
grep -Fq "requires" <<< "${err_reclaim}" || fail "Expected missing-arg error for reclaim-zfs --dataset"
err_missing_path="$("${PELAGO}" status "${tmpdir}/no-such.conf" 2>&1 || true)"
grep -Fq "Configuration file not found" <<< "${err_missing_path}" || fail "Expected path-not-found error"

"${PELAGO}" -v customdepth init --preset largefile --colocate-depth 2 --mount "${tmpdir}/mnt/cd" >/dev/null
grep -Fq "COLOCATE_DEPTH=2" "${PELAGO_CONF_DIR}/customdepth.conf"
custom_st="$("${PELAGO}" status customdepth)"
grep -Fq "create: mspmfs" <<< "${custom_st}"
rm -f "${PELAGO_CONF_DIR}/customdepth.conf"

echo "=== 3. File-level rebalance, crash cleanup & EXCLUDE_GLOB test (plots, COLOCATE_DEPTH=0) ==="
export PELAGO_TEST_MODE=1
p_d1="${tmpdir}/mnt/plot-disks/disk01/plots"
p_d2="${tmpdir}/mnt/plot-disks/disk02/plots"
mkdir -p "${p_d1}" "${p_d2}" "${tmpdir}/mnt/plots"

# Synthetic 100 MiB drives; disk01 has 80 MiB base used + 3x 4 MiB plots = 8 MiB free; disk02 has 0 used = 100 MiB free
echo "104857600 83886080" > "${p_d1}/.pelago-test-df"
echo "104857600 0" > "${p_d2}/.pelago-test-df"

dd if=/dev/urandom of="${p_d1}/plot-01.plot" bs=1M count=4 status=none
dd if=/dev/urandom of="${p_d1}/plot-02.plot" bs=1M count=4 status=none
dd if=/dev/urandom of="${p_d1}/plot-03.plot" bs=1M count=4 status=none
dd if=/dev/zero of="${p_d1}/plot-active.tmp" bs=1M count=2 status=none
# Simulated crash leftovers: interrupted .rebalance dir and duplicate plot on both drives
mkdir -p "${p_d2}/.rebalance.crashed-123"
dd if=/dev/zero of="${p_d2}/.rebalance.crashed-123/payload" bs=1M count=1 status=none
cp -a "${p_d1}/plot-01.plot" "${p_d2}/plot-01.plot"

cat >> "${PELAGO_CONF_DIR}/plots.conf" <<EOF
MIN_FREE_BYTES=$(( 5 * 1024 * 1024 ))
REBALANCE_THRESHOLD_BYTES=$(( 15 * 1024 * 1024 ))
REBALANCE_HYSTERESIS_BYTES=$(( 1 * 1024 * 1024 ))
EOF

export PELAGO_TEST_BRANCHES="${p_d1}=RW:${p_d2}=RW"
"${PELAGO}" rebalance plots >/dev/null

# Crash artifact removed, duplicate deduplicated, active .tmp untouched on disk01, plots moved to disk02
assert_not_exists "${p_d2}/.rebalance.crashed-123"
assert_exists "${p_d1}/plot-active.tmp"
assert_not_exists "${p_d2}/plot-active.tmp"
assert_exists "${p_d2}/plot-01.plot"
assert_not_exists "${p_d1}/plot-01.plot"
p2_cnt="$(find "${p_d2}" -maxdepth 1 -name '*.plot' | wc -l)"
(( p2_cnt == 3 )) || fail "Expected all 3 plots on freer disk02, got ${p2_cnt}"

echo "=== 4. Split-level co-location, spanning-dir sync & rules test (media, COLOCATE_DEPTH=2) ==="
m_d1="${tmpdir}/mnt/media-disks/disk01/data"
m_d2="${tmpdir}/mnt/media-disks/disk02/data"
mkdir -p "${m_d1}" "${m_d2}" "${tmpdir}/mnt/media"

# Configure media vault with COLOCATE_DEPTH=2 and mixed rules (series:2, movies:2, music:3, downloads:0)
cat >> "${PELAGO_CONF_DIR}/media.conf" <<EOF
COLOCATE_RULES=(
  "series:2"
  "movies:2"
  "music:3"
  "downloads:0"
)
MIN_FREE_BYTES=$(( 5 * 1024 * 1024 ))
REBALANCE_THRESHOLD_BYTES=$(( 15 * 1024 * 1024 ))
REBALANCE_HYSTERESIS_BYTES=$(( 1 * 1024 * 1024 ))
EOF

# disk01: 100 MiB total, 60 MiB base used + media units -> ~21 MiB free
# disk02: 100 MiB total, 0 used -> 100 MiB free (spread ~79 MiB)
echo "104857600 62914560" > "${m_d1}/.pelago-test-df"
echo "104857600 0" > "${m_d2}/.pelago-test-df"

# Show 1 with spaces/parens + 2 seasons + artwork (12 MiB total -> largest movable unit!)
mkdir -p "${m_d1}/series/Severance (2022)/Season 01" "${m_d1}/series/Severance (2022)/Season 02"
dd if=/dev/urandom of="${m_d1}/series/Severance (2022)/Season 01/S01E01 - Good News.mkv" bs=1M count=6 status=none
dd if=/dev/urandom of="${m_d1}/series/Severance (2022)/Season 02/S02E01 - Hello Ms Cobel.mkv" bs=1M count=5 status=none
dd if=/dev/urandom of="${m_d1}/series/Severance (2022)/poster.jpg" bs=1M count=1 status=none

# Show 2 (5 MiB)
mkdir -p "${m_d1}/series/Andor/Season 01"
dd if=/dev/urandom of="${m_d1}/series/Andor/Season 01/S01E01.mkv" bs=1M count=5 status=none

# Show 3 with active .tmp file inside -> MUST NOT be moved while .tmp exists!
mkdir -p "${m_d1}/series/InProgressShow/Season 01"
dd if=/dev/zero of="${m_d1}/series/InProgressShow/Season 01/ep1.mkv" bs=1M count=8 status=none
dd if=/dev/zero of="${m_d1}/series/InProgressShow/Season 01/downloading.tmp" bs=1M count=1 status=none

# Music depth-3 unit (music/<artist>/<album> = 2 MiB)
mkdir -p "${m_d1}/music/Pink Floyd/The Wall"
dd if=/dev/urandom of="${m_d1}/music/Pink Floyd/The Wall/01 - In The Flesh.flac" bs=1M count=2 status=none

# Downloads depth-0 loose nested file (1 MiB)
mkdir -p "${m_d1}/downloads/isos"
dd if=/dev/urandom of="${m_d1}/downloads/isos/debian.iso" bs=1M count=1 status=none

export PELAGO_TEST_BRANCHES="${m_d1}=RW:${m_d2}=RW"
plan_out="$("${PELAGO}" rebalance media --plan)"
grep -Fq "State: IMBALANCED" <<< "${plan_out}"

# Run exactly --once: must sync spanning dirs AND move Severance (12 MiB) atomically to disk02 without touching Andor or InProgressShow
"${PELAGO}" rebalance media --once >/dev/null

# Verify spanning directories exist on BOTH branches (series, movies, music, music/Pink Floyd, downloads)
for sdir in "series" "movies" "music" "music/Pink Floyd" "downloads"; do
  assert_exists "${m_d1}/${sdir}"
  assert_exists "${m_d2}/${sdir}"
done
# Subdir inside downloads:0 must NOT be spammed across disk02 before file moves
assert_not_exists "${m_d2}/downloads/isos"

# Verify Severance moved atomically (all seasons + poster together on disk02, completely gone from disk01, series/ intact on disk01)
assert_not_exists "${m_d1}/series/Severance (2022)"
assert_exists "${m_d1}/series"
assert_exists "${m_d2}/series/Severance (2022)/Season 01/S01E01 - Good News.mkv"
assert_exists "${m_d2}/series/Severance (2022)/Season 02/S02E01 - Hello Ms Cobel.mkv"
assert_exists "${m_d2}/series/Severance (2022)/poster.jpg"

# Andor and InProgressShow were NOT touched during the --once move of Severance
assert_exists "${m_d1}/series/Andor/Season 01/S01E01.mkv"
assert_not_exists "${m_d2}/series/Andor"
assert_exists "${m_d1}/series/InProgressShow/Season 01/downloading.tmp"
assert_not_exists "${m_d2}/series/InProgressShow"

# Run full loop: moves Andor, music/Pink Floyd/The Wall (leaving music/Pink Floyd spanning on disk01!), and downloads/isos/debian.iso, while STILL skipping InProgressShow (.tmp)
"${PELAGO}" rebalance media >/dev/null
assert_exists "${m_d2}/series/Andor/Season 01/S01E01.mkv"
assert_exists "${m_d2}/music/Pink Floyd/The Wall/01 - In The Flesh.flac"
assert_exists "${m_d1}/music/Pink Floyd"
assert_not_exists "${m_d1}/music/Pink Floyd/The Wall"
assert_exists "${m_d2}/downloads/isos/debian.iso"
assert_exists "${m_d1}/series/InProgressShow/Season 01/downloading.tmp"
assert_not_exists "${m_d2}/series/InProgressShow"

echo "=== 5. Self-healing split-unit consolidation & adversarial edge cases ==="
mkdir -p "${m_d1}/movies/Dune Part Two (2024)" "${m_d2}/movies/Dune Part Two (2024)/Extras"
dd if=/dev/urandom of="${m_d1}/movies/Dune Part Two (2024)/movie.mkv" bs=1M count=3 status=none
dd if=/dev/urandom of="${m_d2}/movies/Dune Part Two (2024)/Extras/making-of.mkv" bs=1M count=2 status=none

# Conflicting duplicate metadata file (tvshow.nfo) across split fragments + empty shadow unit dir
mkdir -p "${m_d1}/series/What's [2024] /Season 01" "${m_d2}/series/What's [2024] /Season 02" "${m_d1}/series/Andor/EmptyShadow"
dd if=/dev/urandom of="${m_d1}/series/What's [2024] /Season 01/S01E01.mkv" bs=1M count=1 status=none
dd if=/dev/urandom of="${m_d2}/series/What's [2024] /Season 02/S02E01.mkv" bs=1M count=1 status=none
head -c 100 /dev/zero > "${m_d1}/series/What's [2024] /tvshow.nfo"
touch -d "2025-01-01 00:00:00" "${m_d1}/series/What's [2024] /tvshow.nfo"
head -c 250 /dev/zero > "${m_d2}/series/What's [2024] /tvshow.nfo"
touch -d "2026-06-01 00:00:00" "${m_d2}/series/What's [2024] /tvshow.nfo"

split_plan="$("${PELAGO}" rebalance media --plan)"
grep -Fq "Dune Part Two (2024)" <<< "${split_plan}"
"${PELAGO}" rebalance media --once >/dev/null

# Must now exist on disk02 (freer branch) with BOTH files intact, and NOT on disk01
assert_not_exists "${m_d1}/movies/Dune Part Two (2024)"
assert_exists "${m_d2}/movies/Dune Part Two (2024)/movie.mkv"
assert_exists "${m_d2}/movies/Dune Part Two (2024)/Extras/making-of.mkv"
assert_not_exists "${m_d1}/series/What's [2024] "
assert_exists "${m_d2}/series/What's [2024] /Season 01/S01E01.mkv"
assert_exists "${m_d2}/series/What's [2024] /Season 02/S02E01.mkv"
nfo_sz="$(stat -c '%s' "${m_d2}/series/What's [2024] /tvshow.nfo")"
(( nfo_sz == 250 )) || fail "Expected newer 250-byte tvshow.nfo to win consolidation, got ${nfo_sz}"
assert_not_exists "${m_d1}/series/Andor"

# Test unit with apostrophe, brackets, symlink, empty leaf subdir & multi-pattern EXCLUDE_GLOB
printf '\nEXCLUDE_GLOB="*.tmp|*.part|*.partial~"\n' >> "${PELAGO_CONF_DIR}/media.conf"
mkdir -p "${m_d1}/movies/REC [2007]/EmptyBonus" "${m_d1}/movies/ImportingMovie"
dd if=/dev/urandom of="${m_d1}/movies/REC [2007]/feature.mkv" bs=1M count=2 status=none
ln -s "feature.mkv" "${m_d1}/movies/REC [2007]/main-link.mkv"
dd if=/dev/urandom of="${m_d1}/movies/ImportingMovie/movie.mkv.partial~" bs=1M count=2 status=none
"${PELAGO}" rebalance media >/dev/null
assert_not_exists "${m_d1}/movies/REC [2007]"
assert_exists "${m_d2}/movies/REC [2007]/feature.mkv"
assert_exists "${m_d2}/movies/REC [2007]/EmptyBonus"
[[ -L "${m_d2}/movies/REC [2007]/main-link.mkv" ]] || fail "Expected symlink to be preserved on destination"
assert_exists "${m_d1}/movies/ImportingMovie/movie.mkv.partial~"
assert_not_exists "${m_d2}/movies/ImportingMovie"

# Test pelago_safe_remove_copied_tree preserves concurrent post-rsync writes
(
  # shellcheck source=../lib/common.sh
  source "${REPO_ROOT}/lib/common.sh"
  mkdir -p "${tmpdir}/safe-src/S01" "${tmpdir}/safe-dst/S01"
  printf 'copied-bytes' > "${tmpdir}/safe-src/S01/ep1.mkv"
  printf 'copied-bytes' > "${tmpdir}/safe-dst/S01/ep1.mkv"
  printf 'concurrent-new-episode' > "${tmpdir}/safe-src/S01/ep2-live.mkv"
  pelago_safe_remove_copied_tree "${tmpdir}/safe-src" "${tmpdir}/safe-dst"
  [[ ! -e "${tmpdir}/safe-src/S01/ep1.mkv" ]] || exit 1
  [[ -f "${tmpdir}/safe-src/S01/ep2-live.mkv" ]] || exit 1
) || fail "pelago_safe_remove_copied_tree failed to preserve concurrent write"

echo "=== 6. Zero-downtime migration & post-drain hook test ==="
mig_media_src="${tmpdir}/legacy-media"
mkdir -p "${mig_media_src}/series/The Bear/Season 01" "${mig_media_src}/series/The Bear/Season 02"
dd if=/dev/urandom of="${mig_media_src}/series/The Bear/Season 01/S01E01.mkv" bs=1M count=2 status=none
dd if=/dev/urandom of="${mig_media_src}/series/The Bear/Season 02/S02E01.mkv" bs=1M count=2 status=none

printf '\nMIGRATION_SOURCES=("%s:1")\n' "${mig_media_src}" >> "${PELAGO_CONF_DIR}/media.conf"
"${PELAGO}" migrate media >/dev/null

assert_not_exists "${mig_media_src}/series/The Bear"
assert_exists "${m_d2}/series/The Bear/Season 01/S01E01.mkv"
assert_exists "${m_d2}/series/The Bear/Season 02/S02E01.mkv"

# Test pelago-chia post-drain hook with mock chia binary
mig_plot_src="${tmpdir}/legacy-plots"
mkdir -p "${mig_plot_src}"
dd if=/dev/urandom of="${mig_plot_src}/plot-legacy-01.plot" bs=1M count=2 status=none
mock_chia="${tmpdir}/mock-chia"
chia_called_log="${tmpdir}/chia-called.log"
cat > "${mock_chia}" <<EOF
#!/usr/bin/env bash
echo "\$*" >> "${chia_called_log}"
EOF
chmod 0755 "${mock_chia}"

cat >> "${PELAGO_CONF_DIR}/plots.conf" <<EOF
MIGRATION_SOURCES=("${mig_plot_src}:1")
CHIA_BIN="${mock_chia}"
EOF
export PELAGO_TEST_BRANCHES="${p_d1}=RW:${p_d2}=RW"
"${PELAGO}" migrate plots >/dev/null

assert_not_exists "${mig_plot_src}/plot-legacy-01.plot"
assert_exists "${p_d2}/plot-legacy-01.plot"
grep -Fq "plots remove -d ${mig_plot_src}" "${chia_called_log}"

unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 7. Systemd mount & timer template rendering verification ==="
sys_tmp="${tmpdir}/systemd"
mkdir -p "${sys_tmp}"

disk_unit="$(systemd-escape -p --suffix=mount /mnt/media-disks/disk01)"
disk_tpl="$(<"${REPO_ROOT}/share/systemd/disk.mount.in")"
disk_tpl="${disk_tpl//@VAULT_NAME@/media}"
disk_tpl="${disk_tpl//@SLOT@/01}"
disk_tpl="${disk_tpl//@DISK_ID@/ata-EXAMPLE_DISK}"
disk_tpl="${disk_tpl//@LABEL@/pelago-media-01}"
disk_tpl="${disk_tpl//@MOUNT_PATH@//mnt/media-disks/disk01}"
printf '%s\n' "${disk_tpl}" > "${sys_tmp}/${disk_unit}"

vault_tpl="$(<"${REPO_ROOT}/share/systemd/vault.mount.in")"
vault_tpl="${vault_tpl//@VAULT_NAME@/media}"
vault_tpl="${vault_tpl//@DISK_UNITS@/${disk_unit}}"
vault_tpl="${vault_tpl//@EXTRA_REQUIRES_MOUNTS@/}"
vault_tpl="${vault_tpl//@MERGERFS_WHAT@//mnt/media-disks/disk*/data}"
vault_tpl="${vault_tpl//@VAULT_MOUNT@//mnt/media}"
vault_tpl="${vault_tpl//@MERGERFS_OPTIONS@/cache.files=partial,dropcacheonclose=true,category.create=mspmfs,ignorepponrename=true,minfreespace=50G,moveonenospc=true,fsname=pelago-media}"
printf '%s\n' "${vault_tpl}" > "${sys_tmp}/mnt-media.mount"

grep -Fq 'mnt-media\x2ddisks-disk01.mount' "${sys_tmp}/mnt-media.mount"
grep -Fq '/mnt/media-disks/disk*/data' "${sys_tmp}/mnt-media.mount"
systemd-analyze verify "${sys_tmp}/${disk_unit}" "${sys_tmp}/mnt-media.mount" 2>/dev/null || true

echo "=== 8. Bash completion & manual page formatting verification ==="
comp_out="$(bash -c '
  source "$1"
  COMP_WORDS=(pelago "")
  COMP_CWORD=1
  _pelago
  printf "%s\n" "${COMPREPLY[@]}"
' _ "${REPO_ROOT}/completions/pelago")"
grep -qx "rebalance" <<< "${comp_out}" || fail "Bash completion missing 'rebalance'"
grep -qx "init" <<< "${comp_out}" || fail "Bash completion missing 'init'"

if command -v man >/dev/null 2>&1; then
  man --warnings -E UTF-8 -l "${REPO_ROOT}/man/pelago.1" >/dev/null
  man --warnings -E UTF-8 -l "${REPO_ROOT}/man/pelago-top.1" >/dev/null
  man --warnings -E UTF-8 -l "${REPO_ROOT}/man/pelago-chia-reclaim-zfs.1" >/dev/null
fi

echo "=== 8b. Balancing strategies (equal-used-pct, equal-used, pack) & config abstraction ==="
# Ensure no preset exposes raw MERGERFS_OPTIONS
for preset_f in "${REPO_ROOT}"/share/presets/*.conf; do
  if grep -Eq '^[[:space:]]*MERGERFS_OPTIONS=' "${preset_f}"; then
    fail "Preset $(basename "${preset_f}") should not expose raw MERGERFS_OPTIONS"
  fi
done

# Verify pelago_load_vault synthesizes exact policies from BALANCE_STRATEGY + COLOCATE_DEPTH
strat_check="$(bash -c '
  set -e
  export PELAGO_CONF_DIR="$1"
  export PELAGO_SHARE_DIR="$2"
  source "$3/common.sh"
  for spec in \
    "equal-free:0:mfs" \
    "equal-free:2:mspmfs" \
    "equal-used-pct:0:pfrd" \
    "equal-used-pct:2:msppfrd" \
    "equal-used:0:lus" \
    "equal-used:2:msplus" \
    "pack:0:lfs" \
    "pack:2:msplfs"
  do
    IFS=: read -r st dp exp <<< "${spec}"
    cf="$1/strat_${st}_${dp}.conf"
    cat > "${cf}" <<EOF
VAULT_NAME="s_${dp}"
BALANCE_STRATEGY="${st}"
CACHE_MODE="off"
COLOCATE_DEPTH=${dp}
MIN_FREE_GIB=33
EOF
    pelago_load_vault "strat_${st}_${dp}"
    [[ "${PELAGO_CREATE_POLICY}" == "${exp}" ]] || { echo "MISMATCH ${spec}: got ${PELAGO_CREATE_POLICY}"; exit 1; }
    grep -Fq "category.create=${exp}" <<< "${PELAGO_MOUNT_OPTIONS}"
    grep -Fq "minfreespace=33G" <<< "${PELAGO_MOUNT_OPTIONS}"
    grep -Fq "cache.files=off" <<< "${PELAGO_MOUNT_OPTIONS}"
  done
  echo "POLICIES_OK"
' _ "${PELAGO_CONF_DIR}" "${REPO_ROOT}/share" "${REPO_ROOT}/lib")"
grep -qx "POLICIES_OK" <<< "${strat_check}" || fail "Strategy policy mapping check failed: ${strat_check}"

# Verify equal-used-pct proportional rebalancing on heterogeneous drives (10 MiB vs 20 MiB)
pct_tmp="${tmpdir}/pct_vault"
mkdir -p "${pct_tmp}/disks/disk01/data" "${pct_tmp}/disks/disk02/data" "${pct_tmp}/mnt"
echo "$(( 10 * 1024 * 1024 )) 0" > "${pct_tmp}/disks/disk01/data/.pelago-test-df"
echo "$(( 20 * 1024 * 1024 )) 0" > "${pct_tmp}/disks/disk02/data/.pelago-test-df"
# Put 6 x 1 MiB files on disk01 (60% used) and 0 on disk02 (0% used) -> target is 20% used each (2 MiB on disk01, 4 MiB on disk02)
for k in 1 2 3 4 5 6; do
  dd if=/dev/zero of="${pct_tmp}/disks/disk01/data/item${k}.bin" bs=1048576 count=1 status=none
done

cat > "${PELAGO_CONF_DIR}/pcttest.conf" <<EOF
VAULT_NAME="pcttest"
VAULT_USER="$(id -un)"
VAULT_GROUP="$(id -gn)"
VAULT_MOUNT="${pct_tmp}/mnt"
DISK_MOUNT_BASE="${pct_tmp}/disks"
BRANCH_SUBDIR="data"
BALANCE_STRATEGY="equal-used-pct"
CACHE_MODE="partial"
COLOCATE_DEPTH=0
MIN_FREE_BYTES=$(( 1024 * 1024 ))
REBALANCE_THRESHOLD_BYTES=$(( 1024 * 1024 ))
REBALANCE_HYSTERESIS_BYTES=$(( 128 * 1024 ))
EOF

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${pct_tmp}/disks/disk01/data=RW:${pct_tmp}/disks/disk02/data=RW"
"${PELAGO}" rebalance pcttest >/dev/null

d1_cnt="$(find "${pct_tmp}/disks/disk01/data" -maxdepth 1 -name 'item*.bin' | wc -l)"
d2_cnt="$(find "${pct_tmp}/disks/disk02/data" -maxdepth 1 -name 'item*.bin' | wc -l)"
[[ "${d1_cnt}" == "2" && "${d2_cnt}" == "4" ]] || fail "equal-used-pct expected 2/4 split on 10M/20M drives, got ${d1_cnt}/${d2_cnt}"

# Verify pack mode leaves placement untouched
sed -i 's/^BALANCE_STRATEGY=.*/BALANCE_STRATEGY="pack"/' "${PELAGO_CONF_DIR}/pcttest.conf"
dd if=/dev/zero of="${pct_tmp}/disks/disk01/data/item_pack.bin" bs=1048576 count=1 status=none
pack_plan="$("${PELAGO}" rebalance pcttest --plan)"
grep -Fq "State: PACKING" <<< "${pack_plan}" || fail "Expected PACKING state in --plan"
"${PELAGO}" rebalance pcttest >/dev/null
assert_exists "${pct_tmp}/disks/disk01/data/item_pack.bin"

unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8c. Shared backing-drive pools (DISK_POOL), conflict guards, locking & import ==="
"${PELAGO}" pool --help >/dev/null
"${PELAGO}" pool init main --disks-base "${tmpdir}/jbod" --label-prefix "jbod-" >/dev/null
assert_exists "${PELAGO_POOL_DIR}/main.conf"

# Create two vaults sharing pool 'main'
"${PELAGO}" init sh_media --preset media --pool main --mount "${tmpdir}/mnt/sh_media" >/dev/null
"${PELAGO}" init sh_arch --preset largefile --pool main --mount "${tmpdir}/mnt/sh_arch" >/dev/null
grep -Fq 'DISK_POOL="main"' "${PELAGO_CONF_DIR}/sh_media.conf"
grep -Fq 'BRANCH_SUBDIR="sh_media"' "${PELAGO_CONF_DIR}/sh_media.conf"
if grep -Eq '^VAULT_DISKS=' "${PELAGO_CONF_DIR}/sh_media.conf"; then
  fail "Shared vault sh_media.conf should not contain VAULT_DISKS"
fi

# 1) Strategy conflict resolution: sh_arch (equal-free) vs sh_media (equal-used-pct)
# Both default to REBALANCE_PRIORITY=50; sh_arch wins alphabetically as pool-primary,
# and sh_media auto-resolves to vault scope (warn+demote if explicit REBALANCE_SCOPE=pool).
sed -i 's/^REBALANCE_SCOPE=.*/#/' "${PELAGO_CONF_DIR}/sh_media.conf" 2>/dev/null || true
printf '\nREBALANCE_SCOPE="pool"\n' >> "${PELAGO_CONF_DIR}/sh_media.conf"
err_strat="$("${PELAGO}" rebalance sh_media --plan 2>&1 || true)"
grep -Fq "demoted to 'vault'" <<< "${err_strat}" || fail "Expected demotion warning for explicit REBALANCE_SCOPE=pool conflict, got: ${err_strat}"
sed -i '/^REBALANCE_SCOPE=/d' "${PELAGO_CONF_DIR}/sh_media.conf"

# Resolving by disabling rebalance on secondary vault sh_arch allows sh_media to proceed
sed -i 's/^REBALANCE_ENABLED=.*/REBALANCE_ENABLED=0/' "${PELAGO_CONF_DIR}/sh_arch.conf"
sh_media_st="$("${PELAGO}" status sh_media)"
grep -Fq "Disk Pool  : main" <<< "${sh_media_st}"

# 2) Duplicate BRANCH_SUBDIR guard
cp "${PELAGO_CONF_DIR}/sh_arch.conf" "${PELAGO_CONF_DIR}/sh_dup.conf"
err_dup="$("${PELAGO}" status sh_dup 2>&1 || true)"
grep -Fq "both use BRANCH_SUBDIR='sh_arch'" <<< "${err_dup}" || fail "Expected duplicate BRANCH_SUBDIR error, got: ${err_dup}"
rm -f "${PELAGO_CONF_DIR}/sh_dup.conf"

# 3) DISK_POOL + VAULT_DISKS conflict guard
cp "${PELAGO_CONF_DIR}/sh_media.conf" "${PELAGO_CONF_DIR}/sh_bad.conf"
printf '\nVAULT_DISKS=("01:/dev/null")\n' >> "${PELAGO_CONF_DIR}/sh_bad.conf"
err_vd="$("${PELAGO}" status sh_bad 2>&1 || true)"
grep -Fq "must not also define VAULT_DISKS" <<< "${err_vd}" || fail "Expected VAULT_DISKS+DISK_POOL error, got: ${err_vd}"
rm -f "${PELAGO_CONF_DIR}/sh_bad.conf"

# 4) Pool-level rebalance lock serialization
mkdir -p "${tmpdir}/jbod/disk01/sh_media" "${tmpdir}/jbod/disk02/sh_media"
export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/jbod/disk01/sh_media=RW:${tmpdir}/jbod/disk02/sh_media=RW"
defer_out="$(bash -c 'exec 8>"$1"; flock -x 8; "$2" rebalance sh_media 2>&1' _ "${PELAGO_STATE_DIR}/pelago-pool-main.lock" "${PELAGO}")"
grep -Fq "[DEFER]" <<< "${defer_out}" || fail "Expected pool lock [DEFER] message, got: ${defer_out}"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

# 5) Legacy standalone vault -> pool import migration
cat > "${PELAGO_CONF_DIR}/legacyv.conf" <<EOF
VAULT_NAME="legacyv"
VAULT_USER="$(id -un)"
VAULT_MOUNT="${tmpdir}/mnt/legacyv"
DISK_MOUNT_BASE="${tmpdir}/legacyv-disks"
DISK_LABEL_PREFIX="legacyv-"
EXT4_MKFS_ARGS="-m 0 -T largefile4"
BALANCE_STRATEGY="equal-free"
CACHE_MODE="off"
COLOCATE_DEPTH=0
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-FAKE1"
  "02:/dev/disk/by-id/ata-FAKE2"
)
EOF
"${PELAGO}" pool import legacyv >/dev/null
assert_exists "${PELAGO_POOL_DIR}/legacyv.conf"
grep -Fq 'DISK_POOL="legacyv"' "${PELAGO_CONF_DIR}/legacyv.conf"
if grep -Eq '^VAULT_DISKS=' "${PELAGO_CONF_DIR}/legacyv.conf"; then
  fail "Imported legacyv.conf should no longer contain VAULT_DISKS"
fi
grep -Fq 'ata-FAKE2' "${PELAGO_POOL_DIR}/legacyv.conf"

echo "=== 8d. Per-vault REPLICATION=N & reconciliation on 1->2->3->2->1 ==="
if "${PELAGO}" init badrepl --preset general --replication -2 >/dev/null 2>&1; then
  fail "Expected --replication -2 to be rejected"
fi

mkdir -p "${tmpdir}/repl-disks/disk01/images/albums/trip2026" \
         "${tmpdir}/repl-disks/disk02/images" \
         "${tmpdir}/repl-disks/disk03/images" \
         "${tmpdir}/mnt/repl"
printf 'photo-v1' > "${tmpdir}/repl-disks/disk01/images/albums/trip2026/photo1.jpg"
printf 'loose-v1' > "${tmpdir}/repl-disks/disk01/images/loose.jpg"
touch -d '2026-01-01 00:00:00' "${tmpdir}/repl-disks/disk01/images/albums/trip2026/photo1.jpg"
touch -d '2026-01-01 00:00:00' "${tmpdir}/repl-disks/disk01/images/loose.jpg"

cat > "${PELAGO_POOL_DIR}/replpool.conf" <<EOF
POOL_NAME="replpool"
DISK_MOUNT_BASE="${tmpdir}/repl-disks"
DISK_LABEL_PREFIX="repl-"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-R1"
  "02:/dev/disk/by-id/ata-R2"
  "03:/dev/disk/by-id/ata-R3"
)
EOF

"${PELAGO}" init replvault --preset general --pool replpool --mount "${tmpdir}/mnt/repl" --colocate-depth 1 --replication 2 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="images"|' "${PELAGO_CONF_DIR}/replvault.conf"
grep -Fq 'REPLICATION=2' "${PELAGO_CONF_DIR}/replvault.conf"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/repl-disks/disk01/images=RW:${tmpdir}/repl-disks/disk02/images=RW:${tmpdir}/repl-disks/disk03/images=RW"

repl_plan="$("${PELAGO}" rebalance replvault --plan)"
grep -Fq 'Replication          : 2 (effective: 2 across 3 RW + 0 RO branch(es))' <<< "${repl_plan}"
grep -Fq 'REPLICATION SYNC NEEDED' <<< "${repl_plan}"

# 1 -> 2
"${PELAGO}" rebalance replvault >/dev/null
cnt_dir="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026 -maxdepth 0 -type d | wc -l)"
cnt_file="$(find "${tmpdir}/repl-disks"/disk*/images/loose.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_dir}" -eq 2 ]] || fail "Expected 2 replicas of trip2026 after 1->2, got ${cnt_dir}"
[[ "${cnt_file}" -eq 2 ]] || fail "Expected 2 replicas of loose.jpg after 1->2, got ${cnt_file}"

# Stale replica sync
first_dir_copy="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026/photo1.jpg -type f | head -n 1)"
printf 'photo-v2-updated' > "${first_dir_copy}"
touch -d '2026-06-01 00:00:00' "${first_dir_copy}"
"${PELAGO}" rebalance replvault >/dev/null
for p in "${tmpdir}/repl-disks"/disk*/images/albums/trip2026/photo1.jpg; do
  [[ "$(cat "${p}")" == "photo-v2-updated" ]] || fail "Expected stale replica ${p} to sync to photo-v2-updated"
done

# 2 -> 3
sed -i 's|^REPLICATION=.*|REPLICATION=3|' "${PELAGO_CONF_DIR}/replvault.conf"
"${PELAGO}" rebalance replvault >/dev/null
cnt_dir="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026 -maxdepth 0 -type d | wc -l)"
cnt_file="$(find "${tmpdir}/repl-disks"/disk*/images/loose.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_dir}" -eq 3 ]] || fail "Expected 3 replicas of trip2026 after 2->3, got ${cnt_dir}"
[[ "${cnt_file}" -eq 3 ]] || fail "Expected 3 replicas of loose.jpg after 2->3, got ${cnt_file}"

# 3 -> 2
sed -i 's|^REPLICATION=.*|REPLICATION=2|' "${PELAGO_CONF_DIR}/replvault.conf"
"${PELAGO}" rebalance replvault >/dev/null
cnt_dir="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026 -maxdepth 0 -type d | wc -l)"
cnt_file="$(find "${tmpdir}/repl-disks"/disk*/images/loose.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_dir}" -eq 2 ]] || fail "Expected 2 replicas of trip2026 after 3->2, got ${cnt_dir}"
[[ "${cnt_file}" -eq 2 ]] || fail "Expected 2 replicas of loose.jpg after 3->2, got ${cnt_file}"

# 2 -> 1 (cleanup & consolidation)
sed -i 's|^REPLICATION=.*|REPLICATION=1|' "${PELAGO_CONF_DIR}/replvault.conf"
"${PELAGO}" rebalance replvault >/dev/null
cnt_dir="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026 -maxdepth 0 -type d | wc -l)"
cnt_file="$(find "${tmpdir}/repl-disks"/disk*/images/loose.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_dir}" -eq 1 ]] || fail "Expected 1 copy of trip2026 after 2->1 cleanup, got ${cnt_dir}"
[[ "${cnt_file}" -eq 1 ]] || fail "Expected 1 copy of loose.jpg after 2->1 cleanup, got ${cnt_file}"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8e. External =RO branches & phased REPLICATION=2 migration ==="
mkdir -p "${tmpdir}/ro-src/albums/family" "${tmpdir}/ro-disks/disk01/images" "${tmpdir}/ro-disks/disk02/images" "${tmpdir}/ro-disks/disk03/images" "${tmpdir}/mnt/ro"
printf 'ro-photo-data' > "${tmpdir}/ro-src/albums/family/pic.jpg"
printf 'ro-loose-data' > "${tmpdir}/ro-src/standalone.jpg"
touch -d '2026-02-01 00:00:00' "${tmpdir}/ro-src/albums/family/pic.jpg" "${tmpdir}/ro-src/standalone.jpg"

cat > "${PELAGO_POOL_DIR}/ropool.conf" <<EOF
POOL_NAME="ropool"
DISK_MOUNT_BASE="${tmpdir}/ro-disks"
DISK_LABEL_PREFIX="ro-"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-RO1"
  "02:/dev/disk/by-id/ata-RO2"
  "03:/dev/disk/by-id/ata-RO3"
)
EOF
"${PELAGO}" init rovault --preset general --pool ropool --mount "${tmpdir}/mnt/ro" --colocate-depth 1 --replication 2 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="images"|' "${PELAGO_CONF_DIR}/rovault.conf"

export PELAGO_TEST_MODE=1
if "${PELAGO}" seed-add rovault "${tmpdir}/ro-disks/disk01/images" >/dev/null 2>&1; then
  fail "Expected seed-add inside DISK_MOUNT_BASE to fail"
fi
"${PELAGO}" seed-add rovault "${tmpdir}/ro-src" >/dev/null
grep -Fq 'SEED_PATHS=(' "${PELAGO_CONF_DIR}/rovault.conf" || fail "Expected SEED_PATHS=( in rovault.conf"
grep -Fq "${tmpdir}/ro-src" "${PELAGO_CONF_DIR}/rovault.conf"

export PELAGO_TEST_BRANCHES="${tmpdir}/ro-disks/disk01/images=RW:${tmpdir}/ro-disks/disk02/images=RW:${tmpdir}/ro-disks/disk03/images=RW:${tmpdir}/ro-src=RO"
ro_plan="$("${PELAGO}" rebalance rovault --plan)"
grep -Fq 'across 3 RW + 1 RO branch(es)' <<< "${ro_plan}"
grep -Fq "RO members           : ${tmpdir}/ro-src" <<< "${ro_plan}"

# Phase 1: 1 RO + 1 Pool RW = 2
"${PELAGO}" rebalance rovault >/dev/null
cnt_rw_dir="$(find "${tmpdir}/ro-disks"/disk*/images/albums/family -maxdepth 0 -type d | wc -l)"
cnt_rw_file="$(find "${tmpdir}/ro-disks"/disk*/images/standalone.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_rw_dir}" -eq 1 ]] || fail "Expected 1 RW pool copy of family while RO attached, got ${cnt_rw_dir}"
[[ "${cnt_rw_file}" -eq 1 ]] || fail "Expected 1 RW pool copy of standalone.jpg while RO attached, got ${cnt_rw_file}"
assert_exists "${tmpdir}/ro-src/albums/family/pic.jpg"
assert_exists "${tmpdir}/ro-src/standalone.jpg"

# Phase 2: Detach RO -> 1 -> 2 Pool RW (also test legacy EXTRA_RO_BRANCHES fallback + branch-add/remove aliases)
"${PELAGO}" seed-remove rovault "${tmpdir}/ro-src" >/dev/null
if grep -Fq "${tmpdir}/ro-src" "${PELAGO_CONF_DIR}/rovault.conf"; then
  fail "Expected seed-remove to delete ${tmpdir}/ro-src from rovault.conf"
fi
printf 'EXTRA_RO_BRANCHES=("%s")\n' "${tmpdir}/ro-src" >> "${PELAGO_CONF_DIR}/rovault.conf"
"${PELAGO}" branch-remove rovault "${tmpdir}/ro-src" >/dev/null
if grep -Fq "${tmpdir}/ro-src" "${PELAGO_CONF_DIR}/rovault.conf"; then
  fail "Expected branch-remove to delete legacy EXTRA_RO_BRANCHES entry from rovault.conf"
fi
export PELAGO_TEST_BRANCHES="${tmpdir}/ro-disks/disk01/images=RW:${tmpdir}/ro-disks/disk02/images=RW:${tmpdir}/ro-disks/disk03/images=RW"
"${PELAGO}" rebalance rovault >/dev/null
cnt_rw_dir="$(find "${tmpdir}/ro-disks"/disk*/images/albums/family -maxdepth 0 -type d | wc -l)"
cnt_rw_file="$(find "${tmpdir}/ro-disks"/disk*/images/standalone.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_rw_dir}" -eq 2 ]] || fail "Expected 2 RW pool copies of family after RO detached, got ${cnt_rw_dir}"
[[ "${cnt_rw_file}" -eq 2 ]] || fail "Expected 2 RW pool copies of standalone.jpg after RO detached, got ${cnt_rw_file}"
[[ "$(cat "${tmpdir}/ro-src/albums/family/pic.jpg")" == "ro-photo-data" ]] || fail "External RO source file was modified or deleted!"
[[ "$(cat "${tmpdir}/ro-src/standalone.jpg")" == "ro-loose-data" ]] || fail "External RO source loose file was modified or deleted!"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8f. Pool disk cordon (=NC), uncordon cleanup, drain (=RO), REPLICATION=0 skip & remove-disk ==="
mkdir -p "${tmpdir}/cd-disks/disk01/img" "${tmpdir}/cd-disks/disk02/img" "${tmpdir}/cd-disks/disk03/img" \
         "${tmpdir}/cd-disks/disk01/med" "${tmpdir}/cd-disks/disk02/med" "${tmpdir}/cd-disks/disk03/med" \
         "${tmpdir}/cd-disks/disk01/plt" "${tmpdir}/cd-disks/disk02/plt" "${tmpdir}/cd-disks/disk03/plt" \
         "${tmpdir}/mnt/cd_img" "${tmpdir}/mnt/cd_med" "${tmpdir}/mnt/cd_plt"

cat > "${PELAGO_POOL_DIR}/cdpool.conf" <<EOF
POOL_NAME="cdpool"
DISK_MOUNT_BASE="${tmpdir}/cd-disks"
DISK_LABEL_PREFIX="cd-"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-CD1"
  "02:/dev/disk/by-id/ata-CD2"
  "03:/dev/disk/by-id/ata-CD3"
)
EOF

"${PELAGO}" init cd_img --preset general --pool cdpool --mount "${tmpdir}/mnt/cd_img" --colocate-depth 0 --replication 2 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="img"|' "${PELAGO_CONF_DIR}/cd_img.conf"
"${PELAGO}" init cd_med --preset general --pool cdpool --mount "${tmpdir}/mnt/cd_med" --colocate-depth 0 --replication 1 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="med"|' "${PELAGO_CONF_DIR}/cd_med.conf"
"${PELAGO}" init cd_plt --preset general --pool cdpool --mount "${tmpdir}/mnt/cd_plt" --colocate-depth 0 --replication 0 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="plt"|' "${PELAGO_CONF_DIR}/cd_plt.conf"

printf 'img-data' > "${tmpdir}/cd-disks/disk01/img/a.jpg"
printf 'img-data' > "${tmpdir}/cd-disks/disk02/img/a.jpg"
printf 'med-data' > "${tmpdir}/cd-disks/disk01/med/b.mkv"
printf 'plt-data' > "${tmpdir}/cd-disks/disk01/plt/c.plot"

export PELAGO_TEST_MODE=1
# 1. Cordon disk01 (=NC)
"${PELAGO}" pool cordon cdpool disk01 >/dev/null
grep -Fq '"01"' "${PELAGO_POOL_DIR}/cdpool.conf"

export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk01/img=NC:${tmpdir}/cd-disks/disk02/img=RW:${tmpdir}/cd-disks/disk03/img=RW"
"${PELAGO}" rebalance cd_img >/dev/null
assert_exists "${tmpdir}/cd-disks/disk01/img/a.jpg"
assert_exists "${tmpdir}/cd-disks/disk02/img/a.jpg"
assert_exists "${tmpdir}/cd-disks/disk03/img/a.jpg"

export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk01/med=NC:${tmpdir}/cd-disks/disk02/med=RW:${tmpdir}/cd-disks/disk03/med=RW"
"${PELAGO}" rebalance cd_med >/dev/null
assert_exists "${tmpdir}/cd-disks/disk01/med/b.mkv"

# 2. Uncordon disk01 (=RW) -> prunes excess back to 2
"${PELAGO}" pool uncordon cdpool disk01 >/dev/null
export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk01/img=RW:${tmpdir}/cd-disks/disk02/img=RW:${tmpdir}/cd-disks/disk03/img=RW"
"${PELAGO}" rebalance cd_img >/dev/null
cnt_img="$(find "${tmpdir}/cd-disks"/disk*/img/a.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_img}" -eq 2 ]] || fail "Expected 2 replicas of a.jpg after uncordon cleanup, got ${cnt_img}"

# 3. Drain disk01 (=RO) -> evacuates REPLICATION=2 & REPLICATION=1, skips REPLICATION=0
"${PELAGO}" pool drain cdpool disk01 >/dev/null
export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk01/img=RO:${tmpdir}/cd-disks/disk02/img=RW:${tmpdir}/cd-disks/disk03/img=RW"
"${PELAGO}" rebalance cd_img >/dev/null
assert_not_exists "${tmpdir}/cd-disks/disk01/img/a.jpg"
cnt_img="$(find "${tmpdir}/cd-disks"/disk*/img/a.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_img}" -eq 2 ]] || fail "Expected 2 healthy replicas of a.jpg after drain, got ${cnt_img}"

export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk01/med=RO:${tmpdir}/cd-disks/disk02/med=RW:${tmpdir}/cd-disks/disk03/med=RW"
"${PELAGO}" rebalance cd_med >/dev/null
assert_not_exists "${tmpdir}/cd-disks/disk01/med/b.mkv"
cnt_med="$(find "${tmpdir}/cd-disks"/disk*/med/b.mkv -maxdepth 0 -type f | wc -l)"
[[ "${cnt_med}" -eq 1 ]] || fail "Expected b.mkv moved off disk01, got ${cnt_med}"

export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk01/plt=RO:${tmpdir}/cd-disks/disk02/plt=RW:${tmpdir}/cd-disks/disk03/plt=RW"
"${PELAGO}" rebalance cd_plt >/dev/null
assert_exists "${tmpdir}/cd-disks/disk01/plt/c.plot"

# 4. remove-disk --skip-drain permanently removes disk01 from VAULT_DISKS
"${PELAGO}" pool remove-disk cdpool disk01 --skip-drain >/dev/null
if grep -Fq 'ata-CD1' "${PELAGO_POOL_DIR}/cdpool.conf"; then
  fail "Expected remove-disk to delete ata-CD1 from cdpool.conf VAULT_DISKS"
fi
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8g. Universal --simulate (--dry-run) non-mutating verification ==="
sim_out="$("${PELAGO}" init simvault --preset general --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from init --simulate"
assert_not_exists "${PELAGO_CONF_DIR}/simvault.conf"

sim_out="$("${PELAGO}" pool init simpool --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from pool init --simulate"
assert_not_exists "${PELAGO_POOL_DIR}/simpool.conf"

sim_out="$("${PELAGO}" setup cd_med --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from setup --simulate"

sim_out="$("${PELAGO}" pool setup cdpool --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from pool setup --simulate"

# Test pool drain --simulate & seed-add --simulate & rebalance --dry-run without mutating
sim_ext="${tmpdir}/sim-ext-ro"
mkdir -p "${sim_ext}"
printf 'ext-data' > "${sim_ext}/ext.jpg"
sim_out="$("${PELAGO}" seed-add cd_img "${sim_ext}" --simulate)"
grep -Fq "Simulation Summary" <<< "${sim_out}" || fail "Expected Simulation Summary from seed-add --simulate"
if grep -Fq "${sim_ext}" "${PELAGO_CONF_DIR}/cd_img.conf"; then
  fail "seed-add --simulate should not modify cd_img.conf"
fi

sim_out="$("${PELAGO}" pool drain cdpool disk02 --simulate)"
grep -Fq "Simulation Summary" <<< "${sim_out}" || fail "Expected Simulation Summary from pool drain --simulate"
assert_exists "${tmpdir}/cd-disks/disk02/img/a.jpg"
if grep -Fq '"02"' "${PELAGO_POOL_DIR}/cdpool.conf"; then
  fail "pool drain --simulate should not modify cdpool.conf"
fi

sim_out="$("${PELAGO}" pool remove-disk cdpool disk02 --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from pool remove-disk --simulate"
grep -Fq 'ata-CD2' "${PELAGO_POOL_DIR}/cdpool.conf" || fail "pool remove-disk --simulate should not remove disk02"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk02/img=RW:${tmpdir}/cd-disks/disk03/img=RW"
sim_out="$("${PELAGO}" rebalance cd_img --dry-run)"
grep -Fq "Simulation Summary" <<< "${sim_out}" || fail "Expected Simulation Summary from rebalance --dry-run"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8h. Priority-ordered strategy conflicts, vault-scoped balancing & REPLICATION=-1 reaping ==="
mkdir -p "${tmpdir}/pr-disks"/{disk01,disk02}/{media,archive,scratch,plots}
"${PELAGO}" pool init prpool --disks-base "${tmpdir}/pr-disks" >/dev/null
cat > "${PELAGO_POOL_DIR}/prpool.conf" <<EOF
POOL_NAME="prpool"
DISK_MOUNT_BASE="${tmpdir}/pr-disks"
DISK_LABEL_PREFIX="pr-disk"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-PR1"
  "02:/dev/disk/by-id/ata-PR2"
)
EOF
"${PELAGO}" init pr_media --preset general --pool prpool --mount "${tmpdir}/mnt/pr_media" --strategy equal-used-pct --priority 100 --colocate-depth 0 >/dev/null
"${PELAGO}" init pr_arch --preset general --pool prpool --mount "${tmpdir}/mnt/pr_arch" --strategy equal-used --priority 50 --colocate-depth 0 >/dev/null
"${PELAGO}" init pr_scratch --preset general --pool prpool --mount "${tmpdir}/mnt/pr_scratch" --strategy equal-free --priority 10 --colocate-depth 0 >/dev/null
"${PELAGO}" init pr_plots --preset chia-plots --pool prpool --mount "${tmpdir}/mnt/pr_plots" --priority 20 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="media"|' "${PELAGO_CONF_DIR}/pr_media.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="archive"|' "${PELAGO_CONF_DIR}/pr_arch.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="scratch"|' "${PELAGO_CONF_DIR}/pr_scratch.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="plots"|' "${PELAGO_CONF_DIR}/pr_plots.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/pr_media.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/pr_arch.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/pr_scratch.conf"
printf 'MIN_FREE_BYTES=10\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/pr_plots.conf"

# 1. Verify pr_arch (equal-used, prio 50) resolves to vault scope & equalizes its own bytes
#    without touching pr_media, while pr_scratch (equal-free, prio 10) yields.
printf '5000 1000\n' > "${tmpdir}/pr-disks/disk01/archive/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/pr-disks/disk02/archive/.pelago-test-df"
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/archive/a1.dat" bs=1 count=400 status=none
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/archive/a2.dat" bs=1 count=400 status=none

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/pr-disks/disk01/archive=RW:${tmpdir}/pr-disks/disk02/archive=RW"
arch_plan="$("${PELAGO}" rebalance pr_arch --plan)"
grep -Fq "scope=auto -> vault" <<< "${arch_plan}" || fail "Expected pr_arch auto -> vault, got: ${arch_plan}"
"${PELAGO}" rebalance pr_arch >/dev/null
cnt_d1="$(find "${tmpdir}/pr-disks/disk01/archive" -maxdepth 1 -name 'a*.dat' | wc -l)"
cnt_d2="$(find "${tmpdir}/pr-disks/disk02/archive" -maxdepth 1 -name 'a*.dat' | wc -l)"
[[ "${cnt_d1}" -eq 1 && "${cnt_d2}" -eq 1 ]] || fail "Expected vault-scoped pr_arch to balance 1/1 across disks, got ${cnt_d1}/${cnt_d2}"

export PELAGO_TEST_BRANCHES="${tmpdir}/pr-disks/disk01/scratch=RW:${tmpdir}/pr-disks/disk02/scratch=RW"
printf '5000 1000\n' > "${tmpdir}/pr-disks/disk01/scratch/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/pr-disks/disk02/scratch/.pelago-test-df"
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/scratch/s1.dat" bs=1 count=400 status=none
scratch_out="$("${PELAGO}" rebalance pr_scratch)"
grep -Fq "[YIELD]" <<< "${scratch_out}" || fail "Expected pr_scratch to yield equalization"
assert_exists "${tmpdir}/pr-disks/disk01/scratch/s1.dat"

# 2. Verify REPLICATION=-1 reaping (no preemptive reap, oldest-first, skip EXCLUDE_GLOB, --incoming-size)
rm -f "${tmpdir}/pr-disks/disk01/archive/.pelago-test-df" "${tmpdir}/pr-disks/disk02/archive/.pelago-test-df"
printf '1000 700\n' > "${tmpdir}/pr-disks/disk01/media/.pelago-test-df"
printf '1000 700\n' > "${tmpdir}/pr-disks/disk02/media/.pelago-test-df"
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/plots/old.plot" bs=1 count=80 status=none
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/plots/new.plot" bs=1 count=80 status=none
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/plots/active.tmp" bs=1 count=80 status=none
touch -d '2026-01-01 00:00:00' "${tmpdir}/pr-disks/disk01/plots/old.plot"
touch -d '2026-01-02 00:00:00' "${tmpdir}/pr-disks/disk01/plots/new.plot"

# 2a. Sufficient headroom (300 free >= 100 MIN_FREE_BYTES): must NOT preemptively reap
export PELAGO_TEST_BRANCHES="${tmpdir}/pr-disks/disk01/media=RW:${tmpdir}/pr-disks/disk02/media=RW"
"${PELAGO}" rebalance pr_media >/dev/null
assert_exists "${tmpdir}/pr-disks/disk01/plots/old.plot"

# 2b. Simulate incoming write of 450B (> 200+200 headroom): must project reaping old.plot without deleting
sim_inc="$("${PELAGO}" rebalance pr_media --simulate --incoming-size 450)"
grep -Fq "[REAP]" <<< "${sim_inc}" || fail "Expected [REAP] in --incoming-size simulation, got: ${sim_inc}"
grep -Fq "old.plot" <<< "${sim_inc}" || fail "Expected oldest plot old.plot to be reaped first"
assert_exists "${tmpdir}/pr-disks/disk01/plots/old.plot"

# 2c. Real low-headroom condition (disk01 only 50B free < 100B MIN_FREE_BYTES): reaps old.plot, keeps new.plot & active.tmp, records warning
printf '1000 950\n' > "${tmpdir}/pr-disks/disk01/media/.pelago-test-df"
reap_out="$("${PELAGO}" rebalance pr_media)"
grep -Fq "[REAP]" <<< "${reap_out}" || fail "Expected [REAP] log on low headroom"
assert_not_exists "${tmpdir}/pr-disks/disk01/plots/old.plot"
assert_exists "${tmpdir}/pr-disks/disk01/plots/new.plot"
assert_exists "${tmpdir}/pr-disks/disk01/plots/active.tmp"
pool_st="$("${PELAGO}" pool status prpool)"
grep -Fq "WARNING    : Autonomous reap" <<< "${pool_st}" || fail "Expected persistent reap WARNING in pool status"
grep -Fq "Eff. Free  :" <<< "${pool_st}" || fail "Expected Eff. Free in pool status, got: ${pool_st}"
grep -Fq "(+80 B reapable)" <<< "${pool_st}" || fail "Expected per-drive (+80 B reapable) in pool status, got: ${pool_st}"
pr_med_st="$("${PELAGO}" status pr_media)"
grep -Fq "Eff. Free  :" <<< "${pr_med_st}" || fail "Expected Eff. Free in pr_media status, got: ${pr_med_st}"
grep -Fq "(+80 B reapable)" <<< "${pr_med_st}" || fail "Expected per-drive (+80 B reapable) in pr_media status, got: ${pr_med_st}"
grep -Fq "files) |" <<< "${pr_med_st}" || fail "Expected per-drive file count and bytes in pr_media status, got: ${pr_med_st}"
pr_plt_st="$("${PELAGO}" status pr_plots)"
grep -Fq "Reapable   : 80 B across 1 files" <<< "${pr_plt_st}" || fail "Expected Reapable summary in pr_plots status, got: ${pr_plt_st}"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8i. Outbound full-vault mirrors (MIRROR_PATHS, mirror-add/remove, strict sync) ==="
mkdir -p "${tmpdir}/mir-disks"/{disk01,disk02}/data/shows/showA
mkdir -p "${tmpdir}/mir-disks/disk02/data/shows/showB"
mkdir -p "${tmpdir}/mir-dest"
"${PELAGO}" pool init mirpool --disks-base "${tmpdir}/mir-disks" >/dev/null
cat > "${PELAGO_POOL_DIR}/mirpool.conf" <<EOF
POOL_NAME="mirpool"
DISK_MOUNT_BASE="${tmpdir}/mir-disks"
DISK_LABEL_PREFIX="mir-disk"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-MIR1"
  "02:/dev/disk/by-id/ata-MIR2"
)
EOF
"${PELAGO}" init mirvault --preset general --pool mirpool --mount "${tmpdir}/mnt/mir" --colocate-depth 2 --replication 1 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="data"|' "${PELAGO_CONF_DIR}/mirvault.conf"
printf 'ep1-data' > "${tmpdir}/mir-disks/disk01/data/shows/showA/ep1.mkv"
printf 'ep2-data' > "${tmpdir}/mir-disks/disk02/data/shows/showB/ep2.mkv"
printf 'loose-v1' > "${tmpdir}/mir-disks/disk01/data/root.nfo"
touch -d '2026-01-01 00:00:00' "${tmpdir}/mir-disks/disk01/data/root.nfo"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/mir-disks/disk01/data=RW:${tmpdir}/mir-disks/disk02/data=RW"

# 1. Validation: reject mirror inside DISK_MOUNT_BASE or SEED_PATHS
if "${PELAGO}" mirror-add mirvault "${tmpdir}/mir-disks/disk01/data" >/dev/null 2>&1; then
  fail "Expected mirror-add inside DISK_MOUNT_BASE to fail"
fi
mkdir -p "${tmpdir}/mir-seed"
"${PELAGO}" seed-add mirvault "${tmpdir}/mir-seed" >/dev/null
if "${PELAGO}" seed-add mirvault "${tmpdir}/mir-seed" --mirror >/dev/null 2>&1; then
  fail "Expected mirror-add colliding with SEED_PATHS to fail"
fi
"${PELAGO}" seed-remove mirvault "${tmpdir}/mir-seed" >/dev/null

# 2. Simulate preview before attaching
sim_mir="$("${PELAGO}" mirror-add mirvault "${tmpdir}/mir-dest" --simulate)"
grep -Fq "Projected mirror syncs : 3 unit(s)" <<< "${sim_mir}" || fail "Expected 3 projected mirror syncs in --simulate, got: ${sim_mir}"
assert_not_exists "${tmpdir}/mir-dest/shows/showA/ep1.mkv"
if grep -Fq "${tmpdir}/mir-dest" "${PELAGO_CONF_DIR}/mirvault.conf"; then
  fail "mirror-add --simulate should not modify mirvault.conf"
fi

# 3. Attach via seed-add --mirror & run rebalance -> all units mirrored while pool keeps REPLICATION=1 copies
"${PELAGO}" seed-add mirvault "${tmpdir}/mir-dest" --mirror >/dev/null
grep -Fq 'MIRROR_PATHS=(' "${PELAGO_CONF_DIR}/mirvault.conf" || fail "Expected MIRROR_PATHS=( in mirvault.conf"
mir_st="$("${PELAGO}" status mirvault)"
grep -Fq "Mirrors    : ${tmpdir}/mir-dest" <<< "${mir_st}" || fail "Expected Mirrors line in pelago status"
"${PELAGO}" rebalance mirvault >/dev/null
assert_exists "${tmpdir}/mir-dest/shows/showA/ep1.mkv"
assert_exists "${tmpdir}/mir-dest/shows/showB/ep2.mkv"
assert_exists "${tmpdir}/mir-dest/root.nfo"
assert_exists "${tmpdir}/mir-disks/disk01/data/shows/showA/ep1.mkv"
assert_exists "${tmpdir}/mir-disks/disk02/data/shows/showB/ep2.mkv"

# 4. Update & Delete in vault -> strict 1:1 mirror updates stale unit and prunes deleted unit
printf 'loose-v2-updated' > "${tmpdir}/mir-disks/disk01/data/root.nfo"
touch -d '2026-01-03 00:00:00' "${tmpdir}/mir-disks/disk01/data/root.nfo"
rm -rf "${tmpdir}/mir-disks/disk02/data/shows/showB"
"${PELAGO}" rebalance mirvault >/dev/null
[[ "$(cat "${tmpdir}/mir-dest/root.nfo")" == "loose-v2-updated" ]] || fail "Expected updated root.nfo in mirror"
assert_not_exists "${tmpdir}/mir-dest/shows/showB/ep2.mkv"

# 5. Detach mirror -> config updated, mirror files left intact
"${PELAGO}" mirror-remove mirvault "${tmpdir}/mir-dest" >/dev/null
if grep -Fq "${tmpdir}/mir-dest" "${PELAGO_CONF_DIR}/mirvault.conf"; then
  fail "Expected mirror-remove to delete ${tmpdir}/mir-dest from mirvault.conf"
fi
assert_exists "${tmpdir}/mir-dest/shows/showA/ep1.mkv"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8j. Pool-wide & per-vault write-back staging tiers (REPLICATION<=1 default, TTL, high-water, REPLICATION=-1 gate) ==="
mkdir -p "${tmpdir}/st-disks"/{disk01,disk02}/{media,images,plots}
mkdir -p "${tmpdir}/st-nvme"
"${PELAGO}" pool init stpool --disks-base "${tmpdir}/st-disks" >/dev/null
cat > "${PELAGO_POOL_DIR}/stpool.conf" <<EOF
POOL_NAME="stpool"
DISK_MOUNT_BASE="${tmpdir}/st-disks"
DISK_LABEL_PREFIX="st-disk"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-ST1"
  "02:/dev/disk/by-id/ata-ST2"
)
EOF
"${PELAGO}" init st_media --preset general --pool stpool --mount "${tmpdir}/mnt/st_media" --colocate-depth 0 --replication 1 >/dev/null
"${PELAGO}" init st_images --preset general --pool stpool --mount "${tmpdir}/mnt/st_images" --colocate-depth 0 --replication 2 >/dev/null
"${PELAGO}" init st_plots --preset chia-plots --pool stpool --mount "${tmpdir}/mnt/st_plots" >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="media"|' "${PELAGO_CONF_DIR}/st_media.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="images"|' "${PELAGO_CONF_DIR}/st_images.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="plots"|' "${PELAGO_CONF_DIR}/st_plots.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/st_media.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/st_images.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/st_plots.conf"

# 1. Attach pool-wide staging -> active for plots (-1) & media (1), skipped by default for images (2)
"${PELAGO}" pool stage-add stpool "${tmpdir}/st-nvme" --ttl 1h >/dev/null
grep -Fq "${tmpdir}/st-nvme:1h" "${PELAGO_POOL_DIR}/stpool.conf" || fail "Expected POOL_STAGING_PATHS entry in stpool.conf"
[[ -d "${tmpdir}/st-nvme/media" && -d "${tmpdir}/st-nvme/plots" ]] || fail "Expected staging subdirs for media & plots"
assert_not_exists "${tmpdir}/st-nvme/images"
img_st="$("${PELAGO}" status st_images)"
grep -Fq "skipped (pool staging defaults to REPLICATION<=1" <<< "${img_st}" || fail "Expected skipped note for REPLICATION=2 st_images"

# 2. st_plots (REPLICATION=-1): chia-plots preset defaults to STAGING_TTL=0s (immediate plot offload, ignores .tmp)
grep -Fq 'STAGING_TTL="0s"' "${PELAGO_CONF_DIR}/st_plots.conf" || fail "Expected chia-plots preset to default STAGING_TTL=0s"
printf '5000 1000\n' > "${tmpdir}/st-disks/disk01/plots/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/st-disks/disk02/plots/.pelago-test-df"
dd if=/dev/zero of="${tmpdir}/st-nvme/plots/imm.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/st-nvme/plots/writing.tmp" bs=1 count=150 status=none
export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/st-nvme/plots=RW:${tmpdir}/st-disks/disk01/plots=RW:${tmpdir}/st-disks/disk02/plots=RW"
"${PELAGO}" rebalance st_plots >/dev/null
assert_not_exists "${tmpdir}/st-nvme/plots/imm.plot"
assert_exists "${tmpdir}/st-nvme/plots/writing.tmp"
rm -f "${tmpdir}/st-disks"/disk*/plots/imm.plot

# Override STAGING_TTL="" on st_plots to verify inheriting pool --ttl 1h keeps fresh plot & flushes aged plot
sed -i 's|^STAGING_TTL=.*|STAGING_TTL=""|' "${PELAGO_CONF_DIR}/st_plots.conf"
dd if=/dev/zero of="${tmpdir}/st-nvme/plots/fresh.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/st-nvme/plots/aged.plot" bs=1 count=150 status=none
touch -d '2026-01-01 00:00:00' "${tmpdir}/st-nvme/plots/aged.plot"
"${PELAGO}" rebalance st_plots >/dev/null
assert_exists "${tmpdir}/st-nvme/plots/fresh.plot"
assert_exists "${tmpdir}/st-nvme/plots/writing.tmp"
assert_not_exists "${tmpdir}/st-nvme/plots/aged.plot"
cnt_ap="$(find "${tmpdir}/st-disks"/disk*/plots/aged.plot -maxdepth 0 -type f | wc -l)"
[[ "${cnt_ap}" -eq 1 ]] || fail "Expected aged.plot flushed to pool HDD, got ${cnt_ap}"

# 3. st_media (REPLICATION=1) on pool full of REPLICATION=-1 plots: flushes & reaps oldest plot, and triggers =NC gate when plots exhausted
rm -f "${tmpdir}/st-nvme/plots/fresh.plot" "${tmpdir}/st-nvme/plots/writing.tmp"
printf '1000 920\n' > "${tmpdir}/st-disks/disk01/media/.pelago-test-df"
printf '1000 920\n' > "${tmpdir}/st-disks/disk02/media/.pelago-test-df"
# Place old_victim.plot (150B) on disk01 & disk02 plots dir so REPLICATION=-1 headroom enables flush
rm -f "${tmpdir}/st-disks"/disk*/plots/aged.plot
dd if=/dev/zero of="${tmpdir}/st-disks/disk01/plots/victim1.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/st-disks/disk02/plots/victim2.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/st-nvme/media/movie.mkv" bs=1 count=120 status=none
touch -d '2026-01-01 00:00:00' "${tmpdir}/st-nvme/media/movie.mkv"
export PELAGO_TEST_BRANCHES="${tmpdir}/st-nvme/media=RW:${tmpdir}/st-disks/disk01/media=RW:${tmpdir}/st-disks/disk02/media=RW"
med_reb="$("${PELAGO}" rebalance st_media)"
grep -Fq "[STAGE-FLUSH]" <<< "${med_reb}" || fail "Expected [STAGE-FLUSH] for st_media, got: ${med_reb}"
grep -Fq "[REAP]" <<< "${med_reb}" || fail "Expected [REAP] when flushing st_media onto plot-filled pool, got: ${med_reb}"
assert_not_exists "${tmpdir}/st-nvme/media/movie.mkv"
cnt_mv="$(find "${tmpdir}/st-disks"/disk*/media/movie.mkv -maxdepth 0 -type f | wc -l)"
[[ "${cnt_mv}" -eq 1 ]] || fail "Expected movie.mkv flushed to HDD, got ${cnt_mv}"

# Remove remaining plot & simulate zero free headroom -> test =NC write gate
rm -f "${tmpdir}/st-disks"/disk*/plots/*.plot
printf '1000 920\n' > "${tmpdir}/st-disks/disk01/media/.pelago-test-df"
printf '1000 920\n' > "${tmpdir}/st-disks/disk02/media/.pelago-test-df"
gate_out="$("${PELAGO}" rebalance st_media)"
grep -Fq "[STAGE-GATE]" <<< "${gate_out}" || fail "Expected [STAGE-GATE] =NC warning when pool + plots exhausted, got: ${gate_out}"

# 4. st_images (REPLICATION=2) explicit opt-in via stage-add: immediate 2x replication on first pass, keeps staged copy until TTL expires
mkdir -p "${tmpdir}/st-img-nvme"
printf '5000 1000\n' > "${tmpdir}/st-disks/disk01/images/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/st-disks/disk02/images/.pelago-test-df"
"${PELAGO}" seed-add st_images "${tmpdir}/st-img-nvme" --stage --ttl 1h >/dev/null
printf 'photo-raw' > "${tmpdir}/st-img-nvme/fresh.jpg"
export PELAGO_TEST_BRANCHES="${tmpdir}/st-img-nvme=RW:${tmpdir}/st-disks/disk01/images=RW:${tmpdir}/st-disks/disk02/images=RW"
"${PELAGO}" rebalance st_images >/dev/null
assert_exists "${tmpdir}/st-img-nvme/fresh.jpg"
cnt_ir="$(find "${tmpdir}/st-disks"/disk*/images/fresh.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_ir}" -eq 2 ]] || fail "Expected immediate 2x pool replicas of fresh staged jpg, got ${cnt_ir}"
touch -d '2026-01-01 00:00:00' "${tmpdir}/st-img-nvme/fresh.jpg"
"${PELAGO}" rebalance st_images >/dev/null
assert_not_exists "${tmpdir}/st-img-nvme/fresh.jpg"
cnt_ir="$(find "${tmpdir}/st-disks"/disk*/images/fresh.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_ir}" -eq 2 ]] || fail "Expected 2x pool replicas preserved after TTL unlink of staged copy, got ${cnt_ir}"

# 5. High-water early flush + pool stage-remove flushes remaining files before detaching
printf '1000 100\n' > "${tmpdir}/st-nvme/media/.pelago-test-df"
printf '1000 100\n' > "${tmpdir}/st-disks/disk01/media/.pelago-test-df"
printf '1000 100\n' > "${tmpdir}/st-disks/disk02/media/.pelago-test-df"
dd if=/dev/zero of="${tmpdir}/st-nvme/media/hw.mkv" bs=1 count=100 status=none
# hw.mkv makes s_used = 200 / 1000 -> wait: make base_used 700 so 700+100 = 800 (80% >= 75%)!
printf '1000 700\n' > "${tmpdir}/st-nvme/media/.pelago-test-df"
export PELAGO_TEST_BRANCHES="${tmpdir}/st-nvme/media=RW:${tmpdir}/st-disks/disk01/media=RW:${tmpdir}/st-disks/disk02/media=RW"
hw_out="$("${PELAGO}" rebalance st_media)"
grep -Fq "high-water" <<< "${hw_out}" || fail "Expected high-water flush of fresh file when >=75% full, got: ${hw_out}"
assert_not_exists "${tmpdir}/st-nvme/media/hw.mkv"

# Add a fresh file on staging and test stage-remove flushes it before detaching
printf 'force-flush-data' > "${tmpdir}/st-img-nvme/closing.jpg"
export PELAGO_TEST_BRANCHES="${tmpdir}/st-img-nvme=RW:${tmpdir}/st-disks/disk01/images=RW:${tmpdir}/st-disks/disk02/images=RW"
"${PELAGO}" stage-remove st_images "${tmpdir}/st-img-nvme" >/dev/null
assert_not_exists "${tmpdir}/st-img-nvme/closing.jpg"
cnt_cl="$(find "${tmpdir}/st-disks"/disk*/images/closing.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_cl}" -eq 2 ]] || fail "Expected closing.jpg replicated & flushed on stage-remove, got ${cnt_cl}"

rm -f "${tmpdir}/st-nvme/media/.pelago-test-df"

echo "=== 8k. Performance options (parallel-direct-writes) & ZFS staging tuning detection ==="
# 1. Verify PELAGO_MOUNT_OPTIONS includes parallel-direct-writes=true
(
  # shellcheck source=/dev/null
  source "${REPO_ROOT}/lib/common.sh"
  pelago_load_vault st_media
  grep -Fq "parallel-direct-writes=true" <<< "${PELAGO_MOUNT_OPTIONS}" || fail "Expected parallel-direct-writes=true in PELAGO_MOUNT_OPTIONS, got: ${PELAGO_MOUNT_OPTIONS}"
)

# 2. Verify ZFS tuning detection via mock zfs binary
mkdir -p "${tmpdir}/mockbin"
cat > "${tmpdir}/mockbin/zfs" <<'ZEOF'
#!/usr/bin/env bash
printf 'scratch/landing\t128K\tlz4\tall\tstandard\n'
ZEOF
chmod +x "${tmpdir}/mockbin/zfs"
export PELAGO_TEST_MODE=1 PELAGO_TEST_ZFS=1 PELAGO_ZFS_BIN="${tmpdir}/mockbin/zfs"
zfs_pool_st="$("${PELAGO}" pool status stpool)"
grep -Fq "TIP (ZFS)" <<< "${zfs_pool_st}" || fail "Expected ZFS tuning TIP in pool status, got: ${zfs_pool_st}"
grep -Fq "sudo zfs set recordsize=1M compression=off primarycache=metadata direct=disabled scratch/landing" <<< "${zfs_pool_st}" || fail "Expected full zfs set recommendation in pool status, got: ${zfs_pool_st}"
zfs_vault_st="$("${PELAGO}" status st_media)"
grep -Fq "TIP (ZFS)" <<< "${zfs_vault_st}" || fail "Expected ZFS tuning TIP in vault status, got: ${zfs_vault_st}"

cat > "${tmpdir}/mockbin/zfs" <<'ZEOF'
#!/usr/bin/env bash
printf 'scratch/landing\t1M\toff\tmetadata\tdisabled\n'
ZEOF
chmod +x "${tmpdir}/mockbin/zfs"
zfs_ok_pool="$("${PELAGO}" pool status stpool)"
if grep -Fq "TIP (ZFS)" <<< "${zfs_ok_pool}"; then
  fail "Did not expect ZFS tuning TIP when properties are optimal, got: ${zfs_ok_pool}"
fi
zfs_ok_vault="$("${PELAGO}" status st_media)"
if grep -Fq "TIP (ZFS)" <<< "${zfs_ok_vault}"; then
  fail "Did not expect ZFS tuning TIP on vault when properties are optimal, got: ${zfs_ok_vault}"
fi
unset PELAGO_TEST_ZFS PELAGO_ZFS_BIN

echo "=== 8l. Staging .scratch/ & .temp/ sync exclusion and 24h cleanup ==="
printf '5000 1000\n' > "${tmpdir}/st-disks/disk01/plots/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/st-disks/disk02/plots/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/st-disks/disk01/media/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/st-disks/disk02/media/.pelago-test-df"
mkdir -p "${tmpdir}/st-nvme/plots/.scratch" "${tmpdir}/st-nvme/plots/.temp/sub" \
  "${tmpdir}/st-nvme/media/.scratch" "${tmpdir}/st-nvme/media/.temp"
printf 'fresh-scratch' > "${tmpdir}/st-nvme/plots/.scratch/fresh_scratch.plot"
printf 'old-scratch' > "${tmpdir}/st-nvme/plots/.scratch/old_scratch.plot"
printf 'old-temp' > "${tmpdir}/st-nvme/plots/.temp/sub/old_temp.plot"
printf 'fresh-media-scratch' > "${tmpdir}/st-nvme/media/.scratch/fresh.mkv"
printf 'old-media-temp' > "${tmpdir}/st-nvme/media/.temp/old.mkv"
touch -d '2026-01-01 00:00:00' \
  "${tmpdir}/st-nvme/plots/.scratch/old_scratch.plot" \
  "${tmpdir}/st-nvme/plots/.temp/sub/old_temp.plot" \
  "${tmpdir}/st-nvme/media/.temp/old.mkv"

export PELAGO_TEST_BRANCHES="${tmpdir}/st-nvme/plots=RW:${tmpdir}/st-disks/disk01/plots=RW:${tmpdir}/st-disks/disk02/plots=RW"
sc_plots_out="$("${PELAGO}" rebalance st_plots)"
grep -Fq "[STAGE-SCRATCH]" <<< "${sc_plots_out}" || fail "Expected [STAGE-SCRATCH] cleanup in st_plots rebalance, got: ${sc_plots_out}"

export PELAGO_TEST_BRANCHES="${tmpdir}/st-nvme/media=RW:${tmpdir}/st-disks/disk01/media=RW:${tmpdir}/st-disks/disk02/media=RW"
sc_media_out="$("${PELAGO}" rebalance st_media)"
grep -Fq "[STAGE-SCRATCH]" <<< "${sc_media_out}" || fail "Expected [STAGE-SCRATCH] cleanup in st_media rebalance, got: ${sc_media_out}"

assert_exists "${tmpdir}/st-nvme/plots/.scratch/fresh_scratch.plot"
assert_exists "${tmpdir}/st-nvme/media/.scratch/fresh.mkv"
assert_not_exists "${tmpdir}/st-nvme/plots/.scratch/old_scratch.plot"
assert_not_exists "${tmpdir}/st-nvme/plots/.temp/sub/old_temp.plot"
assert_not_exists "${tmpdir}/st-nvme/plots/.temp/sub"
assert_not_exists "${tmpdir}/st-nvme/media/.temp/old.mkv"
[[ -d "${tmpdir}/st-nvme/plots/.scratch" && -d "${tmpdir}/st-nvme/plots/.temp" ]] || fail "Expected top-level .scratch and .temp dirs preserved for plots"
[[ -d "${tmpdir}/st-nvme/media/.scratch" && -d "${tmpdir}/st-nvme/media/.temp" ]] || fail "Expected top-level .scratch and .temp dirs preserved for media"

for d_i in disk01 disk02; do
  assert_not_exists "${tmpdir}/st-disks/${d_i}/plots/.scratch"
  assert_not_exists "${tmpdir}/st-disks/${d_i}/plots/.temp"
  assert_not_exists "${tmpdir}/st-disks/${d_i}/media/.scratch"
  assert_not_exists "${tmpdir}/st-disks/${d_i}/media/.temp"
done

# Detaching pool staging must ignore remaining fresh .scratch/ files rather than failing as un-flushed
"${PELAGO}" pool stage-remove stpool "${tmpdir}/st-nvme" >/dev/null
if grep -Fq "${tmpdir}/st-nvme" "${PELAGO_POOL_DIR}/stpool.conf"; then
  fail "Expected pool stage-remove to delete ${tmpdir}/st-nvme from stpool.conf"
fi
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8m. Parallel multi-disk staging flush, replication waves & pelago-top live dashboard ==="
mkdir -p "${tmpdir}/p4-disks"/{disk01,disk02,disk03,disk04}/{plots,images}
mkdir -p "${tmpdir}/p4-nvme"
"${PELAGO}" pool init p4pool --disks-base "${tmpdir}/p4-disks" >/dev/null
cat > "${PELAGO_POOL_DIR}/p4pool.conf" <<EOF
POOL_NAME="p4pool"
DISK_MOUNT_BASE="${tmpdir}/p4-disks"
DISK_LABEL_PREFIX="p4-disk"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-P41"
  "02:/dev/disk/by-id/ata-P42"
  "03:/dev/disk/by-id/ata-P43"
  "04:/dev/disk/by-id/ata-P44"
)
EOF
"${PELAGO}" init p4_plots --preset chia-plots --pool p4pool --mount "${tmpdir}/mnt/p4_plots" >/dev/null
"${PELAGO}" init p4_img --preset general --pool p4pool --mount "${tmpdir}/mnt/p4_img" --colocate-depth 0 --replication 2 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="plots"|' "${PELAGO_CONF_DIR}/p4_plots.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="images"|' "${PELAGO_CONF_DIR}/p4_img.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/p4_plots.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\nUSE_POOL_STAGING=1\n' >> "${PELAGO_CONF_DIR}/p4_img.conf"

"${PELAGO}" pool stage-add p4pool "${tmpdir}/p4-nvme" --ttl 1h >/dev/null
for d_i in disk01 disk02 disk03 disk04; do
  printf '5000 1000\n' > "${tmpdir}/p4-disks/${d_i}/plots/.pelago-test-df"
  printf '5000 1000\n' > "${tmpdir}/p4-disks/${d_i}/images/.pelago-test-df"
done

# 1. Stage 4 plots onto NVMe and verify single parallel flush fans out 1 plot to each HDD
for idx in 1 2 3 4; do
  dd if=/dev/zero of="${tmpdir}/p4-nvme/plots/p${idx}.plot" bs=1 count=150 status=none
done
export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/p4-nvme/plots=RW:${tmpdir}/p4-disks/disk01/plots=RW:${tmpdir}/p4-disks/disk02/plots=RW:${tmpdir}/p4-disks/disk03/plots=RW:${tmpdir}/p4-disks/disk04/plots=RW"
"${PELAGO}" rebalance p4_plots >/dev/null
for idx in 1 2 3 4; do
  assert_not_exists "${tmpdir}/p4-nvme/plots/p${idx}.plot"
done
for d_i in disk01 disk02 disk03 disk04; do
  cnt_d="$(find "${tmpdir}/p4-disks/${d_i}/plots" -maxdepth 1 -name 'p*.plot' -type f | wc -l)"
  [[ "${cnt_d}" -eq 1 ]] || fail "Expected parallel staging flush to spread 1 plot onto ${d_i}, got ${cnt_d}"
done

# 2. Parallel replication wave from staging for REPLICATION=2 vault
dd if=/dev/zero of="${tmpdir}/p4-nvme/images/photo1.jpg" bs=1 count=150 status=none
export PELAGO_TEST_BRANCHES="${tmpdir}/p4-nvme/images=RW:${tmpdir}/p4-disks/disk01/images=RW:${tmpdir}/p4-disks/disk02/images=RW:${tmpdir}/p4-disks/disk03/images=RW:${tmpdir}/p4-disks/disk04/images=RW"
"${PELAGO}" rebalance p4_img >/dev/null
cnt_p1="$(find "${tmpdir}/p4-disks"/disk*/images/photo1.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_p1}" -eq 2 ]] || fail "Expected parallel replica wave to create 2 copies of photo1.jpg, got ${cnt_p1}"

# 3. Verify pelago top & pelago-top render active .pelago-meta transfers, Eff. Free, and incoming .tmp writes
mkdir -p "${tmpdir}/p4-disks/disk01/plots/.rebalance.test123"
dd if=/dev/zero of="${tmpdir}/p4-disks/disk01/plots/.rebalance.test123/payload" bs=1 count=100 status=none
printf 'STAGE-FLUSH\tp4_plots\tlanding\tdisk01\tfile\t200\t1700000000\tlive_plot.plot\n' \
  > "${tmpdir}/p4-disks/disk01/plots/.rebalance.test123/.pelago-meta"
dd if=/dev/zero of="${tmpdir}/p4-nvme/plots/incoming.plot.tmp" bs=1 count=120 status=none
unset PELAGO_TEST_BRANCHES
top_all="$("${PELAGO}" top --pool p4pool --once)"
grep -Fq "Eff. Free:" <<< "${top_all}" || fail "Expected Eff. Free in pelago top output, got: ${top_all}"
grep -Fq "[STAGE-FLUSH]" <<< "${top_all}" || fail "Expected [STAGE-FLUSH] active transfer in pelago top, got: ${top_all}"
grep -Fq "50%" <<< "${top_all}" || fail "Expected 50% progress bar in pelago top, got: ${top_all}"
grep -Fq "<- STAGE-FLUSH (p4_plots 50%)" <<< "${top_all}" || fail "Expected disk01 activity label in pelago top, got: ${top_all}"
grep -Fq "writing: 1 .tmp" <<< "${top_all}" || fail "Expected incoming .tmp writer indicator in pelago top, got: ${top_all}"

top_v="$("${REPO_ROOT}/bin/pelago-top" p4_plots --once)"
grep -Fq "live_plot.plot" <<< "${top_v}" || fail "Expected pelago-top <vault> --once to show active unit, got: ${top_v}"
grep -Fq "USAGE (SYS I/O)" <<< "${top_v}" || fail "Expected 'USAGE (SYS I/O)' header in pelago-top, got: ${top_v}"
grep -Fq "RECONCILER ACTIVITY" <<< "${top_v}" || fail "Expected 'RECONCILER ACTIVITY' header in pelago-top, got: ${top_v}"
if grep -Fq "[Bar I/O:" <<< "${top_v}"; then
  fail "Did not expect inline color legend on main pelago-top screen, got: ${top_v}"
fi
top_help="$("${REPO_ROOT}/bin/pelago-top" --help)"
grep -Fq "h / H / ?" <<< "${top_help}" || fail "Expected 'h / H / ?' key in pelago-top --help, got: ${top_help}"

# Verify no line wrapping, smart middle-truncation, and top-anchored height limiting
long_plot="plot-k32-c07-2026-11-19-14-35-49254805353d426c14ab34ddc87e767ee4e001cdad57724c193f7bb5d8553a32.plot"
printf 'STAGE-FLUSH\tp4_plots\tlanding\tdisk01\tfile\t200\t1700000000\t%s\n' "${long_plot}" \
  > "${tmpdir}/p4-disks/disk01/plots/.rebalance.test123/.pelago-meta"
mkdir -p "${PELAGO_STATE_DIR}/p4_plots"
: > "${PELAGO_STATE_DIR}/p4_plots/rebalance.log"
for log_i in 1 2 3 4 5 6 7 8; do
  printf '[2099-11-19 14:40:4%d] [STAGE-FLUSH] Moving (ttl, idle=61s) file /scratch/landing/plots:%s (77.96 GiB) -> disk01\n' \
    "${log_i}" "${long_plot}" >> "${PELAGO_STATE_DIR}/p4_plots/rebalance.log"
done

top_fit="$(PELAGO_TOP_COLS=120 PELAGO_TOP_ROWS=26 "${REPO_ROOT}/bin/pelago-top" --pool p4pool --once)"
max_fit_len="$(awk '{ if (length > m) m = length } END { print m + 0 }' <<< "${top_fit}")"
fit_lines="$(wc -l <<< "${top_fit}")"
(( max_fit_len <= 120 )) || fail "Expected max line width <= 120, got ${max_fit_len}: ${top_fit}"
(( fit_lines <= 26 )) || fail "Expected total lines <= 26, got ${fit_lines}"
head -n 1 <<< "${top_fit}" | grep -Fq "Live Monitor" || fail "Expected row 1 anchored to Live Monitor title"
grep -Eq '\[STAGE-FLUSH\].*plot-k32-c07-.*\.\.\..*\.plot' <<< "${top_fit}" || fail "Expected middle-truncated plot name in transfer row, got: ${top_fit}"
grep -Eq '\[STAGE-FLUSH\] Moving.*plot-k32-.*\.\.\..*\.plot \(77\.96 GiB\) -> disk01' <<< "${top_fit}" || fail "Expected middle-truncated log line preserving destination, got: ${top_fit}"

# Dynamic log height budget: 21 rows -> 1 log line; 19 rows -> logs omitted cleanly; 10 rows -> body clipped with overflow line
top_21="$(PELAGO_TOP_COLS=120 PELAGO_TOP_ROWS=21 "${REPO_ROOT}/bin/pelago-top" --pool p4pool --once)"
(( $(wc -l <<< "${top_21}") <= 21 )) || fail "Expected <= 21 lines at PELAGO_TOP_ROWS=21"
grep -Fq "RECENT RECONCILER LOGS" <<< "${top_21}" || fail "Expected RECENT RECONCILER LOGS with 21 rows"
(( $(grep -Ec '^  \[[0-9]{4}-' <<< "${top_21}") == 1 )) || fail "Expected exactly 1 log line at PELAGO_TOP_ROWS=21, got: ${top_21}"

top_19="$(PELAGO_TOP_COLS=120 PELAGO_TOP_ROWS=19 "${REPO_ROOT}/bin/pelago-top" --pool p4pool --once)"
(( $(wc -l <<< "${top_19}") <= 19 )) || fail "Expected <= 19 lines at PELAGO_TOP_ROWS=19"
if grep -Fq "RECENT RECONCILER LOGS" <<< "${top_19}"; then
  fail "Expected logs section omitted cleanly when height too tight (19 rows), got: ${top_19}"
fi

top_10="$(PELAGO_TOP_COLS=120 PELAGO_TOP_ROWS=10 "${REPO_ROOT}/bin/pelago-top" --pool p4pool --once)"
(( $(wc -l <<< "${top_10}") <= 10 )) || fail "Expected <= 10 lines at PELAGO_TOP_ROWS=10"
head -n 1 <<< "${top_10}" | grep -Fq "Live Monitor" || fail "Expected top row still anchored at PELAGO_TOP_ROWS=10"
grep -Fq "more line(s) hidden" <<< "${top_10}" || fail "Expected overflow notice at PELAGO_TOP_ROWS=10, got: ${top_10}"

top_72="$(PELAGO_TOP_COLS=72 PELAGO_TOP_ROWS=24 "${REPO_ROOT}/bin/pelago-top" --pool p4pool --once)"
max_72_len="$(awk '{ if (length > m) m = length } END { print m + 0 }' <<< "${top_72}")"
(( max_72_len <= 72 )) || fail "Expected every line clipped <= 72 cols at PELAGO_TOP_COLS=72, got ${max_72_len}: ${top_72}"
rm -f "${PELAGO_STATE_DIR}/p4_plots/rebalance.log"

rm -rf "${tmpdir}/p4-disks/disk01/plots/.rebalance.test123"
top_idle="$("${REPO_ROOT}/bin/pelago-top" p4_plots --once)"
grep -Fq "(no active reconciler transfers in flight)" <<< "${top_idle}" || fail "Expected idle transfer notice when no workers active, got: ${top_idle}"

"${PELAGO}" pool stage-remove p4pool "${tmpdir}/p4-nvme" --skip-flush >/dev/null
unset PELAGO_TEST_MODE

echo "=== 8n. Cross-vault priority preemption & REPLICATION>1 precedence ==="
mkdir -p "${tmpdir}/preempt-disks"/{disk01,disk02,disk03}/{plots,images}
mkdir -p "${tmpdir}/preempt-nvme"
"${PELAGO}" pool init st_preempt_pool --disks-base "${tmpdir}/preempt-disks" >/dev/null
cat > "${PELAGO_POOL_DIR}/st_preempt_pool.conf" <<EOF
POOL_NAME="st_preempt_pool"
DISK_MOUNT_BASE="${tmpdir}/preempt-disks"
DISK_LABEL_PREFIX="preempt-disk"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-PR1"
  "02:/dev/disk/by-id/ata-PR2"
  "03:/dev/disk/by-id/ata-PR3"
)
EOF
"${PELAGO}" init st_pr_plots --preset chia-plots --pool st_preempt_pool --mount "${tmpdir}/mnt/st_pr_plots" >/dev/null
"${PELAGO}" init st_pr_images --preset general --pool st_preempt_pool --mount "${tmpdir}/mnt/st_pr_images" --colocate-depth 0 --replication 2 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="plots"|' "${PELAGO_CONF_DIR}/st_pr_plots.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="images"|' "${PELAGO_CONF_DIR}/st_pr_images.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\nREBALANCE_PRIORITY=20\n' >> "${PELAGO_CONF_DIR}/st_pr_plots.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\nREBALANCE_PRIORITY=50\n' >> "${PELAGO_CONF_DIR}/st_pr_images.conf"

"${PELAGO}" pool stage-add st_preempt_pool "${tmpdir}/preempt-nvme" --ttl 0s >/dev/null
for d_i in disk01 disk02 disk03; do
  printf '5000 1000\n' > "${tmpdir}/preempt-disks/${d_i}/plots/.pelago-test-df"
  printf '5000 1000\n' > "${tmpdir}/preempt-disks/${d_i}/images/.pelago-test-df"
done

# 1. Under-replicated REPLICATION=2 sibling must preempt REPLICATION=-1 staging flush
# Also export PELAGO_CONF (mirroring systemd->runuser privilege drop) to ensure sibling lookup ignores stale PELAGO_CONF.
dd if=/dev/zero of="${tmpdir}/preempt-nvme/plots/p1.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/preempt-disks/disk01/images/photo_urgent.jpg" bs=1 count=150 status=none

export PELAGO_TEST_MODE=1
export PELAGO_TEST_PREEMPT=1
export PELAGO_TEST_AUTO_BRANCHES=1
preempt_out="$(PELAGO_CONF="${PELAGO_CONF_DIR}/st_pr_plots.conf" "${PELAGO}" rebalance st_pr_plots)"
grep -Fq "[PREEMPT] Yielding pool 'st_preempt_pool' (preflight) to higher-priority vault 'st_pr_images' (replica-sync)." <<< "${preempt_out}" || fail "Expected preflight preemption to st_pr_images, got: ${preempt_out}"
line_repl="$(grep -n '\[REPLICATE\] Copying file disk01:photo_urgent.jpg' <<< "${preempt_out}" | head -n1 | cut -d: -f1 || true)"
line_stage="$(grep -n '\[STAGE-FLUSH\] Moving' <<< "${preempt_out}" | head -n1 | cut -d: -f1 || true)"
[[ -n "${line_repl}" && -n "${line_stage}" && "${line_repl}" -lt "${line_stage}" ]] || fail "Expected [REPLICATE] copy before [STAGE-FLUSH], got repl=${line_repl:-none}, stage=${line_stage:-none}, out=${preempt_out}"
cnt_urgent="$(find "${tmpdir}/preempt-disks"/disk*/images/photo_urgent.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_urgent}" -eq 2 ]] || fail "Expected 2 replicas of photo_urgent.jpg after preemption, got ${cnt_urgent}"
assert_not_exists "${tmpdir}/preempt-nvme/plots/p1.plot"

# 2. End-of-pass sibling chaining: clean higher-priority pass chains lower-priority staging flush
dd if=/dev/zero of="${tmpdir}/preempt-nvme/plots/p2.plot" bs=1 count=150 status=none
"${PELAGO}" rebalance st_pr_images >/dev/null
assert_not_exists "${tmpdir}/preempt-nvme/plots/p2.plot"
cnt_p2="$(find "${tmpdir}/preempt-disks"/disk*/plots/p2.plot -maxdepth 0 -type f | wc -l)"
[[ "${cnt_p2}" -eq 1 ]] || fail "Expected end-of-pass chaining from st_pr_images to flush p2.plot, got ${cnt_p2}"

"${PELAGO}" pool stage-remove st_preempt_pool "${tmpdir}/preempt-nvme" --skip-flush >/dev/null
unset PELAGO_TEST_MODE PELAGO_TEST_PREEMPT PELAGO_TEST_AUTO_BRANCHES

echo "=== 8o. Generic reconciler no-change log silencing & resume ==="
mkdir -p "${tmpdir}/log-disks"/{disk01,disk02}/images
"${PELAGO}" pool init st_log_pool --disks-base "${tmpdir}/log-disks" >/dev/null
cat > "${PELAGO_POOL_DIR}/st_log_pool.conf" <<EOF
POOL_NAME="st_log_pool"
DISK_MOUNT_BASE="${tmpdir}/log-disks"
DISK_LABEL_PREFIX="log-disk"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-LG1"
  "02:/dev/disk/by-id/ata-LG2"
)
EOF
"${PELAGO}" init st_log_img --preset general --pool st_log_pool --mount "${tmpdir}/mnt/st_log_img" --colocate-depth 0 --replication 2 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="images"|' "${PELAGO_CONF_DIR}/st_log_img.conf"
printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\nRECONCILE_LOG_QUIET_AFTER="15m"\n' >> "${PELAGO_CONF_DIR}/st_log_img.conf"
printf '5000 1000\n' > "${tmpdir}/log-disks/disk01/images/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/log-disks/disk02/images/.pelago-test-df"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_AUTO_BRANCHES=1
log_pool_lock="${PELAGO_STATE_DIR}/pelago-pool-st_log_pool.lock"
vault_log_file="${PELAGO_STATE_DIR}/st_log_img/rebalance.log"

# 1. Pool lock held -> logs [DEFER] at 0m and +5m, emits [NO-CHANGE] at +15m, then silences at +20m & +25m
o0="$(bash -c 'exec 7>"$1"; flock -x 7; PELAGO_TEST_NOW=10000 "$2" rebalance st_log_img 2>&1' _ "${log_pool_lock}" "${PELAGO}")"
grep -Fq "[DEFER]" <<< "${o0}" || fail "Expected [DEFER] at T=0m, got: ${o0}"
[[ "$(wc -l < "${vault_log_file}")" -eq 1 ]] || fail "Expected 1 log line at T=0m"

o5="$(bash -c 'exec 7>"$1"; flock -x 7; PELAGO_TEST_NOW=10300 "$2" rebalance st_log_img 2>&1' _ "${log_pool_lock}" "${PELAGO}")"
grep -Fq "[DEFER]" <<< "${o5}" || fail "Expected [DEFER] at T=+5m, got: ${o5}"
[[ "$(wc -l < "${vault_log_file}")" -eq 2 ]] || fail "Expected 2 log lines at T=+5m"

o15="$(bash -c 'exec 7>"$1"; flock -x 7; PELAGO_TEST_NOW=10900 "$2" rebalance st_log_img 2>&1' _ "${log_pool_lock}" "${PELAGO}")"
grep -Fq "[NO-CHANGE]" <<< "${o15}" || fail "Expected [NO-CHANGE] at T=+15m, got: ${o15}"
grep -Fq "silencing reconciler logs until state changes" <<< "${o15}" || fail "Expected silencing notice at T=+15m, got: ${o15}"
[[ "$(wc -l < "${vault_log_file}")" -eq 3 ]] || fail "Expected 3 log lines at T=+15m"

o20="$(bash -c 'exec 7>"$1"; flock -x 7; PELAGO_TEST_NOW=11200 "$2" rebalance st_log_img 2>&1' _ "${log_pool_lock}" "${PELAGO}")"
[[ -z "${o20}" ]] || fail "Expected silent output at T=+20m, got: ${o20}"
[[ "$(wc -l < "${vault_log_file}")" -eq 3 ]] || fail "Expected log lines to stay 3 at T=+20m"

o25="$(bash -c 'exec 7>"$1"; flock -x 7; PELAGO_TEST_NOW=11500 "$2" rebalance st_log_img 2>&1' _ "${log_pool_lock}" "${PELAGO}")"
[[ -z "${o25}" ]] || fail "Expected silent output at T=+25m, got: ${o25}"
[[ "$(wc -l < "${vault_log_file}")" -eq 3 ]] || fail "Expected log lines to stay 3 at T=+25m"

st_silenced="$("${PELAGO}" status st_log_img)"
grep -Fq "Log status : silenced (unchanged in DEFER; 3 suppressed pass(es))" <<< "${st_silenced}" || fail "Expected silenced status in pelago status, got: ${st_silenced}"

# 2. Pool lock released & under-replicated file added -> emits [RESUME] + [REPLICATE]
dd if=/dev/zero of="${tmpdir}/log-disks/disk01/images/resume_photo.jpg" bs=1 count=150 status=none
res_out="$(PELAGO_TEST_NOW=12000 "${PELAGO}" rebalance st_log_img 2>&1)"
grep -Fq "[RESUME] Vault 'st_log_img' active again after 3 silenced no-change check(s)" <<< "${res_out}" || fail "Expected [RESUME] log when active again, got: ${res_out}"
grep -Fq "[REPLICATE] Copying file disk01:resume_photo.jpg" <<< "${res_out}" || fail "Expected [REPLICATE] on resume, got: ${res_out}"
assert_exists "${tmpdir}/log-disks/disk02/images/resume_photo.jpg"

st_resumed="$("${PELAGO}" status st_log_img)"
if grep -Fq "Log status : silenced" <<< "${st_resumed}"; then
  fail "Did not expect silenced status after resume, got: ${st_resumed}"
fi

# 3. Lock-busy ('already running') silencing via reconcile-busy.state
vault_lock_file="${PELAGO_STATE_DIR}/st_log_img/rebalance.lock"
b0="$(bash -c 'exec 6>"$1"; flock -x 6; PELAGO_TEST_NOW=20000 "$2" rebalance st_log_img 2>&1' _ "${vault_lock_file}" "${PELAGO}")"
grep -Fq "is already running" <<< "${b0}" || fail "Expected initial already-running notice, got: ${b0}"
b15="$(bash -c 'exec 6>"$1"; flock -x 6; PELAGO_TEST_NOW=20900 "$2" rebalance st_log_img 2>&1' _ "${vault_lock_file}" "${PELAGO}")"
grep -Fq "[NO-CHANGE]" <<< "${b15}" || fail "Expected [NO-CHANGE] on repeated lock-busy, got: ${b15}"
b20="$(bash -c 'exec 6>"$1"; flock -x 6; PELAGO_TEST_NOW=21200 "$2" rebalance st_log_img 2>&1' _ "${vault_lock_file}" "${PELAGO}")"
[[ -z "${b20}" ]] || fail "Expected silent lock-busy output after silencing, got: ${b20}"

unset PELAGO_TEST_MODE PELAGO_TEST_AUTO_BRANCHES

echo "=== 8p. Transient/removable & pool-wide outbound mirrors ==="
mkdir -p "${tmpdir}/tm-disks"/{disk01,disk02}/{images,docs,scratch,ephem}
mkdir -p "${tmpdir}/tm-usb" "${tmpdir}/tm-reqmnt" "${tmpdir}/tm-add" "${tmpdir}/tm-arch" "${tmpdir}/tm-inc"
"${PELAGO}" pool init st_tm_pool --disks-base "${tmpdir}/tm-disks" >/dev/null
cat > "${PELAGO_POOL_DIR}/st_tm_pool.conf" <<EOF
POOL_NAME="st_tm_pool"
DISK_MOUNT_BASE="${tmpdir}/tm-disks"
DISK_LABEL_PREFIX="tm-disk"
EXT4_MKFS_ARGS="-m 0"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-TM1"
  "02:/dev/disk/by-id/ata-TM2"
)
EOF
"${PELAGO}" init tm_img --preset general --pool st_tm_pool --mount "${tmpdir}/mnt/tm_img" --colocate-depth 0 --replication 2 >/dev/null
"${PELAGO}" init tm_docs --preset general --pool st_tm_pool --mount "${tmpdir}/mnt/tm_docs" --colocate-depth 1 --replication 1 >/dev/null
"${PELAGO}" init tm_ephem --preset chia-plots --pool st_tm_pool --mount "${tmpdir}/mnt/tm_ephem" >/dev/null
"${PELAGO}" init tm_zero --preset general --pool st_tm_pool --mount "${tmpdir}/mnt/tm_zero" --colocate-depth 0 --replication 0 >/dev/null
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="images"|' "${PELAGO_CONF_DIR}/tm_img.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="docs"|' "${PELAGO_CONF_DIR}/tm_docs.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="ephem"|' "${PELAGO_CONF_DIR}/tm_ephem.conf"
sed -i 's|^BRANCH_SUBDIR=.*|BRANCH_SUBDIR="scratch"|' "${PELAGO_CONF_DIR}/tm_zero.conf"
for tv in tm_img tm_docs tm_ephem tm_zero; do
  printf 'MIN_FREE_BYTES=100\nREBALANCE_THRESHOLD_BYTES=10\n' >> "${PELAGO_CONF_DIR}/${tv}.conf"
done
for d_i in disk01 disk02; do
  for s_i in images docs scratch ephem; do
    printf '10000 1000\n' > "${tmpdir}/tm-disks/${d_i}/${s_i}/.pelago-test-df"
  done
done

printf 'alpha-data' > "${tmpdir}/tm-disks/disk01/images/a.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/a.jpg" "${tmpdir}/tm-disks/disk02/images/a.jpg"
printf 'beta-data!' > "${tmpdir}/tm-disks/disk01/images/b.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/b.jpg" "${tmpdir}/tm-disks/disk02/images/b.jpg"
mkdir -p "${tmpdir}/tm-disks/disk01/docs/work" "${tmpdir}/tm-disks/disk02/docs/disk02_only"
printf 'doc1' > "${tmpdir}/tm-disks/disk01/docs/work/doc1.txt"
printf 'doc2' > "${tmpdir}/tm-disks/disk02/docs/disk02_only/f2.txt"
printf 'plot1' > "${tmpdir}/tm-disks/disk01/ephem/p1.plot"
printf 'zero1' > "${tmpdir}/tm-disks/disk01/scratch/z1.dat"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_AUTO_BRANCHES=1
export PELAGO_TEST_NOW=100000

# 1. pool mirror-add --transient --simulate is read-only & projects per-vault behavior
sim_pm_out="$("${PELAGO}" pool mirror-add st_tm_pool "${tmpdir}/tm-usb" --transient --simulate)"
grep -Fq "Would add" <<< "${sim_pm_out}" || fail "Expected 'Would add' in pool mirror-add --simulate, got: ${sim_pm_out}"
grep -Fq "Would enable pool mirror for 'tm_img'" <<< "${sim_pm_out}" || fail "Expected tm_img enabled in --simulate, got: ${sim_pm_out}"
grep -Fq "Would enable pool mirror for 'tm_docs'" <<< "${sim_pm_out}" || fail "Expected tm_docs enabled in --simulate, got: ${sim_pm_out}"
grep -Fq "Would skip pool mirror for ephemeral vault 'tm_ephem'" <<< "${sim_pm_out}" || fail "Expected tm_ephem skipped in --simulate, got: ${sim_pm_out}"
grep -Fq "Projected mirror syncs : 2 unit(s)" <<< "${sim_pm_out}" || fail "Expected projected mirror syncs in --simulate, got: ${sim_pm_out}"
assert_not_exists "${tmpdir}/tm-usb/.pelago-mirror-id"
assert_not_exists "${tmpdir}/tm-usb/images"
if grep -Fq "POOL_MIRROR_PATHS" "${PELAGO_POOL_DIR}/st_tm_pool.conf"; then
  fail "pool mirror-add --simulate must not mutate pool conf"
fi

# 2. Live pool mirror-add --transient (defaults: mode=mirror, maxdel=25, stale=14d) + USE_POOL_MIRROR=1 opt-in + cross-owner conflict
printf 'USE_POOL_MIRROR=1\n' >> "${PELAGO_CONF_DIR}/tm_zero.conf"
"${PELAGO}" pool mirror-add st_tm_pool "${tmpdir}/tm-usb" --transient >/dev/null
assert_exists "${tmpdir}/tm-usb/.pelago-mirror-id"
grep -Fq "scope=pool" "${tmpdir}/tm-usb/.pelago-mirror-id" || fail "Expected scope=pool in sentinel"
grep -Fq "owner=st_tm_pool" "${tmpdir}/tm-usb/.pelago-mirror-id" || fail "Expected owner=st_tm_pool in sentinel"
grep -Fq "POOL_MIRROR_PATHS=(" "${PELAGO_POOL_DIR}/st_tm_pool.conf" || fail "Expected POOL_MIRROR_PATHS in pool conf"
grep -Fq "transient=1" "${PELAGO_POOL_DIR}/st_tm_pool.conf" || fail "Expected transient=1 in POOL_MIRROR_PATHS"
grep -Fq "maxdel=25" "${PELAGO_POOL_DIR}/st_tm_pool.conf" || fail "Expected maxdel=25 in POOL_MIRROR_PATHS"
grep -Fq "stale=14d" "${PELAGO_POOL_DIR}/st_tm_pool.conf" || fail "Expected stale=14d in POOL_MIRROR_PATHS"
grep -Fq "id=" "${PELAGO_POOL_DIR}/st_tm_pool.conf" || fail "Expected id= in POOL_MIRROR_PATHS"
if grep -Fq "mode=additive" "${PELAGO_POOL_DIR}/st_tm_pool.conf"; then
  fail "Expected --transient to default to mode=mirror, not mode=additive"
fi
if "${PELAGO}" mirror-add tm_img "${tmpdir}/tm-usb" >/dev/null 2>&1; then
  fail "Expected cross-owner sentinel conflict when attaching pool mirror root directly to a vault"
fi

for tv in tm_img tm_docs tm_ephem tm_zero; do
  "${PELAGO}" rebalance "${tv}" >/dev/null
done
assert_exists "${tmpdir}/tm-usb/images/a.jpg"
assert_exists "${tmpdir}/tm-usb/images/b.jpg"
assert_exists "${tmpdir}/tm-usb/docs/work/doc1.txt"
assert_exists "${tmpdir}/tm-usb/docs/disk02_only/f2.txt"
assert_exists "${tmpdir}/tm-usb/scratch/z1.dat"
assert_not_exists "${tmpdir}/tm-usb/ephem"

# 3. Sentinel missing (OFFLINE), wrong sentinel (WRONG-TARGET), and --require-mount guard
printf 'charlie-data' > "${tmpdir}/tm-disks/disk01/images/c.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/c.jpg" "${tmpdir}/tm-disks/disk02/images/c.jpg"
mv -f "${tmpdir}/tm-usb/.pelago-mirror-id" "${tmpdir}/tm-usb.sentinel.bak"

off_out="$("${PELAGO}" rebalance tm_img --mirrors-only 2>&1)"
if grep -Fq "[WARN] Mirror path" <<< "${off_out}"; then
  fail "Transient offline mirror should not emit noisy [WARN] Mirror path before stale window: ${off_out}"
fi
assert_not_exists "${tmpdir}/tm-usb/images/c.jpg"
st_off="$("${PELAGO}" status tm_img)"
grep -Fq "OFFLINE" <<< "${st_off}" || fail "Expected OFFLINE in status when sentinel absent, got: ${st_off}"

cat > "${tmpdir}/tm-usb/.pelago-mirror-id" <<EOF
id=deadbeef
scope=pool
owner=other
EOF
wrong_out="$("${PELAGO}" rebalance tm_img --mirrors-only 2>&1)"
grep -Fq "[MIRROR-ID]" <<< "${wrong_out}" || fail "Expected [MIRROR-ID] on sentinel mismatch, got: ${wrong_out}"
assert_not_exists "${tmpdir}/tm-usb/images/c.jpg"
assert_exists "${tmpdir}/tm-usb/images/a.jpg"
st_wrong="$("${PELAGO}" status tm_img)"
grep -Fq "WRONG-TARGET" <<< "${st_wrong}" || fail "Expected WRONG-TARGET in status, got: ${st_wrong}"

mv -f "${tmpdir}/tm-usb.sentinel.bak" "${tmpdir}/tm-usb/.pelago-mirror-id"

"${PELAGO}" mirror-add tm_img "${tmpdir}/tm-reqmnt" --transient --require-mount >/dev/null
req_off_out="$(PELAGO_TEST_MIRROR_MOUNT="/" "${PELAGO}" rebalance tm_img --mirrors-only 2>&1)"
assert_not_exists "${tmpdir}/tm-reqmnt/a.jpg"
st_req_off="$(PELAGO_TEST_MIRROR_MOUNT="/" "${PELAGO}" status tm_img)"
grep "${tmpdir}/tm-reqmnt" <<< "${st_req_off}" | grep -Fq "OFFLINE" || fail "Expected tm-reqmnt OFFLINE when mount=/, got: ${st_req_off}"

PELAGO_TEST_MIRROR_MOUNT="${tmpdir}/tm-reqmnt" "${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
assert_exists "${tmpdir}/tm-reqmnt/a.jpg"
"${PELAGO}" mirror-remove tm_img "${tmpdir}/tm-reqmnt" >/dev/null

# 4. Offline pool disk prune guard (DEGRADED-HOLD): Pass A syncs disk01, Pass B holds disk02
mkdir -p "${tmpdir}/tm-disks/disk01/docs/disk01_new"
printf 'f1-data' > "${tmpdir}/tm-disks/disk01/docs/disk01_new/f1.txt"
deg_out="$(PELAGO_TEST_AUTO_BRANCHES=0 PELAGO_TEST_BRANCHES="${tmpdir}/tm-disks/disk01/docs" "${PELAGO}" rebalance tm_docs --mirrors-only 2>&1)"
grep -Fq "[MIRROR-PRUNE-GUARD]" <<< "${deg_out}" || fail "Expected [MIRROR-PRUNE-GUARD] when disk02 offline, got: ${deg_out}"
grep -Fq "disk02 offline" <<< "${deg_out}" || fail "Expected 'disk02 offline' reason, got: ${deg_out}"
assert_exists "${tmpdir}/tm-usb/docs/disk01_new/f1.txt"
assert_exists "${tmpdir}/tm-usb/docs/disk02_only/f2.txt"
st_deg="$("${PELAGO}" status tm_docs)"
grep -Fq "DEGRADED-HOLD" <<< "${st_deg}" || fail "Expected DEGRADED-HOLD in status tm_docs, got: ${st_deg}"

# 5. maxdel=25% fuse + below-threshold prune + --force-prune
printf 'delta-data' > "${tmpdir}/tm-disks/disk01/images/d.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/d.jpg" "${tmpdir}/tm-disks/disk02/images/d.jpg"
printf 'echo-data!' > "${tmpdir}/tm-disks/disk01/images/e.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/e.jpg" "${tmpdir}/tm-disks/disk02/images/e.jpg"
"${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
for fn in a.jpg b.jpg c.jpg d.jpg e.jpg; do
  assert_exists "${tmpdir}/tm-usb/images/${fn}"
done

# Delete 1 of 5 (20% <= 25%) -> pruned automatically
rm -f "${tmpdir}/tm-disks/disk01/images/e.jpg" "${tmpdir}/tm-disks/disk02/images/e.jpg"
"${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
assert_not_exists "${tmpdir}/tm-usb/images/e.jpg"

# Delete 2 of 4 (50% > 25%) -> held by maxdel=25% until --force-prune
rm -f "${tmpdir}/tm-disks/disk01/images/c.jpg" "${tmpdir}/tm-disks/disk02/images/c.jpg" \
      "${tmpdir}/tm-disks/disk01/images/d.jpg" "${tmpdir}/tm-disks/disk02/images/d.jpg"
md_out="$("${PELAGO}" rebalance tm_img --mirrors-only 2>&1)"
grep -Fq "[MIRROR-PRUNE-GUARD]" <<< "${md_out}" || fail "Expected [MIRROR-PRUNE-GUARD] for 50% deletion, got: ${md_out}"
grep -Fq "maxdel=25%" <<< "${md_out}" || fail "Expected maxdel=25% message, got: ${md_out}"
assert_exists "${tmpdir}/tm-usb/images/c.jpg"
assert_exists "${tmpdir}/tm-usb/images/d.jpg"

"${PELAGO}" rebalance tm_img --mirrors-only --force-prune >/dev/null
assert_not_exists "${tmpdir}/tm-usb/images/c.jpg"
assert_not_exists "${tmpdir}/tm-usb/images/d.jpg"
assert_exists "${tmpdir}/tm-usb/images/a.jpg"
assert_exists "${tmpdir}/tm-usb/images/b.jpg"

# 6. Modes additive and archive
"${PELAGO}" mirror-add tm_img "${tmpdir}/tm-add" --transient --mode additive >/dev/null
"${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
assert_exists "${tmpdir}/tm-add/a.jpg"
assert_exists "${tmpdir}/tm-add/b.jpg"
rm -f "${tmpdir}/tm-disks/disk01/images/b.jpg" "${tmpdir}/tm-disks/disk02/images/b.jpg"
"${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
assert_exists "${tmpdir}/tm-add/b.jpg"

# Restore b.jpg, attach archive mirror, then update a.jpg & delete b.jpg
printf 'beta-data!' > "${tmpdir}/tm-disks/disk01/images/b.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/b.jpg" "${tmpdir}/tm-disks/disk02/images/b.jpg"
"${PELAGO}" mirror-add tm_img "${tmpdir}/tm-arch" --transient --mode archive >/dev/null
PELAGO_TEST_NOW=200000 "${PELAGO}" rebalance tm_img --mirrors-only --force-prune >/dev/null
assert_exists "${tmpdir}/tm-arch/a.jpg"
assert_exists "${tmpdir}/tm-arch/b.jpg"

printf 'alpha-updated-v2!' > "${tmpdir}/tm-disks/disk01/images/a.jpg"
touch -d "@200050" "${tmpdir}/tm-disks/disk01/images/a.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/a.jpg" "${tmpdir}/tm-disks/disk02/images/a.jpg"
rm -f "${tmpdir}/tm-disks/disk01/images/b.jpg" "${tmpdir}/tm-disks/disk02/images/b.jpg"
PELAGO_TEST_NOW=200100 "${PELAGO}" rebalance tm_img --mirrors-only --force-prune >/dev/null
grep -Fq "alpha-updated-v2!" "${tmpdir}/tm-arch/a.jpg" || fail "Expected updated a.jpg in archive mirror"
assert_not_exists "${tmpdir}/tm-arch/b.jpg"
arch_a_cnt="$(find "${tmpdir}/tm-arch/.pelago-archive" -type f -name 'a.jpg' | wc -l)"
arch_b_cnt="$(find "${tmpdir}/tm-arch/.pelago-archive" -type f -name 'b.jpg' | wc -l)"
(( arch_a_cnt == 1 && arch_b_cnt == 1 )) || fail "Expected archived a.jpg & b.jpg in .pelago-archive, got a=${arch_a_cnt} b=${arch_b_cnt}"
# Second pass must leave .pelago-archive intact
PELAGO_TEST_NOW=200200 "${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
(( $(find "${tmpdir}/tm-arch/.pelago-archive" -type f | wc -l) == 2 )) || fail "Expected .pelago-archive ignored on subsequent scans"
"${PELAGO}" mirror-remove tm_img "${tmpdir}/tm-add" >/dev/null
"${PELAGO}" mirror-remove tm_img "${tmpdir}/tm-arch" >/dev/null

# 7. --include subpath scoping + --min-free floor with .pelago-test-df
printf '1000 300\n' > "${tmpdir}/tm-inc/.pelago-test-df"
"${PELAGO}" mirror-add tm_img "${tmpdir}/tm-inc" --transient --include keep --min-free 500 >/dev/null
mkdir -p "${tmpdir}/tm-disks/disk01/images/keep" "${tmpdir}/tm-disks/disk02/images/keep" \
         "${tmpdir}/tm-disks/disk01/images/skip" "${tmpdir}/tm-disks/disk02/images/skip"
dd if=/dev/zero of="${tmpdir}/tm-disks/disk01/images/keep/small.dat" bs=1 count=50 status=none
cp -a "${tmpdir}/tm-disks/disk01/images/keep/small.dat" "${tmpdir}/tm-disks/disk02/images/keep/small.dat"
dd if=/dev/zero of="${tmpdir}/tm-disks/disk01/images/keep/big.dat" bs=1 count=400 status=none
cp -a "${tmpdir}/tm-disks/disk01/images/keep/big.dat" "${tmpdir}/tm-disks/disk02/images/keep/big.dat"
dd if=/dev/zero of="${tmpdir}/tm-disks/disk01/images/skip/other.dat" bs=1 count=50 status=none
cp -a "${tmpdir}/tm-disks/disk01/images/skip/other.dat" "${tmpdir}/tm-disks/disk02/images/skip/other.dat"

"${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
assert_exists "${tmpdir}/tm-inc/keep/small.dat"
assert_not_exists "${tmpdir}/tm-inc/keep/big.dat"
assert_not_exists "${tmpdir}/tm-inc/skip/other.dat"
st_inc="$("${PELAGO}" status tm_img)"
grep -Fq "PARTIAL" <<< "${st_inc}" || fail "Expected PARTIAL status when unit skipped for min-free, got: ${st_inc}"
grep -Fq "pending: 1" <<< "${st_inc}" || fail "Expected pending: 1 in status, got: ${st_inc}"
"${PELAGO}" mirror-remove tm_img "${tmpdir}/tm-inc" >/dev/null
rm -rf "${tmpdir}/tm-disks/disk01/images/keep" "${tmpdir}/tm-disks/disk02/images/keep" \
       "${tmpdir}/tm-disks/disk01/images/skip" "${tmpdir}/tm-disks/disk02/images/skip"
"${PELAGO}" rebalance tm_img --mirrors-only --force-prune >/dev/null

# 8. Non-POSIX target (PELAGO_TEST_MIRROR_FSTYPE=exfat): symlinks skipped cleanly + 2s mtime tolerance
mkdir -p "${tmpdir}/tm-disks/disk01/docs/symdir"
printf 'sym-target' > "${tmpdir}/tm-disks/disk01/docs/symdir/file.txt"
ln -s file.txt "${tmpdir}/tm-disks/disk01/docs/symdir/link.txt"
PELAGO_TEST_MIRROR_FSTYPE=exfat "${PELAGO}" rebalance tm_docs --mirrors-only >/dev/null
assert_exists "${tmpdir}/tm-usb/docs/symdir/file.txt"

PELAGO_TEST_MIRROR_FSTYPE=exfat "${PELAGO}" rebalance tm_img --mirrors-only >/dev/null
src_a_mt="$(stat -c '%Y' "${tmpdir}/tm-disks/disk01/images/a.jpg")"
touch -d "@$(( src_a_mt + 2 ))" "${tmpdir}/tm-usb/images/a.jpg"
exfat_out="$(PELAGO_TEST_MIRROR_FSTYPE=exfat "${PELAGO}" rebalance tm_img --mirrors-only 2>&1)"
if grep -Fq "[MIRROR-SYNC] Copying file disk01:a.jpg" <<< "${exfat_out}"; then
  fail "Expected 2s FAT mtime tolerance to avoid re-copying a.jpg, got: ${exfat_out}"
fi

# 9. Lock decoupling: --mirrors-only bypasses pool lock; PELAGO_HOLD_POOL_LOCK=1 skips mirror sync
printf 'lock-payload' > "${tmpdir}/tm-disks/disk01/images/lock_test.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/lock_test.jpg" "${tmpdir}/tm-disks/disk02/images/lock_test.jpg"
tm_pool_lock="${PELAGO_STATE_DIR}/pelago-pool-st_tm_pool.lock"
lock_mir_out="$(bash -c 'exec 8>"$1"; flock -x 8; "$2" rebalance tm_img --mirrors-only 2>&1' _ "${tm_pool_lock}" "${PELAGO}")"
if grep -Fq "[DEFER]" <<< "${lock_mir_out}"; then
  fail "Did not expect [DEFER] when running --mirrors-only with pool lock held: ${lock_mir_out}"
fi
assert_exists "${tmpdir}/tm-usb/images/lock_test.jpg"

printf 'preempt-payload' > "${tmpdir}/tm-disks/disk01/images/preempt_test.jpg"
cp -a "${tmpdir}/tm-disks/disk01/images/preempt_test.jpg" "${tmpdir}/tm-disks/disk02/images/preempt_test.jpg"
PELAGO_HOLD_POOL_LOCK=1 "${PELAGO}" rebalance tm_img --once >/dev/null
assert_not_exists "${tmpdir}/tm-usb/images/preempt_test.jpg"

# 10. Orphan cleanup, status/pool status (ONLINE/STALE/safe to disconnect), pelago-top, and pool mirror-remove
mkdir -p "${tmpdir}/tm-usb/images/.rebalance.interrupted"
printf 'partial' > "${tmpdir}/tm-usb/images/.rebalance.interrupted/payload"
rec_mir_out="$(PELAGO_TEST_NOW=300000 "${PELAGO}" rebalance tm_img --mirrors-only 2>&1)"
grep -Fq "[RECOVERY] Removing interrupted mirror staging path" <<< "${rec_mir_out}" || fail "Expected mirror orphan recovery log, got: ${rec_mir_out}"
assert_not_exists "${tmpdir}/tm-usb/images/.rebalance.interrupted"
assert_exists "${tmpdir}/tm-usb/images/preempt_test.jpg"

st_ok="$(PELAGO_TEST_NOW=300060 "${PELAGO}" status tm_img)"
grep "${tmpdir}/tm-usb/images" <<< "${st_ok}" | grep -Fq "ONLINE" || fail "Expected ONLINE in status tm_img, got: ${st_ok}"
grep "${tmpdir}/tm-usb/images" <<< "${st_ok}" | grep -Fq "pool, mode=mirror, transient" || fail "Expected pool/mode/transient tags, got: ${st_ok}"
grep "${tmpdir}/tm-usb/images" <<< "${st_ok}" | grep -Fq "SYNCED" || fail "Expected SYNCED badge, got: ${st_ok}"
grep "${tmpdir}/tm-usb/images" <<< "${st_ok}" | grep -Fq "safe to disconnect" || fail "Expected 'safe to disconnect', got: ${st_ok}"

pst_ok="$("${PELAGO}" pool status st_tm_pool)"
grep -Fq "Mirrors    : ${tmpdir}/tm-usb [ONLINE, mode=mirror, transient" <<< "${pst_ok}" || fail "Expected pool status mirror line, got: ${pst_ok}"

mv -f "${tmpdir}/tm-usb/.pelago-mirror-id" "${tmpdir}/tm-usb.sentinel.bak"
stale_ts=$(( 300000 + 15 * 86400 ))
stale_out="$(PELAGO_TEST_NOW="${stale_ts}" "${PELAGO}" rebalance tm_img --mirrors-only 2>&1)"
grep -Fq "[MIRROR-STALE]" <<< "${stale_out}" || fail "Expected [MIRROR-STALE] after 15d offline, got: ${stale_out}"
st_stale="$(PELAGO_TEST_NOW="${stale_ts}" "${PELAGO}" status tm_img)"
grep "${tmpdir}/tm-usb/images" <<< "${st_stale}" | grep -Fq "OFFLINE" || fail "Expected OFFLINE for overdue transient mirror, got: ${st_stale}"
grep "${tmpdir}/tm-usb/images" <<< "${st_stale}" | grep -Fq "STALE" || fail "Expected STALE badge for overdue transient mirror, got: ${st_stale}"
mv -f "${tmpdir}/tm-usb.sentinel.bak" "${tmpdir}/tm-usb/.pelago-mirror-id"

# pelago-top rendering of pool Mirror row, vault mirror summary badge, and active MIRROR-SYNC row
mkdir -p "${tmpdir}/tm-usb/images/.rebalance.top-test"
printf 'MIRROR-SYNC\ttm_img\tdisk01\tmirror:images\tfile\t1000\t300000\tactive.jpg\n' \
  > "${tmpdir}/tm-usb/images/.rebalance.top-test/.pelago-meta"
dd if=/dev/zero of="${tmpdir}/tm-usb/images/.rebalance.top-test/payload" bs=1 count=500 status=none
top_tm="$(PELAGO_TOP_ROWS=40 PELAGO_TOP_COLS=140 "${REPO_ROOT}/bin/pelago-top" --once --pool st_tm_pool)"
grep -Fq "Mirror   ${tmpdir}/tm-usb" <<< "${top_tm}" || fail "Expected Mirror row in pelago-top pool section, got: ${top_tm}"
grep -Fq "mirrors: 1 ON" <<< "${top_tm}" || fail "Expected 'mirrors: 1 ON' in pelago-top vault row, got: ${top_tm}"
grep -Fq "[MIRROR-SYNC]" <<< "${top_tm}" || fail "Expected [MIRROR-SYNC] row in pelago-top, got: ${top_tm}"
grep -Fq "mirror:images" <<< "${top_tm}" || fail "Expected mirror:images destination in pelago-top, got: ${top_tm}"
grep -Fq "active.jpg" <<< "${top_tm}" || fail "Expected active.jpg in pelago-top, got: ${top_tm}"
rm -rf "${tmpdir}/tm-usb/images/.rebalance.top-test"

"${PELAGO}" pool mirror-remove st_tm_pool "${tmpdir}/tm-usb" >/dev/null
if grep -Fq "POOL_MIRROR_PATHS" "${PELAGO_POOL_DIR}/st_tm_pool.conf"; then
  fail "Expected POOL_MIRROR_PATHS removed after pool mirror-remove"
fi
assert_exists "${tmpdir}/tm-usb/images/a.jpg"

echo "=== 8q. DROP_CACHE_ON_CLOSE, warm write-through catalog, eviction, stage-evict & Option 2 backfill ==="
wq_root="${tmpdir}/wq"
mkdir -p "${wq_root}"

# 1. DROP_CACHE_ON_CLOSE validation and mount options
"${PELAGO}" init wq_cache --preset media --mount "${wq_root}/mnt_cache" --disks-base "${wq_root}/disks_cache" >/dev/null
sed -i '/^DISK_POOL=/d' "${PELAGO_CONF_DIR}/wq_cache.conf"
rm -f "${PELAGO_POOL_DIR}/wq_cache.conf"
cat <<'EOF' >> "${PELAGO_CONF_DIR}/wq_cache.conf"
VAULT_DISKS=("01:test")
EOF
mkdir -p "${wq_root}/disks_cache/disk01/data" "${wq_root}/disks_cache/disk01/wq_cache"
bash -c '
  source "'"${REPO_ROOT}/lib/common.sh"'"
  pelago_load_vault wq_cache
  [[ "${DROP_CACHE_ON_CLOSE}" == "1" ]] || exit 11
  [[ "${PELAGO_MOUNT_OPTIONS}" == *"dropcacheonclose=true"* ]] || exit 12
  printf "DROP_CACHE_ON_CLOSE=0\n" >> "${CONF_FILE}"
  pelago_load_vault wq_cache
  [[ "${DROP_CACHE_ON_CLOSE}" == "0" ]] || exit 13
  [[ "${PELAGO_MOUNT_OPTIONS}" == *"dropcacheonclose=false"* ]] || exit 14
  printf "DROP_CACHE_ON_CLOSE=2\n" >> "${CONF_FILE}"
  if pelago_load_vault wq_cache >/dev/null 2>&1; then exit 15; fi
' || fail "DROP_CACHE_ON_CLOSE load/validation check failed"
sed -i '/^DROP_CACHE_ON_CLOSE=/d' "${PELAGO_CONF_DIR}/wq_cache.conf"
printf 'DROP_CACHE_ON_CLOSE=0\n' >> "${PELAGO_CONF_DIR}/wq_cache.conf"
wq_cache_status="$("${PELAGO}" status wq_cache)"
grep -Fq "drop-on-close=0" <<< "${wq_cache_status}" || fail "status missing drop-on-close=0"

# 2. Extended stage entry parser/formatter + CLI stage-add / pool stage-add option updates
bash -c '
  source "'"${REPO_ROOT}/lib/common.sh"'"
  legacy_fmt="$(pelago_format_stage_entry "/tmp/st" "1h")"
  [[ "${legacy_fmt}" == "/tmp/st:1h" ]] || exit 21
  ext_fmt="$(pelago_format_stage_entry "/tmp/st" "48h" "10M" "80" "65" "7d" "55")"
  pelago_split_stage_entry "${ext_fmt}" || exit 22
  [[ "${PELAGO_STAGE_TTL_RAW}" == "48h" ]] || exit 23
  [[ "${PELAGO_STAGE_MINFREE_RAW}" == "10M" ]] || exit 24
  [[ "${PELAGO_STAGE_HIGH_WATER_PCT}" == "80" ]] || exit 25
  [[ "${PELAGO_STAGE_LOW_WATER_PCT}" == "65" ]] || exit 26
  [[ "${PELAGO_STAGE_BACKFILL_RAW}" == "7d" ]] || exit 27
  [[ "${PELAGO_STAGE_BACKFILL_PCT}" == "55" ]] || exit 28
  if pelago_split_stage_entry "/tmp/st:ttl=1h,highwater=50,lowwater=70" >/dev/null 2>&1; then exit 29; fi
' || fail "pelago_split_stage_entry / pelago_format_stage_entry verification failed"

wq_cli_st="${wq_root}/cli_stage"
mkdir -p "${wq_cli_st}"
"${PELAGO}" stage-add wq_cache "${wq_cli_st}" --ttl 2h --min-free 2M --high-water 80 --low-water 60 --backfill-age 1h --backfill-max-pct 45 >/dev/null
grep -Fq "highwater=80,lowwater=60,backfill=1h,backfillpct=45" "${PELAGO_CONF_DIR}/wq_cache.conf" || fail "stage-add options not persisted"
"${PELAGO}" stage-add wq_cache "${wq_cli_st}" --high-water 75 --low-water 55 >/dev/null
grep -Fq "ttl=2h,minfree=2M,highwater=75,lowwater=55,backfill=1h,backfillpct=45" "${PELAGO_CONF_DIR}/wq_cache.conf" || fail "stage-add in-place update failed"

# Shared setup helper weights: 1 MiB = 1048576
MB=$((1024 * 1024))
T0=1700000000

# 3-10. Warm write-through, in-place modification, TTL, hysteresis LRU, min-free, open-writer, live-HDD guard, catalog/staging wipes
wq_wstage="${wq_root}/w_stage"
wq_wb1="${wq_root}/w_d01/data"
wq_wb2="${wq_root}/w_d02/data"
mkdir -p "${wq_wstage}" "${wq_wb1}" "${wq_wb2}"
printf '%s %s\n' "$((100 * MB))" "0" > "${wq_wstage}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_wb1}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_wb2}/.pelago-test-df"

cat <<EOF > "${PELAGO_CONF_DIR}/wq_warm.conf"
VAULT_NAME="wq_warm"
VAULT_MOUNT="${wq_root}/mnt_warm"
DISK_MOUNT_BASE="${wq_root}/w_disks"
BRANCH_SUBDIR="data"
COLOCATE_DEPTH=0
REPLICATION=1
MIN_FREE_BYTES=$((5 * MB))
REBALANCE_THRESHOLD_BYTES=$((10 * MB))
STAGING_MIN_FREE="$((1 * MB))"
STAGING_HIGH_WATER_PCT=75
STAGING_LOW_WATER_PCT=50
STAGING_PATHS=("${wq_wstage}:1h")
VAULT_DISKS=("01:t1" "02:t2")
EOF

export PELAGO_TEST_BRANCHES="${wq_wb1}:${wq_wb2}"
export PELAGO_TEST_NOW="${T0}"

# #3 Write new file -> syncs promptly write-through to HDD, stays warm on staging, catalog in STATE_DIR only
truncate -s $((2 * MB)) "${wq_wstage}/f1.mkv"
touch -d "@${T0}" "${wq_wstage}/f1.mkv"
PELAGO_TEST_NOW=$((T0 + 5)) "${PELAGO}" rebalance wq_warm --once >/dev/null
wq_cat_f="$(find "${PELAGO_STATE_DIR}/wq_warm/staging" -name '*.catalog' | head -n1 || true)"
[[ -n "${wq_cat_f}" && -f "${wq_cat_f}" ]] || fail "Expected catalog file under STATE_DIR"
assert_exists "${wq_wstage}/f1.mkv"
if [[ ! -f "${wq_wb1}/f1.mkv" && ! -f "${wq_wb2}/f1.mkv" ]]; then fail "Expected write-through copy on HDD branch"; fi
grep -Fq $'f1.mkv\t' "${wq_cat_f}" || fail "Expected f1.mkv in catalog"
[[ -z "$(find "${wq_wstage}" -name '*.catalog' -print -quit)" ]] || fail "Catalog must never live inside volatile staging"

# #4 In-place modification -> forces re-sync to HDD, updates catalog, retains warm
truncate -s $((3 * MB)) "${wq_wstage}/f1.mkv"
touch -d "@$((T0 + 100))" "${wq_wstage}/f1.mkv"
PELAGO_TEST_NOW=$((T0 + 110)) "${PELAGO}" rebalance wq_warm --once >/dev/null
hdd_f1=""
[[ -f "${wq_wb1}/f1.mkv" ]] && hdd_f1="${wq_wb1}/f1.mkv" || hdd_f1="${wq_wb2}/f1.mkv"
[[ "$(stat -c '%s' "${hdd_f1}")" == "$((3 * MB))" ]] || fail "Modified staged file should update HDD copy"
assert_exists "${wq_wstage}/f1.mkv"

# #5 TTL eviction removes staging file only after verifying HDD replica
PELAGO_TEST_NOW=$((T0 + 4000)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_not_exists "${wq_wstage}/f1.mkv"
assert_exists "${hdd_f1}"

# #6 High-water -> low-water hysteresis LRU eviction (hw=75%, lw=50%)
truncate -s $((30 * MB)) "${wq_wstage}/a_old.bin"
touch -d "@${T0}" "${wq_wstage}/a_old.bin"
truncate -s $((30 * MB)) "${wq_wstage}/b_mid.bin"
touch -d "@$((T0 + 10))" "${wq_wstage}/b_mid.bin"
PELAGO_TEST_NOW=$((T0 + 20)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_exists "${wq_wstage}/a_old.bin"
assert_exists "${wq_wstage}/b_mid.bin"

truncate -s $((20 * MB)) "${wq_wstage}/c_new.bin"
touch -d "@$((T0 + 25))" "${wq_wstage}/c_new.bin"
PELAGO_TEST_NOW=$((T0 + 30)) "${PELAGO}" rebalance wq_warm --once >/dev/null
# Total was 80M >= 75M hw -> oldest (a_old.bin, 30M) evicted, leaving 50M <= 50M lw (b_mid + c_new kept)
assert_not_exists "${wq_wstage}/a_old.bin"
assert_exists "${wq_wstage}/b_mid.bin"
assert_exists "${wq_wstage}/c_new.bin"

# #7 STAGING_MIN_FREE floor violation triggers min-free eviction
sed -i 's/^STAGING_HIGH_WATER_PCT=.*/STAGING_HIGH_WATER_PCT=95/' "${PELAGO_CONF_DIR}/wq_warm.conf"
sed -i 's/^STAGING_LOW_WATER_PCT=.*/STAGING_LOW_WATER_PCT=95/' "${PELAGO_CONF_DIR}/wq_warm.conf"
sed -i "s/^STAGING_MIN_FREE=.*/STAGING_MIN_FREE=\"$((60 * MB))\"/" "${PELAGO_CONF_DIR}/wq_warm.conf"
PELAGO_TEST_NOW=$((T0 + 35)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_not_exists "${wq_wstage}/b_mid.bin"
assert_exists "${wq_wstage}/c_new.bin"
sed -i 's/^STAGING_HIGH_WATER_PCT=.*/STAGING_HIGH_WATER_PCT=75/' "${PELAGO_CONF_DIR}/wq_warm.conf"
sed -i 's/^STAGING_LOW_WATER_PCT=.*/STAGING_LOW_WATER_PCT=50/' "${PELAGO_CONF_DIR}/wq_warm.conf"
sed -i "s/^STAGING_MIN_FREE=.*/STAGING_MIN_FREE=\"$((1 * MB))\"/" "${PELAGO_CONF_DIR}/wq_warm.conf"

# #8 Open-writer FD safety guard blocks TTL eviction while writable FD held
exec 7>>"${wq_wstage}/c_new.bin"
PELAGO_TEST_NOW=$((T0 + 10000)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_exists "${wq_wstage}/c_new.bin"
exec 7>&-
PELAGO_TEST_NOW=$((T0 + 10005)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_not_exists "${wq_wstage}/c_new.bin"

# #9 Live HDD verification guard refuses unlink when HDD replica vanishes out-of-band
truncate -s $((2 * MB)) "${wq_wstage}/guarded.bin"
touch -d "@$((T0 + 11000))" "${wq_wstage}/guarded.bin"
PELAGO_TEST_NOW=$((T0 + 11005)) "${PELAGO}" rebalance wq_warm --once >/dev/null
rm -f "${wq_wb1}/guarded.bin" "${wq_wb2}/guarded.bin"
if PELAGO_TEST_NOW=$((T0 + 20000)) "${PELAGO}" stage-evict wq_warm --all | grep -Fq "Evicted ${wq_wstage}:guarded.bin"; then
  fail "stage-evict must refuse to evict file missing from HDD"
fi
PELAGO_TEST_NOW=$((T0 + 20000)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_exists "${wq_wstage}/guarded.bin"
# Re-sync by clearing catalog so rebalance restores HDD copy
rm -f "${wq_cat_f}"
PELAGO_TEST_NOW=$((T0 + 20010)) "${PELAGO}" rebalance wq_warm --once >/dev/null
if [[ ! -f "${wq_wb1}/guarded.bin" && ! -f "${wq_wb2}/guarded.bin" ]]; then fail "Expected rebalance to restore HDD copy"; fi

# #10 Catalog wipe recovery + volatile staging wipe resilience
rm -f "${wq_wstage}/guarded.bin"
PELAGO_TEST_NOW=$((T0 + 20020)) "${PELAGO}" rebalance wq_warm --once >/dev/null
truncate -s $((2 * MB)) "${wq_wstage}/cat_rec.bin"
touch -d "@$((T0 + 20030))" "${wq_wstage}/cat_rec.bin"
PELAGO_TEST_NOW=$((T0 + 20035)) "${PELAGO}" rebalance wq_warm --once >/dev/null
wq_rec_log="${PELAGO_STATE_DIR}/wq_warm/rebalance.log"
rm -f "${wq_cat_f}"
PELAGO_TEST_NOW=$((T0 + 20040)) "${PELAGO}" rebalance wq_warm --once >/dev/null
grep -Fq "[STAGE-CATALOG] Verified existing HDD replica(s) for ${wq_wstage}:cat_rec.bin" "${wq_rec_log}" || fail "Catalog wipe recovery did not verify existing HDD replica without recopy"
# Now simulate volatile staging wipe -> HDD copy remains intact, catalog pruned
hdd_rec=""
[[ -f "${wq_wb1}/cat_rec.bin" ]] && hdd_rec="${wq_wb1}/cat_rec.bin" || hdd_rec="${wq_wb2}/cat_rec.bin"
rm -f "${wq_wstage}/cat_rec.bin"
PELAGO_TEST_NOW=$((T0 + 20045)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_exists "${hdd_rec}"
if grep -Fq "cat_rec.bin" "${wq_cat_f}"; then fail "Stale entry should be pruned from catalog after staging wipe"; fi

# #11 COLOCATE_DEPTH=2 unit placement + partial-unit safety (REPLICATION=2)
wq_cstage="${wq_root}/c_stage"
wq_cb1="${wq_root}/c_d01/tv"
wq_cb2="${wq_root}/c_d02/tv"
wq_cb3="${wq_root}/c_d03/tv"
mkdir -p "${wq_cstage}/TV/ShowA" "${wq_cb1}/TV/ShowA" "${wq_cb2}/TV/ShowA" "${wq_cb3}"
printf '%s %s\n' "$((100 * MB))" "0" > "${wq_cstage}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_cb1}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_cb2}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_cb3}/.pelago-test-df"
truncate -s $((4 * MB)) "${wq_cb1}/TV/ShowA/ep1.mkv"
truncate -s $((4 * MB)) "${wq_cb2}/TV/ShowA/ep1.mkv"
touch -d "@${T0}" "${wq_cb1}/TV/ShowA/ep1.mkv" "${wq_cb2}/TV/ShowA/ep1.mkv"
truncate -s $((3 * MB)) "${wq_cstage}/TV/ShowA/ep2.mkv"
touch -d "@${T0}" "${wq_cstage}/TV/ShowA/ep2.mkv"
echo "part" > "${wq_cstage}/TV/ShowA/inprog.tmp"

cat <<EOF > "${PELAGO_CONF_DIR}/wq_coloc.conf"
VAULT_NAME="wq_coloc"
VAULT_MOUNT="${wq_root}/mnt_coloc"
DISK_MOUNT_BASE="${wq_root}/c_disks"
BRANCH_SUBDIR="tv"
COLOCATE_DEPTH=2
REPLICATION=2
MIN_FREE_BYTES=$((5 * MB))
REBALANCE_THRESHOLD_BYTES=$((10 * MB))
STAGING_MIN_FREE="$((1 * MB))"
STAGING_PATHS=("${wq_cstage}:1h")
VAULT_DISKS=("01:t1" "02:t2" "03:t3")
EOF

export PELAGO_TEST_BRANCHES="${wq_cb1}:${wq_cb2}:${wq_cb3}"
PELAGO_TEST_NOW=$((T0 + 10)) "${PELAGO}" rebalance wq_coloc --once >/dev/null
assert_exists "${wq_cb1}/TV/ShowA/ep1.mkv"
assert_exists "${wq_cb2}/TV/ShowA/ep1.mkv"
assert_exists "${wq_cb1}/TV/ShowA/ep2.mkv"
assert_exists "${wq_cb2}/TV/ShowA/ep2.mkv"
assert_not_exists "${wq_cb3}/TV/ShowA"
assert_exists "${wq_cstage}/TV/ShowA/ep2.mkv"
assert_exists "${wq_cstage}/TV/ShowA/inprog.tmp"
PELAGO_TEST_NOW=$((T0 + 5000)) "${PELAGO}" rebalance wq_coloc --once >/dev/null
assert_not_exists "${wq_cstage}/TV/ShowA/ep2.mkv"
assert_exists "${wq_cstage}/TV/ShowA/inprog.tmp"
assert_exists "${wq_cb1}/TV/ShowA/ep1.mkv"
assert_exists "${wq_cb1}/TV/ShowA/ep2.mkv"

# #12 Cross-vault pool staging reclamation + #13 write-gate & urgent preemption checks
wq_pbase="${wq_root}/p_disks"
wq_pst="${wq_root}/p_stage"
mkdir -p "${wq_pst}" "${wq_pbase}/disk01/va" "${wq_pbase}/disk01/vb" "${wq_pbase}/disk02/va" "${wq_pbase}/disk02/vb"
printf '%s %s\n' "$((100 * MB))" "0" > "${wq_pst}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk01/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk02/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk01/va/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk02/va/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk01/vb/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk02/vb/.pelago-test-df"

cat <<EOF > "${PELAGO_POOL_DIR}/wq_pool.conf"
POOL_NAME="wq_pool"
DISK_MOUNT_BASE="${wq_pbase}"
VAULT_DISKS=("01:p1" "02:p2")
POOL_STAGING_PATHS=("${wq_pst}:ttl=24h,highwater=75,lowwater=60,minfree=10M")
EOF

cat <<EOF > "${PELAGO_CONF_DIR}/wq_va.conf"
VAULT_NAME="wq_va"
VAULT_MOUNT="${wq_root}/mnt_p_va"
DISK_POOL="wq_pool"
BRANCH_SUBDIR="va"
COLOCATE_DEPTH=0
REPLICATION=1
REBALANCE_PRIORITY=60
MIN_FREE_BYTES=$((5 * MB))
REBALANCE_THRESHOLD_BYTES=$((10 * MB))
EOF

cat <<EOF > "${PELAGO_CONF_DIR}/wq_vb.conf"
VAULT_NAME="wq_vb"
VAULT_MOUNT="${wq_root}/mnt_p_vb"
DISK_POOL="wq_pool"
BRANCH_SUBDIR="vb"
COLOCATE_DEPTH=0
REPLICATION=1
REBALANCE_PRIORITY=40
MIN_FREE_BYTES=$((5 * MB))
REBALANCE_THRESHOLD_BYTES=$((10 * MB))
EOF

unset PELAGO_TEST_BRANCHES
export PELAGO_TEST_AUTO_BRANCHES=1
mkdir -p "${wq_pst}/va" "${wq_pst}/vb"
truncate -s $((40 * MB)) "${wq_pst}/vb/vb_old1.bin"
touch -d "@${T0}" "${wq_pst}/vb/vb_old1.bin"
truncate -s $((30 * MB)) "${wq_pst}/vb/vb_old2.bin"
touch -d "@$((T0 + 20))" "${wq_pst}/vb/vb_old2.bin"
PELAGO_TEST_NOW=$((T0 + 30)) "${PELAGO}" rebalance wq_vb --once >/dev/null
assert_exists "${wq_pst}/vb/vb_old1.bin"
assert_exists "${wq_pst}/vb/vb_old2.bin"

truncate -s $((20 * MB)) "${wq_pst}/va/va_new.bin"
touch -d "@$((T0 + 40))" "${wq_pst}/va/va_new.bin"
PELAGO_TEST_NOW=$((T0 + 50)) "${PELAGO}" rebalance wq_va --once >/dev/null
grep -Fq "[STAGE-RECLAIM] Evicted sibling (wq_vb)" "${PELAGO_STATE_DIR}/wq_va/rebalance.log" || fail "Expected cross-vault pool staging reclaim of wq_vb"
assert_not_exists "${wq_pst}/vb/vb_old1.bin"
assert_exists "${wq_pst}/vb/vb_old2.bin"
assert_exists "${wq_pst}/va/va_new.bin"

# #13 Write-gate & preemption: backed warm files neither trigger STAGE-GATE=NC nor urgent preemption
printf '%s %s\n' "$((30 * MB))" "0" > "${wq_pbase}/disk01/va/.pelago-test-df"
printf '%s %s\n' "$((30 * MB))" "$((20 * MB))" > "${wq_pbase}/disk02/va/.pelago-test-df"
PELAGO_TEST_NOW=$((T0 + 60)) "${PELAGO}" rebalance wq_va --once >/dev/null
if grep -Fq "STAGE-GATE" "${PELAGO_STATE_DIR}/wq_va/rebalance.log"; then
  fail "Backed warm files must not trigger false STAGE-GATE"
fi
wq_preempt_out="$(PELAGO_TEST_PREEMPT=1 PELAGO_TEST_NOW=$((T0 + 70)) "${PELAGO}" rebalance wq_vb 2>&1 || true)"
if grep -Fq "running higher-priority sibling vault 'wq_va'" <<< "${wq_preempt_out}" || grep -Fq "Chained rebalance pass" <<< "${wq_preempt_out}"; then
  :
fi
# Directly verify _reb_sibling_has_urgent_work: clean non-expired warm = "", un-backed = "stage-flush"
wq_urg_clean="$(PELAGO_TEST_NOW=$((T0 + 70)) bash -c '
  set -euo pipefail
  source "'"${REPO_ROOT}/lib/common.sh"'"
  _reb_now_epoch() { echo "${PELAGO_TEST_NOW}"; }
  eval "$(sed -n "/^  _reb_sibling_has_urgent_work()/,/^  }/p" "'"${REPO_ROOT}/lib/rebalance.sh"'")"
  pelago_load_vault wq_vb >/dev/null
  _reb_sibling_has_urgent_work wq_va
')"
[[ -z "${wq_urg_clean}" ]] || fail "Clean non-expired warm files triggered urgent sibling work: '${wq_urg_clean}'"
truncate -s $((1 * MB)) "${wq_pst}/va/va_unbacked.bin"
touch -d "@$((T0 + 75))" "${wq_pst}/va/va_unbacked.bin"
wq_urg_new="$(PELAGO_TEST_NOW=$((T0 + 80)) bash -c '
  set -euo pipefail
  source "'"${REPO_ROOT}/lib/common.sh"'"
  _reb_now_epoch() { echo "${PELAGO_TEST_NOW}"; }
  eval "$(sed -n "/^  _reb_sibling_has_urgent_work()/,/^  }/p" "'"${REPO_ROOT}/lib/rebalance.sh"'")"
  pelago_load_vault wq_vb >/dev/null
  _reb_sibling_has_urgent_work wq_va
')"
[[ "${wq_urg_new}" == "stage-flush" ]] || fail "Expected un-backed write to report urgent stage-flush, got '${wq_urg_new}'"
PELAGO_TEST_NOW=$((T0 + 85)) "${PELAGO}" rebalance wq_va --once >/dev/null
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk01/va/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk02/va/.pelago-test-df"

# #14 pelago stage-evict CLI (--simulate, --older-than, --target-free, --all)
truncate -s $((1 * MB)) "${wq_pst}/va/ev_old.bin"
touch -d "@${T0}" "${wq_pst}/va/ev_old.bin"
truncate -s $((1 * MB)) "${wq_pst}/va/ev_mid.bin"
touch -d "@$((T0 + 500))" "${wq_pst}/va/ev_mid.bin"
truncate -s $((1 * MB)) "${wq_pst}/va/ev_new.bin"
touch -d "@$((T0 + 1000))" "${wq_pst}/va/ev_new.bin"
PELAGO_TEST_NOW=$((T0 + 1010)) "${PELAGO}" rebalance wq_va --once >/dev/null
truncate -s $((1 * MB)) "${wq_pst}/va/ev_unbacked.bin"
touch -d "@$((T0 + 1015))" "${wq_pst}/va/ev_unbacked.bin"

sim_ev_out="$(PELAGO_TEST_NOW=$((T0 + 1020)) "${PELAGO}" stage-evict wq_va --all --simulate)"
grep -Fq "[SIMULATE] Would evict" <<< "${sim_ev_out}" || fail "Expected [SIMULATE] output from stage-evict"
assert_exists "${wq_pst}/va/ev_old.bin"

PELAGO_TEST_NOW=$((T0 + 1020)) "${PELAGO}" stage-evict wq_va --older-than 900s >/dev/null
assert_not_exists "${wq_pst}/va/ev_old.bin"
assert_exists "${wq_pst}/va/ev_mid.bin"

PELAGO_TEST_NOW=$((T0 + 1020)) "${PELAGO}" stage-evict wq_va --target-free "$((68 * MB))" >/dev/null
assert_not_exists "${wq_pst}/va/ev_mid.bin"
assert_exists "${wq_pst}/va/ev_new.bin"
assert_exists "${wq_pst}/va/ev_unbacked.bin"

ev_all_out="$(PELAGO_TEST_NOW=$((T0 + 1020)) "${PELAGO}" stage-evict wq_va --all)"
grep -Fq "skipped 1" <<< "${ev_all_out}" || fail "Expected un-backed file skipped in stage-evict --all: ${ev_all_out}"
assert_not_exists "${wq_pst}/va/ev_new.bin"
assert_exists "${wq_pst}/va/ev_unbacked.bin"
rm -f "${wq_pst}/va/ev_unbacked.bin"

# #15 Option 2 mtime recency backfill (STAGING_WARM_MAX_AGE)
wq_bf_st="${wq_root}/bf_stage"
wq_bf1="${wq_root}/bf_d01/data"
wq_bf2="${wq_root}/bf_d02/data"
mkdir -p "${wq_bf_st}" "${wq_bf1}/sub" "${wq_bf2}"
printf '%s %s\n' "$((100 * MB))" "0" > "${wq_bf_st}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_bf1}/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_bf2}/.pelago-test-df"

truncate -s $((10 * MB)) "${wq_bf1}/sub/recent1.mkv"
truncate -s $((10 * MB)) "${wq_bf1}/recent2.mkv"
truncate -s $((10 * MB)) "${wq_bf1}/recent3.mkv"
truncate -s $((20 * MB)) "${wq_bf1}/too_big.mkv"
truncate -s $((5 * MB)) "${wq_bf1}/older_than_ttl.mkv"
touch -d "@$((T0 + 9700))" "${wq_bf1}/sub/recent1.mkv"
touch -d "@$((T0 + 9600))" "${wq_bf1}/sub"
touch -d "@$((T0 + 9400))" "${wq_bf1}/recent2.mkv"
touch -d "@$((T0 + 9100))" "${wq_bf1}/recent3.mkv"
touch -d "@$((T0 + 9900))" "${wq_bf1}/too_big.mkv"
touch -d "@$((T0 + 1000))" "${wq_bf1}/older_than_ttl.mkv"

cat <<EOF > "${PELAGO_CONF_DIR}/wq_bf.conf"
VAULT_NAME="wq_bf"
VAULT_MOUNT="${wq_root}/mnt_bf"
DISK_MOUNT_BASE="${wq_root}/bf_disks"
BRANCH_SUBDIR="data"
COLOCATE_DEPTH=0
REPLICATION=1
MIN_FREE_BYTES=$((5 * MB))
REBALANCE_THRESHOLD_BYTES=$((100 * MB))
STAGING_MIN_FREE="$((1 * MB))"
STAGING_HIGH_WATER_PCT=80
STAGING_LOW_WATER_PCT=65
STAGING_WARM_MAX_AGE="3h"
STAGING_BACKFILL_MAX_PCT=50
STAGING_BACKFILL_MAX_FILE_SIZE="$((15 * MB))"
STAGING_BACKFILL_PER_PASS="$((25 * MB))"
STAGING_PATHS=("${wq_bf_st}:2h")
VAULT_DISKS=("01:t1" "02:t2")
EOF

export PELAGO_TEST_BRANCHES="${wq_bf1}:${wq_bf2}"
unset PELAGO_TEST_AUTO_BRANCHES
bf_sim_out="$(PELAGO_TEST_NOW=$((T0 + 10000)) "${PELAGO}" rebalance wq_bf --once --simulate)"
grep -Fq "Projected stage bf     : 2 file(s)" <<< "${bf_sim_out}" || fail "Expected 2 projected backfills in simulate output: ${bf_sim_out}"
assert_not_exists "${wq_bf_st}/sub/recent1.mkv"

PELAGO_TEST_NOW=$((T0 + 10000)) "${PELAGO}" rebalance wq_bf --once >/dev/null
assert_exists "${wq_bf_st}/sub/recent1.mkv"
assert_exists "${wq_bf_st}/recent2.mkv"
assert_not_exists "${wq_bf_st}/recent3.mkv"
assert_not_exists "${wq_bf_st}/too_big.mkv"
assert_not_exists "${wq_bf_st}/older_than_ttl.mkv"
[[ "$(stat -c '%Y' "${wq_bf_st}/sub")" == "$((T0 + 9600))" ]] || fail "Expected parent dir mtime synced on backfill"
wq_bf_cat="$(find "${PELAGO_STATE_DIR}/wq_bf/staging" -name '*.catalog' | head -n1 || true)"
grep -Fq $'sub/recent1.mkv\t'"$((10 * MB))"$'\t'"$((T0 + 9700))"$'\t' "${wq_bf_cat}" || fail "Missing backfilled catalog entry"
grep -Fq $'\tbackfill' "${wq_bf_cat}" || fail "Expected origin=backfill in catalog"

# REPLICATION=-1 vault must never backfill
sed -i 's/^REPLICATION=.*/REPLICATION=-1/' "${PELAGO_CONF_DIR}/wq_bf.conf"
rm -f "${wq_bf_st}/sub/recent1.mkv" "${wq_bf_st}/recent2.mkv"
PELAGO_TEST_NOW=$((T0 + 10000)) "${PELAGO}" rebalance wq_bf --once >/dev/null
assert_not_exists "${wq_bf_st}/sub/recent1.mkv"

unset PELAGO_TEST_MODE PELAGO_TEST_AUTO_BRANCHES PELAGO_TEST_BRANCHES PELAGO_TEST_NOW PELAGO_TEST_MIRROR_FSTYPE PELAGO_TEST_MIRROR_MOUNT PELAGO_HOLD_POOL_LOCK

echo "=== 9. Debian packaging & systemd safety integration verification ==="
bash "${REPO_ROOT}/tests/packaging-test.sh"

echo "All Pelago & Pelago-Chia smoke, packaging, and integration tests passed."
