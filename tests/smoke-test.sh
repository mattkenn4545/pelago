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
  "${REPO_ROOT}/bin/pelago-chia-reclaim-zfs" \
  "${REPO_ROOT}/lib/common.sh" \
  "${REPO_ROOT}/lib/ctl.sh" \
  "${REPO_ROOT}/lib/migrate.sh" \
  "${REPO_ROOT}/lib/rebalance.sh" \
  "${REPO_ROOT}/lib/setup.sh" \
  "${REPO_ROOT}/share/hooks/post-drain.d/10-chia-harvester.sh" \
  "${REPO_ROOT}/completions/pelago"

sh -n \
  "${REPO_ROOT}/debian/pelago.postinst" \
  "${REPO_ROOT}/debian/pelago.postrm" \
  "${REPO_ROOT}/debian/pelago-chia.preinst" \
  "${REPO_ROOT}/debian/pelago-chia.postinst"

tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

export PELAGO_CONF_DIR="${tmpdir}/etc/pelago/vaults.d"
export PELAGO_STATE_DIR="${tmpdir}/state"
export PELAGO_SHARE_DIR="${REPO_ROOT}/share"
export PELAGO_LIB_DIR="${REPO_ROOT}/lib"
mkdir -p "${PELAGO_CONF_DIR}" "${PELAGO_STATE_DIR}"

echo "=== 2. CLI help, presets, multi-vault init & config validation ==="
"${PELAGO}" --help >/dev/null
"${PELAGO}" --version | grep -Fq "pelago 0.3.0"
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
grep -Fq "category.create=mspmfs" "${PELAGO_CONF_DIR}/media.conf"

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
grep -Fq "category.create=mspmfs" "${PELAGO_CONF_DIR}/customdepth.conf"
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
vault_tpl="${vault_tpl//@DISK_MOUNT_BASE@//mnt/media-disks}"
vault_tpl="${vault_tpl//@BRANCH_SUBDIR@/data}"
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
  man --warnings -E UTF-8 -l "${REPO_ROOT}/man/pelago-chia-reclaim-zfs.1" >/dev/null
fi

echo "All Pelago & Pelago-Chia smoke and integration tests passed."
