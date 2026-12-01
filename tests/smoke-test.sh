#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PELAGO="${REPO_ROOT}/bin/pelago"
PELAGO_TOP="${REPO_ROOT}/bin/pelago-top"
export PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}"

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

# Section-aware TOML key setter using Python stdlib tomllib (no pelago imports).
# Usage: toml_set <file> <section_or_empty_for_root> <key> <toml_rhs_literal>
toml_set() {
  local fpath="$1" sec="$2" key="$3" rhs="$4"
  python3 - "${fpath}" "${sec}" "${key}" "${rhs}" <<'PY'
import pathlib, re, sys, tomllib

fpath, sec, key, rhs = sys.argv[1:5]
p = pathlib.Path(fpath)
lines = p.read_text(encoding="utf-8").splitlines(keepends=True)

hdr_re = re.compile(r'^\s*(\[\[?)([^\]]+)(\]\]?)\s*(?:#.*)?$')
key_re = re.compile(rf'^\s*{re.escape(key)}\s*=')

def is_target_header(m):
    return m is not None and m.group(1) == "[" and m.group(3) == "]" and m.group(2).strip() == sec

if sec == "":
    sec_start = 0
    sec_end = len(lines)
    for i, ln in enumerate(lines):
        if hdr_re.match(ln):
            sec_end = i
            break
    insert_at = sec_end
    while insert_at > sec_start and lines[insert_at - 1].strip() == "":
        insert_at -= 1
else:
    sec_start = -1
    sec_end = len(lines)
    for i, ln in enumerate(lines):
        m = hdr_re.match(ln)
        if sec_start < 0:
            if is_target_header(m):
                sec_start = i + 1
        elif m is not None:
            sec_end = i
            break
    if sec_start < 0:
        if lines and not lines[-1].endswith("\n"):
            lines[-1] += "\n"
        if lines and lines[-1].strip() != "":
            lines.append("\n")
        lines.append(f"[{sec}]\n")
        lines.append(f"{key} = {rhs}\n")
        text = "".join(lines)
        tomllib.loads(text)
        p.write_text(text, encoding="utf-8")
        sys.exit(0)
    insert_at = sec_end
    while insert_at > sec_start and lines[insert_at - 1].strip() == "":
        insert_at -= 1

new_line = f"{key} = {rhs}\n"
replaced = False
for i in range(sec_start, sec_end):
    if key_re.match(lines[i]):
        lines[i] = new_line
        replaced = True
        break

if not replaced:
    if insert_at > 0 and not lines[insert_at - 1].endswith("\n"):
        lines[insert_at - 1] += "\n"
    lines.insert(insert_at, new_line)

text = "".join(lines)
tomllib.loads(text)
p.write_text(text, encoding="utf-8")
PY
}

# Remove a key from a TOML section (or top-level root when sec == "").
toml_del() {
  local fpath="$1" sec="$2" key="$3"
  python3 - "${fpath}" "${sec}" "${key}" <<'PY'
import pathlib, re, sys, tomllib

fpath, sec, key = sys.argv[1:4]
p = pathlib.Path(fpath)
lines = p.read_text(encoding="utf-8").splitlines(keepends=True)
hdr_re = re.compile(r'^\s*(\[\[?)([^\]]+)(\]\]?)\s*(?:#.*)?$')
key_re = re.compile(rf'^\s*{re.escape(key)}\s*=')

in_target = (sec == "")
out = []
for ln in lines:
    m = hdr_re.match(ln)
    if m is not None:
        in_target = (m.group(1) == "[" and m.group(3) == "]" and m.group(2).strip() == sec)
        out.append(ln)
        continue
    if in_target and key_re.match(ln):
        continue
    out.append(ln)

text = "".join(out)
tomllib.loads(text)
p.write_text(text, encoding="utf-8")
PY
}

# Add a [[migration.sources]] block cleanly to a vault TOML config.
toml_add_migration_source() {
  local fpath="$1" src_path="$2" streams="${3:-1}"
  toml_del "${fpath}" "migration" "sources"
  python3 - "${fpath}" "${src_path}" "${streams}" <<'PY'
import pathlib, sys, tomllib

fpath, src_path, streams = sys.argv[1:4]
p = pathlib.Path(fpath)
text = p.read_text(encoding="utf-8")
if not text.endswith("\n"):
    text += "\n"
text += f'\n[[migration.sources]]\npath = "{src_path}"\nstreams = {int(streams)}\n'
tomllib.loads(text)
p.write_text(text, encoding="utf-8")
PY
}

# Query VaultStateDB SQLite staging_catalog without external sqlite3 CLI dependencies.
db_catalog_has() {
  local vault="$1" rel="$2" exp_origin="${3:-}" exp_size="${4:-}" exp_mtime_sec="${5:-}"
  local db_file="${PELAGO_STATE_DIR}/vaults/${vault}.db"
  [[ -f "${db_file}" ]] || return 1
  python3 - "${db_file}" "${rel}" "${exp_origin}" "${exp_size}" "${exp_mtime_sec}" <<'PY'
import sqlite3, sys

db_file, rel, exp_origin, exp_size, exp_msec = sys.argv[1:6]
conn = sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)
try:
    row = conn.execute(
        "SELECT size_bytes, mtime_ns, origin FROM staging_catalog WHERE rel_path = ?;",
        (rel,),
    ).fetchone()
finally:
    conn.close()
if row is None:
    sys.exit(1)
size_b, mtime_ns, origin = row
if exp_origin and origin != exp_origin:
    sys.exit(1)
if exp_size and int(size_b) != int(exp_size):
    sys.exit(1)
if exp_msec and (int(mtime_ns) // 1_000_000_000) != int(exp_msec):
    sys.exit(1)
PY
}

db_catalog_clear() {
  local vault="$1"
  local db_file="${PELAGO_STATE_DIR}/vaults/${vault}.db"
  [[ -f "${db_file}" ]] || fail "Expected SQLite DB to exist: ${db_file}"
  python3 - "${db_file}" <<'PY'
import sqlite3, sys

conn = sqlite3.connect(sys.argv[1])
try:
    conn.execute("DELETE FROM staging_catalog;")
    conn.commit()
finally:
    conn.close()
PY
}

echo "=== 1. Shell, Python & Debian maintainer script syntax checks ==="
bash -n \
  "${REPO_ROOT}/tests/smoke-test.sh" \
  "${REPO_ROOT}/tests/packaging-test.sh" \
  "${REPO_ROOT}/share/hooks/post-drain.d/10-chia-harvester.sh" \
  "${REPO_ROOT}/completions/pelago"

python3 -m py_compile \
  "${REPO_ROOT}/bin/pelago" \
  "${REPO_ROOT}/bin/pelago-top" \
  "${REPO_ROOT}/bin/pelago-chia-reclaim-zfs" \
  "${REPO_ROOT}"/pelago/*.py

sh -n \
  "${REPO_ROOT}/debian/pelago.postinst" \
  "${REPO_ROOT}/debian/pelago.postrm" \
  "${REPO_ROOT}/debian/pelago.prerm" \
  "${REPO_ROOT}/debian/pelago-chia.preinst" \
  "${REPO_ROOT}/debian/pelago-chia.postinst" \
  "${REPO_ROOT}/debian/chia-plot-vault.postrm"

tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

export PELAGO_CONF_DIR="${tmpdir}/etc/pelago/vaults.d"
export PELAGO_POOL_DIR="${tmpdir}/etc/pelago/pools.d"
export PELAGO_STATE_DIR="${tmpdir}/state"
export PELAGO_SHARE_DIR="${REPO_ROOT}/share"
mkdir -p "${PELAGO_CONF_DIR}" "${PELAGO_POOL_DIR}" "${PELAGO_STATE_DIR}"

echo "=== 2. CLI help, presets, multi-vault init & TOML config validation ==="
expected_ver="$(cd "${REPO_ROOT}" && dpkg-parsechangelog -S Version)"
expected_upstream="${expected_ver%%-*}"
"${PELAGO}" --help >/dev/null
"${PELAGO}" --version | grep -Fq "pelago ${expected_upstream}"
"${PELAGO}" top --help >/dev/null
"${REPO_ROOT}/bin/pelago-top" --help >/dev/null
"${PELAGO}" setup --help >/dev/null
"${PELAGO}" rebalance --help >/dev/null
"${PELAGO}" migrate --help >/dev/null
"${PELAGO}" hot-add --help >/dev/null
"${PELAGO}" hot-remove --help >/dev/null
"${PELAGO}" config --help >/dev/null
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

assert_exists "${PELAGO_CONF_DIR}/plots.toml"
assert_exists "${PELAGO_CONF_DIR}/media.toml"
assert_exists "${PELAGO_POOL_DIR}/plots.toml"
assert_exists "${PELAGO_POOL_DIR}/media.toml"
grep -Fq "depth = 0" "${PELAGO_CONF_DIR}/plots.toml"
grep -Fq "depth = 2" "${PELAGO_CONF_DIR}/media.toml"
grep -Fq 'balance_strategy = "equal-used-pct"' "${PELAGO_CONF_DIR}/media.toml"

# Multi-vault status shows both vaults
status_all="$("${PELAGO}" status)"
grep -Fq "Pelago Vault: media" <<< "${status_all}"
grep -Fq "Pelago Vault: plots" <<< "${status_all}"

# Ambiguous operational command without <vault> must fail when >1 vault exists
if "${PELAGO}" rebalance --plan >/dev/null 2>&1; then
  fail "Expected 'pelago rebalance --plan' without <vault> to fail when multiple vaults exist"
fi

# Invalid colocate.rules validation test
cp "${PELAGO_CONF_DIR}/media.toml" "${PELAGO_CONF_DIR}/bad.toml"
toml_set "${PELAGO_CONF_DIR}/bad.toml" "" "name" '"bad"'
toml_set "${PELAGO_CONF_DIR}/bad.toml" "" "branch_subdir" '"bad"'
toml_set "${PELAGO_CONF_DIR}/bad.toml" "colocate" "rules" '{"a/b" = 1}'
if "${PELAGO}" status bad >/dev/null 2>&1; then
  fail "Expected invalid colocate.rules ('a/b' = 1) to fail validation"
fi
cp "${PELAGO_CONF_DIR}/media.toml" "${PELAGO_CONF_DIR}/bad.toml"
toml_set "${PELAGO_CONF_DIR}/bad.toml" "" "name" '"bad"'
toml_set "${PELAGO_CONF_DIR}/bad.toml" "" "branch_subdir" '"bad"'
sed -i 's|^rules = .*|rules = { "series" = 2, "series" = 3 }|' "${PELAGO_CONF_DIR}/bad.toml"
if "${PELAGO}" status bad >/dev/null 2>&1; then
  fail "Expected duplicate colocate.rules key ('series') to fail validation"
fi
rm -f "${PELAGO_CONF_DIR}/bad.toml"

# CLI missing-arg guards, global -v on init, and --colocate-depth policy sync
for bad_cmd in "-v" "rebalance -v" "status -v" "setup -v" "migrate -v" "init foo --preset"; do
  # shellcheck disable=SC2086
  err_out="$("${PELAGO}" ${bad_cmd} 2>&1 || true)"
  grep -Fq "requires" <<< "${err_out}" || fail "Expected missing-arg error for 'pelago ${bad_cmd}', got: ${err_out}"
done
err_reclaim="$("${REPO_ROOT}/bin/pelago-chia-reclaim-zfs" --dataset 2>&1 || true)"
grep -Fq "expected one argument" <<< "${err_reclaim}" || fail "Expected missing-arg error for reclaim-zfs --dataset, got: ${err_reclaim}"
err_missing_path="$("${PELAGO}" status "${tmpdir}/no-such.toml" 2>&1 || true)"
grep -Fq "Configuration file not found" <<< "${err_missing_path}" || fail "Expected path-not-found error, got: ${err_missing_path}"

"${PELAGO}" -v customdepth init --preset largefile --colocate-depth 2 --mount "${tmpdir}/mnt/cd" >/dev/null
grep -Fq "depth = 2" "${PELAGO_CONF_DIR}/customdepth.toml"
custom_st="$("${PELAGO}" status customdepth)"
grep -Fq "create: mspmfs" <<< "${custom_st}"
rm -f "${PELAGO_CONF_DIR}/customdepth.toml" "${PELAGO_POOL_DIR}/customdepth.toml"

echo "=== 3. File-level rebalance, crash cleanup & exclude_glob test (plots, depth=0) ==="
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

toml_set "${PELAGO_CONF_DIR}/plots.toml" "storage" "min_free_bytes" "$(( 5 * 1024 * 1024 ))"
toml_set "${PELAGO_CONF_DIR}/plots.toml" "rebalance" "threshold_bytes" "$(( 15 * 1024 * 1024 ))"
toml_set "${PELAGO_CONF_DIR}/plots.toml" "rebalance" "hysteresis_bytes" "$(( 1 * 1024 * 1024 ))"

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

echo "=== 4. Split-level co-location, spanning-dir sync & rules test (media, depth=2) ==="
m_d1="${tmpdir}/mnt/media-disks/disk01/data"
m_d2="${tmpdir}/mnt/media-disks/disk02/data"
mkdir -p "${m_d1}" "${m_d2}" "${tmpdir}/mnt/media"

# Configure media vault with colocate.depth=2 and mixed rules (series:2, movies:2, music:3, downloads:0)
toml_set "${PELAGO_CONF_DIR}/media.toml" "colocate" "rules" '{"series" = 2, "movies" = 2, "music" = 3, "downloads" = 0}'
toml_set "${PELAGO_CONF_DIR}/media.toml" "storage" "min_free_bytes" "$(( 5 * 1024 * 1024 ))"
toml_set "${PELAGO_CONF_DIR}/media.toml" "rebalance" "threshold_bytes" "$(( 15 * 1024 * 1024 ))"
toml_set "${PELAGO_CONF_DIR}/media.toml" "rebalance" "hysteresis_bytes" "$(( 1 * 1024 * 1024 ))"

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

# Test unit with apostrophe, brackets, symlink, empty leaf subdir & multi-pattern exclude_glob
toml_set "${PELAGO_CONF_DIR}/media.toml" "colocate" "exclude_glob" '["*.tmp", "*.part", "*.partial~"]'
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

echo "=== 6. Zero-downtime migration & post-drain hook test ==="
mig_media_src="${tmpdir}/legacy-media"
mkdir -p "${mig_media_src}/series/The Bear/Season 01" "${mig_media_src}/series/The Bear/Season 02"
dd if=/dev/urandom of="${mig_media_src}/series/The Bear/Season 01/S01E01.mkv" bs=1M count=2 status=none
dd if=/dev/urandom of="${mig_media_src}/series/The Bear/Season 02/S02E01.mkv" bs=1M count=2 status=none

toml_add_migration_source "${PELAGO_CONF_DIR}/media.toml" "${mig_media_src}" 1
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

toml_add_migration_source "${PELAGO_CONF_DIR}/plots.toml" "${mig_plot_src}" 1
toml_set "${PELAGO_CONF_DIR}/plots.toml" "extensions.chia" "bin" "\"${mock_chia}\""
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
disk_tpl="${disk_tpl//@MOUNT_WHAT@//dev/disk/by-label/pelago-media-01}"
disk_tpl="${disk_tpl//@FS_TYPE@/ext4}"
disk_tpl="${disk_tpl//@MOUNT_OPTIONS@/noatime,nodiratime,nofail,x-systemd.device-timeout=12s}"
disk_tpl="${disk_tpl//@MOUNT_PATH@//mnt/media-disks/disk01}"
printf '%s\n' "${disk_tpl}" > "${sys_tmp}/${disk_unit}"

disk_xfs_unit="$(systemd-escape -p --suffix=mount /mnt/xpool-disks/disk01)"
disk_xfs_tpl="$(<"${REPO_ROOT}/share/systemd/disk.mount.in")"
disk_xfs_tpl="${disk_xfs_tpl//@VAULT_NAME@/pool:xpool}"
disk_xfs_tpl="${disk_xfs_tpl//@SLOT@/01}"
disk_xfs_tpl="${disk_xfs_tpl//@DISK_ID@/ata-EXAMPLE_XFS}"
disk_xfs_tpl="${disk_xfs_tpl//@LABEL@/pelago-xpool-01}"
disk_xfs_tpl="${disk_xfs_tpl//@MOUNT_WHAT@//dev/disk/by-partlabel/pelago-xpool-01}"
disk_xfs_tpl="${disk_xfs_tpl//@FS_TYPE@/xfs}"
disk_xfs_tpl="${disk_xfs_tpl//@MOUNT_OPTIONS@/noatime,nofail,x-systemd.device-timeout=12s}"
disk_xfs_tpl="${disk_xfs_tpl//@MOUNT_PATH@//mnt/xpool-disks/disk01}"
printf '%s\n' "${disk_xfs_tpl}" > "${sys_tmp}/${disk_xfs_unit}"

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
systemd-analyze verify "${sys_tmp}/${disk_unit}" "${sys_tmp}/${disk_xfs_unit}" "${sys_tmp}/mnt-media.mount" 2>/dev/null || true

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

echo "=== 8b. Balancing strategies (equal-used-pct, equal-used, pack) & TOML abstraction ==="
for preset_f in "${REPO_ROOT}"/share/presets/*.toml; do
  if grep -Eq '^[[:space:]]*(legacy_mergerfs_options|mergerfs_options)[[:space:]]*=' "${preset_f}"; then
    fail "Preset $(basename "${preset_f}") should not expose raw mergerfs options"
  fi
done

# Verify CLI synthesizes exact mergerfs create policies from balance_strategy + colocate.depth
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
  vname="strat_${st//-/_}_${dp}"
  cat > "${PELAGO_CONF_DIR}/${vname}.toml" <<EOF
name = "${vname}"
mount = "${tmpdir}/mnt/${vname}"
branch_subdir = "data"
disk_mount_base = "${tmpdir}/mnt/${vname}-disks"

[storage]
balance_strategy = "${st}"
cache_mode = "off"
min_free_gib = 33

[colocate]
depth = ${dp}
EOF
  st_txt="$("${PELAGO}" status "${vname}")"
  grep -Fq "create: ${exp}" <<< "${st_txt}" || fail "Strategy ${spec} text status missing 'create: ${exp}': ${st_txt}"
  grep -Fq "Cache      : off" <<< "${st_txt}" || fail "Strategy ${spec} text status missing 'Cache      : off': ${st_txt}"
  st_json="$("${PELAGO}" status "${vname}" --json)"
  python3 - "${spec}" "${exp}" "${st_json}" <<'PY'
import json, sys
spec, exp, raw = sys.argv[1], sys.argv[2], sys.argv[3]
d = json.loads(raw)
assert d["create_policy"] == exp, f"{spec}: expected create_policy={exp}, got {d['create_policy']}"
assert d["cache_mode"] == "off", f"{spec}: expected cache_mode=off, got {d['cache_mode']}"
PY
  rm -f "${PELAGO_CONF_DIR}/${vname}.toml"
done

# Verify equal-used-pct proportional rebalancing on heterogeneous drives (10 MiB vs 20 MiB)
pct_tmp="${tmpdir}/pct_vault"
mkdir -p "${pct_tmp}/disks/disk01/data" "${pct_tmp}/disks/disk02/data" "${pct_tmp}/mnt"
echo "$(( 10 * 1024 * 1024 )) 0" > "${pct_tmp}/disks/disk01/data/.pelago-test-df"
echo "$(( 20 * 1024 * 1024 )) 0" > "${pct_tmp}/disks/disk02/data/.pelago-test-df"
for k in 1 2 3 4 5 6; do
  dd if=/dev/zero of="${pct_tmp}/disks/disk01/data/item${k}.bin" bs=1048576 count=1 status=none
done

cat > "${PELAGO_CONF_DIR}/pcttest.toml" <<EOF
name = "pcttest"
mount = "${pct_tmp}/mnt"
branch_subdir = "data"
user = "$(id -un)"
group = "$(id -gn)"
disk_mount_base = "${pct_tmp}/disks"

[storage]
balance_strategy = "equal-used-pct"
cache_mode = "partial"
min_free_bytes = $(( 1024 * 1024 ))

[colocate]
depth = 0

[rebalance]
threshold_bytes = $(( 1024 * 1024 ))
hysteresis_bytes = $(( 128 * 1024 ))
EOF

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${pct_tmp}/disks/disk01/data=RW:${pct_tmp}/disks/disk02/data=RW"
"${PELAGO}" rebalance pcttest >/dev/null

d1_cnt="$(find "${pct_tmp}/disks/disk01/data" -maxdepth 1 -name 'item*.bin' | wc -l)"
d2_cnt="$(find "${pct_tmp}/disks/disk02/data" -maxdepth 1 -name 'item*.bin' | wc -l)"
[[ "${d1_cnt}" == "2" && "${d2_cnt}" == "4" ]] || fail "equal-used-pct expected 2/4 split on 10M/20M drives, got ${d1_cnt}/${d2_cnt}"

# Verify pack mode leaves placement untouched
toml_set "${PELAGO_CONF_DIR}/pcttest.toml" "storage" "balance_strategy" '"pack"'
dd if=/dev/zero of="${pct_tmp}/disks/disk01/data/item_pack.bin" bs=1048576 count=1 status=none
pack_plan="$("${PELAGO}" rebalance pcttest --plan)"
grep -Fq "State: PACKING" <<< "${pack_plan}" || fail "Expected PACKING state in --plan, got: ${pack_plan}"
"${PELAGO}" rebalance pcttest >/dev/null
assert_exists "${pct_tmp}/disks/disk01/data/item_pack.bin"

unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8c. Shared backing-drive pools (pool), conflict guards, locking & import ==="
"${PELAGO}" pool --help >/dev/null
"${PELAGO}" pool init main --disks-base "${tmpdir}/jbod" --label-prefix "jbod-" >/dev/null
assert_exists "${PELAGO_POOL_DIR}/main.toml"

# Create two vaults sharing pool 'main'
"${PELAGO}" init sh_media --preset media --pool main --mount "${tmpdir}/mnt/sh_media" >/dev/null
"${PELAGO}" init sh_arch --preset largefile --pool main --mount "${tmpdir}/mnt/sh_arch" >/dev/null
grep -Fq 'pool = "main"' "${PELAGO_CONF_DIR}/sh_media.toml"
grep -Fq 'branch_subdir = "sh_media"' "${PELAGO_CONF_DIR}/sh_media.toml"
if grep -Eq '^\[\[disks\]\]' "${PELAGO_CONF_DIR}/sh_media.toml"; then
  fail "Shared vault sh_media.toml should not contain [[disks]]"
fi

# 1) Strategy conflict resolution: sh_arch (equal-free) vs sh_media (equal-used-pct)
toml_set "${PELAGO_CONF_DIR}/sh_media.toml" "rebalance" "scope" '"pool"'
err_strat="$("${PELAGO}" rebalance sh_media --plan 2>&1 || true)"
grep -Fq "demoted to 'vault'" <<< "${err_strat}" || fail "Expected demotion warning for explicit scope='pool' conflict, got: ${err_strat}"
toml_set "${PELAGO_CONF_DIR}/sh_media.toml" "rebalance" "scope" '"auto"'

# Resolving by disabling rebalance on secondary vault sh_arch allows sh_media to proceed
toml_set "${PELAGO_CONF_DIR}/sh_arch.toml" "rebalance" "enabled" "false"
sh_media_st="$("${PELAGO}" status sh_media)"
grep -Fq "Disk Pool  : main" <<< "${sh_media_st}"

# 2) Duplicate branch_subdir guard
cp "${PELAGO_CONF_DIR}/sh_arch.toml" "${PELAGO_CONF_DIR}/sh_dup.toml"
toml_set "${PELAGO_CONF_DIR}/sh_dup.toml" "" "name" '"sh_dup"'
err_dup="$("${PELAGO}" status sh_dup 2>&1 || true)"
grep -Fq "both use branch_subdir='sh_arch'" <<< "${err_dup}" || fail "Expected duplicate branch_subdir error, got: ${err_dup}"
rm -f "${PELAGO_CONF_DIR}/sh_dup.toml"

# 3) pool + [[disks]] conflict guard
cp "${PELAGO_CONF_DIR}/sh_media.toml" "${PELAGO_CONF_DIR}/sh_bad.toml"
toml_set "${PELAGO_CONF_DIR}/sh_bad.toml" "" "name" '"sh_bad"'
toml_set "${PELAGO_CONF_DIR}/sh_bad.toml" "" "branch_subdir" '"sh_bad"'
cat >> "${PELAGO_CONF_DIR}/sh_bad.toml" <<'EOF'

[[disks]]
slot = "01"
device = "/dev/null"
state = "normal"
EOF
err_vd="$("${PELAGO}" status sh_bad 2>&1 || true)"
grep -Fq "must not also define [[disks]]" <<< "${err_vd}" || fail "Expected [[disks]]+pool error, got: ${err_vd}"
rm -f "${PELAGO_CONF_DIR}/sh_bad.toml"

# 4) Pool-level rebalance lock serialization
mkdir -p "${tmpdir}/jbod/disk01/sh_media" "${tmpdir}/jbod/disk02/sh_media" "${PELAGO_STATE_DIR}/lock"
export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/jbod/disk01/sh_media=RW:${tmpdir}/jbod/disk02/sh_media=RW"
defer_out="$(bash -c 'exec 8>"$1"; flock -x 8; "$2" rebalance sh_media 2>&1' _ "${PELAGO_STATE_DIR}/lock/pelago-pool-main.lock" "${PELAGO}")"
grep -Fq "[DEFER]" <<< "${defer_out}" || fail "Expected pool lock [DEFER] message, got: ${defer_out}"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

# 5) Standalone vault -> pool import migration
cat > "${PELAGO_CONF_DIR}/legacyv.toml" <<EOF
name = "legacyv"
mount = "${tmpdir}/mnt/legacyv"
branch_subdir = "data"
user = "$(id -un)"
group = "$(id -gn)"
disk_mount_base = "${tmpdir}/legacyv-disks"
disk_label_prefix = "legacyv-"
ext4_mkfs_args = ["-m", "0", "-T", "largefile4"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-FAKE1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-FAKE2"
state = "normal"

[storage]
balance_strategy = "equal-free"
cache_mode = "off"

[colocate]
depth = 0
EOF
"${PELAGO}" pool import legacyv >/dev/null
assert_exists "${PELAGO_POOL_DIR}/legacyv.toml"
grep -Fq 'pool = "legacyv"' "${PELAGO_CONF_DIR}/legacyv.toml"
if grep -Eq '^\[\[disks\]\]' "${PELAGO_CONF_DIR}/legacyv.toml"; then
  fail "Imported legacyv.toml should no longer contain [[disks]]"
fi
grep -Fq 'ata-FAKE2' "${PELAGO_POOL_DIR}/legacyv.toml"

echo "=== 8d. Per-vault replication=N & reconciliation on 1->2->3->2->1 ==="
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

cat > "${PELAGO_POOL_DIR}/replpool.toml" <<EOF
name = "replpool"
disk_mount_base = "${tmpdir}/repl-disks"
disk_label_prefix = "repl-"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-R1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-R2"
state = "normal"

[[disks]]
slot = "03"
device = "/dev/disk/by-id/ata-R3"
state = "normal"
EOF

"${PELAGO}" init replvault --preset general --pool replpool --mount "${tmpdir}/mnt/repl" --colocate-depth 1 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/replvault.toml" "" "branch_subdir" '"images"'
grep -Fq 'replication = 2' "${PELAGO_CONF_DIR}/replvault.toml"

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
toml_set "${PELAGO_CONF_DIR}/replvault.toml" "storage" "replication" "3"
"${PELAGO}" rebalance replvault >/dev/null
cnt_dir="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026 -maxdepth 0 -type d | wc -l)"
cnt_file="$(find "${tmpdir}/repl-disks"/disk*/images/loose.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_dir}" -eq 3 ]] || fail "Expected 3 replicas of trip2026 after 2->3, got ${cnt_dir}"
[[ "${cnt_file}" -eq 3 ]] || fail "Expected 3 replicas of loose.jpg after 2->3, got ${cnt_file}"

# 3 -> 2
toml_set "${PELAGO_CONF_DIR}/replvault.toml" "storage" "replication" "2"
"${PELAGO}" rebalance replvault >/dev/null
cnt_dir="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026 -maxdepth 0 -type d | wc -l)"
cnt_file="$(find "${tmpdir}/repl-disks"/disk*/images/loose.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_dir}" -eq 2 ]] || fail "Expected 2 replicas of trip2026 after 3->2, got ${cnt_dir}"
[[ "${cnt_file}" -eq 2 ]] || fail "Expected 2 replicas of loose.jpg after 3->2, got ${cnt_file}"

# 2 -> 1 (cleanup & consolidation)
toml_set "${PELAGO_CONF_DIR}/replvault.toml" "storage" "replication" "1"
"${PELAGO}" rebalance replvault >/dev/null
cnt_dir="$(find "${tmpdir}/repl-disks"/disk*/images/albums/trip2026 -maxdepth 0 -type d | wc -l)"
cnt_file="$(find "${tmpdir}/repl-disks"/disk*/images/loose.jpg -maxdepth 0 -type f | wc -l)"
[[ "${cnt_dir}" -eq 1 ]] || fail "Expected 1 copy of trip2026 after 2->1 cleanup, got ${cnt_dir}"
[[ "${cnt_file}" -eq 1 ]] || fail "Expected 1 copy of loose.jpg after 2->1 cleanup, got ${cnt_file}"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8e. External =RO branches & phased replication=2 migration ==="
mkdir -p "${tmpdir}/ro-src/albums/family" "${tmpdir}/ro-disks/disk01/images" "${tmpdir}/ro-disks/disk02/images" "${tmpdir}/ro-disks/disk03/images" "${tmpdir}/mnt/ro"
printf 'ro-photo-data' > "${tmpdir}/ro-src/albums/family/pic.jpg"
printf 'ro-loose-data' > "${tmpdir}/ro-src/standalone.jpg"
touch -d '2026-02-01 00:00:00' "${tmpdir}/ro-src/albums/family/pic.jpg" "${tmpdir}/ro-src/standalone.jpg"

cat > "${PELAGO_POOL_DIR}/ropool.toml" <<EOF
name = "ropool"
disk_mount_base = "${tmpdir}/ro-disks"
disk_label_prefix = "ro-"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-RO1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-RO2"
state = "normal"

[[disks]]
slot = "03"
device = "/dev/disk/by-id/ata-RO3"
state = "normal"
EOF
"${PELAGO}" init rovault --preset general --pool ropool --mount "${tmpdir}/mnt/ro" --colocate-depth 1 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/rovault.toml" "" "branch_subdir" '"images"'

export PELAGO_TEST_MODE=1
if "${PELAGO}" seed-add rovault "${tmpdir}/ro-disks/disk01/images" >/dev/null 2>&1; then
  fail "Expected seed-add inside disk_mount_base to fail"
fi
"${PELAGO}" seed-add rovault "${tmpdir}/ro-src" >/dev/null
grep -Fq 'seeds = [' "${PELAGO_CONF_DIR}/rovault.toml" || fail "Expected seeds = [...] in rovault.toml"
grep -Fq "${tmpdir}/ro-src" "${PELAGO_CONF_DIR}/rovault.toml"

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

# Phase 2: Detach RO via seed-remove and verify branch-add/branch-remove aliases -> 1 -> 2 Pool RW
"${PELAGO}" seed-remove rovault "${tmpdir}/ro-src" >/dev/null
if grep -Fq "${tmpdir}/ro-src" "${PELAGO_CONF_DIR}/rovault.toml"; then
  fail "Expected seed-remove to delete ${tmpdir}/ro-src from rovault.toml"
fi
"${PELAGO}" branch-add rovault "${tmpdir}/ro-src" >/dev/null
grep -Fq "${tmpdir}/ro-src" "${PELAGO_CONF_DIR}/rovault.toml" || fail "Expected branch-add to attach ${tmpdir}/ro-src"
"${PELAGO}" branch-remove rovault "${tmpdir}/ro-src" >/dev/null
if grep -Fq "${tmpdir}/ro-src" "${PELAGO_CONF_DIR}/rovault.toml"; then
  fail "Expected branch-remove to delete ${tmpdir}/ro-src from rovault.toml"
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

echo "=== 8f. Pool disk cordon (=NC), uncordon cleanup, drain (=RO), replication=0 skip & remove-disk ==="
mkdir -p "${tmpdir}/cd-disks/disk01/img" "${tmpdir}/cd-disks/disk02/img" "${tmpdir}/cd-disks/disk03/img" \
         "${tmpdir}/cd-disks/disk01/med" "${tmpdir}/cd-disks/disk02/med" "${tmpdir}/cd-disks/disk03/med" \
         "${tmpdir}/cd-disks/disk01/plt" "${tmpdir}/cd-disks/disk02/plt" "${tmpdir}/cd-disks/disk03/plt" \
         "${tmpdir}/mnt/cd_img" "${tmpdir}/mnt/cd_med" "${tmpdir}/mnt/cd_plt"

cat > "${PELAGO_POOL_DIR}/cdpool.toml" <<EOF
name = "cdpool"
disk_mount_base = "${tmpdir}/cd-disks"
disk_label_prefix = "cd-"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-CD1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-CD2"
state = "normal"

[[disks]]
slot = "03"
device = "/dev/disk/by-id/ata-CD3"
state = "normal"
EOF

"${PELAGO}" init cd_img --preset general --pool cdpool --mount "${tmpdir}/mnt/cd_img" --colocate-depth 0 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/cd_img.toml" "" "branch_subdir" '"img"'
"${PELAGO}" init cd_med --preset general --pool cdpool --mount "${tmpdir}/mnt/cd_med" --colocate-depth 0 --replication 1 >/dev/null
toml_set "${PELAGO_CONF_DIR}/cd_med.toml" "" "branch_subdir" '"med"'
"${PELAGO}" init cd_plt --preset general --pool cdpool --mount "${tmpdir}/mnt/cd_plt" --colocate-depth 0 --replication 0 >/dev/null
toml_set "${PELAGO_CONF_DIR}/cd_plt.toml" "" "branch_subdir" '"plt"'

printf 'img-data' > "${tmpdir}/cd-disks/disk01/img/a.jpg"
printf 'img-data' > "${tmpdir}/cd-disks/disk02/img/a.jpg"
printf 'med-data' > "${tmpdir}/cd-disks/disk01/med/b.mkv"
printf 'plt-data' > "${tmpdir}/cd-disks/disk01/plt/c.plot"

export PELAGO_TEST_MODE=1
# 1. Cordon disk01 (=NC)
"${PELAGO}" pool cordon cdpool disk01 >/dev/null
grep -Fq 'state = "cordoned"' "${PELAGO_POOL_DIR}/cdpool.toml"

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

# 3. Drain disk01 (=RO) -> evacuates replication=2 & replication=1, skips replication=0
"${PELAGO}" pool drain cdpool disk01 >/dev/null
grep -Fq 'state = "drained"' "${PELAGO_POOL_DIR}/cdpool.toml"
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

# 4. remove-disk --skip-drain permanently removes disk01 from [[disks]]
"${PELAGO}" pool remove-disk cdpool disk01 --skip-drain >/dev/null
if grep -Fq 'ata-CD1' "${PELAGO_POOL_DIR}/cdpool.toml"; then
  fail "Expected remove-disk to delete ata-CD1 from cdpool.toml [[disks]]"
fi
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8g. Universal --simulate (--dry-run) non-mutating verification ==="
sim_out="$("${PELAGO}" init simvault --preset general --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from init --simulate"
assert_not_exists "${PELAGO_CONF_DIR}/simvault.toml"

sim_out="$("${PELAGO}" pool init simpool --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from pool init --simulate"
assert_not_exists "${PELAGO_POOL_DIR}/simpool.toml"

sim_out="$("${PELAGO}" setup cd_med --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from setup --simulate"

sim_out="$("${PELAGO}" pool setup cdpool --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from pool setup --simulate"

# Test seed-add --simulate, pool drain --simulate, pool remove-disk --simulate & rebalance --dry-run without mutating
sim_ext="${tmpdir}/sim-ext-ro"
mkdir -p "${sim_ext}"
printf 'ext-data' > "${sim_ext}/ext.jpg"
sim_out="$("${PELAGO}" seed-add cd_img "${sim_ext}" --simulate)"
grep -Fq "[SIMULATE] Would add" <<< "${sim_out}" || fail "Expected [SIMULATE] Would add from seed-add --simulate, got: ${sim_out}"
if grep -Fq "${sim_ext}" "${PELAGO_CONF_DIR}/cd_img.toml"; then
  fail "seed-add --simulate should not modify cd_img.toml"
fi

sim_out="$("${PELAGO}" pool drain cdpool disk02 --simulate)"
grep -Fq "[SIMULATE] Would update" <<< "${sim_out}" || fail "Expected [SIMULATE] Would update from pool drain --simulate, got: ${sim_out}"
assert_exists "${tmpdir}/cd-disks/disk02/img/a.jpg"
if grep -Fq 'state = "drained"' "${PELAGO_POOL_DIR}/cdpool.toml"; then
  fail "pool drain --simulate should not mark disk02 drained in cdpool.toml"
fi

sim_out="$("${PELAGO}" pool remove-disk cdpool disk02 --simulate)"
grep -Fq "[SIMULATE]" <<< "${sim_out}" || fail "Expected [SIMULATE] from pool remove-disk --simulate"
grep -Fq 'ata-CD2' "${PELAGO_POOL_DIR}/cdpool.toml" || fail "pool remove-disk --simulate should not remove disk02"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/cd-disks/disk02/img=RW:${tmpdir}/cd-disks/disk03/img=RW"
sim_out="$("${PELAGO}" rebalance cd_img --dry-run)"
grep -Fq "Simulation Summary" <<< "${sim_out}" || fail "Expected Simulation Summary from rebalance --dry-run"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8h. Priority-ordered strategy conflicts, vault-scoped balancing & replication=-1 reaping ==="
mkdir -p "${tmpdir}/pr-disks"/{disk01,disk02}/{media,archive,scratch,plots}
cat > "${PELAGO_POOL_DIR}/prpool.toml" <<EOF
name = "prpool"
disk_mount_base = "${tmpdir}/pr-disks"
disk_label_prefix = "pr-disk"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-PR1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-PR2"
state = "normal"
EOF
"${PELAGO}" init pr_media --preset general --pool prpool --mount "${tmpdir}/mnt/pr_media" --strategy equal-used-pct --priority 100 --colocate-depth 0 >/dev/null
"${PELAGO}" init pr_arch --preset general --pool prpool --mount "${tmpdir}/mnt/pr_arch" --strategy equal-used --priority 50 --colocate-depth 0 >/dev/null
"${PELAGO}" init pr_scratch --preset general --pool prpool --mount "${tmpdir}/mnt/pr_scratch" --strategy equal-free --priority 10 --colocate-depth 0 >/dev/null
"${PELAGO}" init pr_plots --preset chia-plots --pool prpool --mount "${tmpdir}/mnt/pr_plots" --priority 20 >/dev/null
for vp_spec in "pr_media:media" "pr_arch:archive" "pr_scratch:scratch" "pr_plots:plots"; do
  IFS=: read -r vn bs <<< "${vp_spec}"
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "" "branch_subdir" "\"${bs}\""
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "storage" "min_free_bytes" "100"
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "rebalance" "threshold_bytes" "10"
done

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
grep -Fq "[YIELD]" <<< "${scratch_out}" || fail "Expected pr_scratch to yield equalization, got: ${scratch_out}"
assert_exists "${tmpdir}/pr-disks/disk01/scratch/s1.dat"

# 2. Verify replication=-1 reaping (no preemptive reap, oldest-first, skip exclude_glob, --incoming-size)
rm -f "${tmpdir}/pr-disks/disk01/archive/.pelago-test-df" "${tmpdir}/pr-disks/disk02/archive/.pelago-test-df"
printf '1000 700\n' > "${tmpdir}/pr-disks/disk01/media/.pelago-test-df"
printf '1000 700\n' > "${tmpdir}/pr-disks/disk02/media/.pelago-test-df"
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/plots/old.plot" bs=1 count=80 status=none
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/plots/new.plot" bs=1 count=80 status=none
dd if=/dev/zero of="${tmpdir}/pr-disks/disk01/plots/active.tmp" bs=1 count=80 status=none
touch -d '2026-01-01 00:00:00' "${tmpdir}/pr-disks/disk01/plots/old.plot"
touch -d '2026-01-02 00:00:00' "${tmpdir}/pr-disks/disk01/plots/new.plot"

# 2a. Sufficient headroom (300 free >= 100 min_free_bytes): must NOT preemptively reap
export PELAGO_TEST_BRANCHES="${tmpdir}/pr-disks/disk01/media=RW:${tmpdir}/pr-disks/disk02/media=RW"
"${PELAGO}" rebalance pr_media >/dev/null
assert_exists "${tmpdir}/pr-disks/disk01/plots/old.plot"

# 2b. Simulate incoming write of 450B (> 200+200 headroom): must project reaping old.plot without deleting
sim_inc="$("${PELAGO}" rebalance pr_media --simulate --incoming-size 450)"
grep -Fq "[REAP]" <<< "${sim_inc}" || fail "Expected [REAP] in --incoming-size simulation, got: ${sim_inc}"
grep -Fq "old.plot" <<< "${sim_inc}" || fail "Expected oldest plot old.plot to be reaped first"
assert_exists "${tmpdir}/pr-disks/disk01/plots/old.plot"

# 2c. Real low-headroom condition (disk01 only 50B free < 100B min_free_bytes): reaps old.plot, keeps new.plot & active.tmp, records warning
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

echo "=== 8i. Outbound full-vault mirrors (mirrors.paths, mirror-add/remove, strict sync) ==="
mkdir -p "${tmpdir}/mir-disks"/{disk01,disk02}/data/shows/showA
mkdir -p "${tmpdir}/mir-disks/disk02/data/shows/showB"
mkdir -p "${tmpdir}/mir-dest"
cat > "${PELAGO_POOL_DIR}/mirpool.toml" <<EOF
name = "mirpool"
disk_mount_base = "${tmpdir}/mir-disks"
disk_label_prefix = "mir-disk"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-MIR1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-MIR2"
state = "normal"
EOF
"${PELAGO}" init mirvault --preset general --pool mirpool --mount "${tmpdir}/mnt/mir" --colocate-depth 2 --replication 1 >/dev/null
toml_set "${PELAGO_CONF_DIR}/mirvault.toml" "" "branch_subdir" '"data"'
printf 'ep1-data' > "${tmpdir}/mir-disks/disk01/data/shows/showA/ep1.mkv"
printf 'ep2-data' > "${tmpdir}/mir-disks/disk02/data/shows/showB/ep2.mkv"
printf 'loose-v1' > "${tmpdir}/mir-disks/disk01/data/root.nfo"
touch -d '2026-01-01 00:00:00' "${tmpdir}/mir-disks/disk01/data/root.nfo"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${tmpdir}/mir-disks/disk01/data=RW:${tmpdir}/mir-disks/disk02/data=RW"

# 1. Validation: reject mirror inside disk_mount_base or seeds
if "${PELAGO}" mirror-add mirvault "${tmpdir}/mir-disks/disk01/data" >/dev/null 2>&1; then
  fail "Expected mirror-add inside disk_mount_base to fail"
fi
mkdir -p "${tmpdir}/mir-seed"
"${PELAGO}" seed-add mirvault "${tmpdir}/mir-seed" >/dev/null
if "${PELAGO}" seed-add mirvault "${tmpdir}/mir-seed" --mirror >/dev/null 2>&1; then
  fail "Expected mirror-add colliding with seeds to fail"
fi
"${PELAGO}" seed-remove mirvault "${tmpdir}/mir-seed" >/dev/null

# 2. Simulate preview before attaching + rebalance --simulate preview after attaching
sim_mir="$("${PELAGO}" mirror-add mirvault "${tmpdir}/mir-dest" --simulate)"
grep -Fq "[SIMULATE] Would add" <<< "${sim_mir}" || fail "Expected [SIMULATE] Would add in mirror-add --simulate, got: ${sim_mir}"
assert_not_exists "${tmpdir}/mir-dest/shows/showA/ep1.mkv"
if grep -Fq "${tmpdir}/mir-dest" "${PELAGO_CONF_DIR}/mirvault.toml"; then
  fail "mirror-add --simulate should not modify mirvault.toml"
fi

# 3. Attach via seed-add --mirror, verify rebalance --simulate projects 3 units, then run rebalance -> all units mirrored
"${PELAGO}" seed-add mirvault "${tmpdir}/mir-dest" --mirror >/dev/null
grep -Fq '[[mirrors.paths]]' "${PELAGO_CONF_DIR}/mirvault.toml" || fail "Expected [[mirrors.paths]] in mirvault.toml"
sim_reb_mir="$("${PELAGO}" rebalance mirvault --mirrors-only --simulate)"
grep -Fq "Projected mirror syncs : 3 unit(s)" <<< "${sim_reb_mir}" || fail "Expected 3 projected mirror syncs in rebalance --simulate, got: ${sim_reb_mir}"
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
if grep -Fq "${tmpdir}/mir-dest" "${PELAGO_CONF_DIR}/mirvault.toml"; then
  fail "Expected mirror-remove to delete ${tmpdir}/mir-dest from mirvault.toml"
fi
assert_exists "${tmpdir}/mir-dest/shows/showA/ep1.mkv"
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8j. Pool-wide & per-vault write-back staging tiers (replication<=1 default, TTL, high-water, replication=-1 gate) ==="
mkdir -p "${tmpdir}/st-disks"/{disk01,disk02}/{media,images,plots}
mkdir -p "${tmpdir}/st-nvme"
cat > "${PELAGO_POOL_DIR}/stpool.toml" <<EOF
name = "stpool"
disk_mount_base = "${tmpdir}/st-disks"
disk_label_prefix = "st-disk"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-ST1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-ST2"
state = "normal"
EOF
"${PELAGO}" init st_media --preset general --pool stpool --mount "${tmpdir}/mnt/st_media" --colocate-depth 0 --replication 1 >/dev/null
"${PELAGO}" init st_images --preset general --pool stpool --mount "${tmpdir}/mnt/st_images" --colocate-depth 0 --replication 2 >/dev/null
"${PELAGO}" init st_plots --preset chia-plots --pool stpool --mount "${tmpdir}/mnt/st_plots" >/dev/null
for sp_spec in "st_media:media" "st_images:images" "st_plots:plots"; do
  IFS=: read -r vn bs <<< "${sp_spec}"
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "" "branch_subdir" "\"${bs}\""
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "storage" "min_free_bytes" "100"
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "rebalance" "threshold_bytes" "10"
done

# 1. Attach pool-wide staging -> active for plots (-1) & media (1), skipped by default for images (2)
"${PELAGO}" pool stage-add stpool "${tmpdir}/st-nvme" --ttl 1h >/dev/null
grep -Fq '[[staging]]' "${PELAGO_POOL_DIR}/stpool.toml" || fail "Expected [[staging]] entry in stpool.toml"
grep -Fq "${tmpdir}/st-nvme" "${PELAGO_POOL_DIR}/stpool.toml" || fail "Expected staging path in stpool.toml"
grep -Fq 'ttl = "1h"' "${PELAGO_POOL_DIR}/stpool.toml" || fail "Expected ttl = \"1h\" in stpool.toml"
[[ -d "${tmpdir}/st-nvme/media" && -d "${tmpdir}/st-nvme/plots" ]] || fail "Expected staging subdirs for media & plots"
assert_not_exists "${tmpdir}/st-nvme/images"
img_st="$("${PELAGO}" status st_images)"
grep -Fq "skipped (pool staging defaults to REPLICATION<=1" <<< "${img_st}" || fail "Expected skipped note for replication=2 st_images"

# 2. st_plots (replication=-1): chia-plots preset defaults to staging.ttl="0s" (immediate plot offload, ignores .tmp)
grep -Fq 'ttl = "0s"' "${PELAGO_CONF_DIR}/st_plots.toml" || fail "Expected chia-plots preset to default staging.ttl='0s'"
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

# Override staging.ttl="" on st_plots to verify inheriting pool --ttl 1h keeps fresh plot & flushes aged plot
toml_set "${PELAGO_CONF_DIR}/st_plots.toml" "staging" "ttl" '""'
dd if=/dev/zero of="${tmpdir}/st-nvme/plots/fresh.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/st-nvme/plots/aged.plot" bs=1 count=150 status=none
touch -d '2026-01-01 00:00:00' "${tmpdir}/st-nvme/plots/aged.plot"
"${PELAGO}" rebalance st_plots >/dev/null
assert_exists "${tmpdir}/st-nvme/plots/fresh.plot"
assert_exists "${tmpdir}/st-nvme/plots/writing.tmp"
assert_not_exists "${tmpdir}/st-nvme/plots/aged.plot"
cnt_ap="$(find "${tmpdir}/st-disks"/disk*/plots/aged.plot -maxdepth 0 -type f | wc -l)"
[[ "${cnt_ap}" -eq 1 ]] || fail "Expected aged.plot flushed to pool HDD, got ${cnt_ap}"

# 3. st_media (replication=1) on pool full of replication=-1 plots: flushes & reaps oldest plot, and triggers =NC gate when plots exhausted
rm -f "${tmpdir}/st-nvme/plots/fresh.plot" "${tmpdir}/st-nvme/plots/writing.tmp"
printf '1000 920\n' > "${tmpdir}/st-disks/disk01/media/.pelago-test-df"
printf '1000 920\n' > "${tmpdir}/st-disks/disk02/media/.pelago-test-df"
rm -f "${tmpdir}/st-disks"/disk*/plots/aged.plot
dd if=/dev/zero of="${tmpdir}/st-disks/disk01/plots/victim1.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/st-disks/disk02/plots/victim2.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/st-nvme/media/movie.mkv" bs=1 count=120 status=none
touch -d '2026-01-01 00:00:00' "${tmpdir}/st-nvme/media/movie.mkv"
export PELAGO_TEST_BRANCHES="${tmpdir}/st-nvme/media=RW:${tmpdir}/st-disks/disk01/media=RW:${tmpdir}/st-disks/disk02/media=RW"
med_reb="$("${PELAGO}" rebalance st_media)"
grep -Eq '\[STAGE-(FLUSH|EVICT)\]' <<< "${med_reb}" || fail "Expected [STAGE-FLUSH]/[STAGE-EVICT] for st_media, got: ${med_reb}"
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

# 4. st_images (replication=2) explicit opt-in via stage-add: immediate 2x replication on first pass, keeps staged copy until TTL expires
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

# 5. High-water early flush + stage-remove flushes remaining files before detaching
printf '1000 700\n' > "${tmpdir}/st-nvme/media/.pelago-test-df"
printf '1000 100\n' > "${tmpdir}/st-disks/disk01/media/.pelago-test-df"
printf '1000 100\n' > "${tmpdir}/st-disks/disk02/media/.pelago-test-df"
dd if=/dev/zero of="${tmpdir}/st-nvme/media/hw.mkv" bs=1 count=100 status=none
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
# 1. Verify CLI-rendered vault .mount unit includes parallel-direct-writes=true
sys_8k="${tmpdir}/sys_8k"
st_8k_dir="${tmpdir}/st_8k_dir"
mkdir -p "${sys_8k}" "${st_8k_dir}"
unit_8k="$(systemd-escape -p --suffix=mount "${tmpdir}/mnt/st_media")"
: > "${sys_8k}/${unit_8k}"
PELAGO_TEST_MODE=1 PELAGO_SYSTEMD_UNIT_DIR="${sys_8k}" "${PELAGO}" stage-add st_media "${st_8k_dir}" >/dev/null
grep -Fq "parallel-direct-writes=true" "${sys_8k}/${unit_8k}" || fail "Expected parallel-direct-writes=true in rendered mount unit, got: $(cat "${sys_8k}/${unit_8k}")"
PELAGO_TEST_MODE=1 PELAGO_SYSTEMD_UNIT_DIR="${sys_8k}" "${PELAGO}" stage-remove st_media "${st_8k_dir}" >/dev/null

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
if grep -Fq "${tmpdir}/st-nvme" "${PELAGO_POOL_DIR}/stpool.toml"; then
  fail "Expected pool stage-remove to delete ${tmpdir}/st-nvme from stpool.toml"
fi
unset PELAGO_TEST_MODE PELAGO_TEST_BRANCHES

echo "=== 8m. Parallel multi-disk staging flush, replication waves & pelago-top live dashboard ==="
mkdir -p "${tmpdir}/p4-disks"/{disk01,disk02,disk03,disk04}/{plots,images}
mkdir -p "${tmpdir}/p4-nvme"
cat > "${PELAGO_POOL_DIR}/p4pool.toml" <<EOF
name = "p4pool"
disk_mount_base = "${tmpdir}/p4-disks"
disk_label_prefix = "p4-disk"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-P41"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-P42"
state = "normal"

[[disks]]
slot = "03"
device = "/dev/disk/by-id/ata-P43"
state = "normal"

[[disks]]
slot = "04"
device = "/dev/disk/by-id/ata-P44"
state = "normal"
EOF
"${PELAGO}" init p4_plots --preset chia-plots --pool p4pool --mount "${tmpdir}/mnt/p4_plots" >/dev/null
"${PELAGO}" init p4_img --preset general --pool p4pool --mount "${tmpdir}/mnt/p4_img" --colocate-depth 0 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/p4_plots.toml" "" "branch_subdir" '"plots"'
toml_set "${PELAGO_CONF_DIR}/p4_plots.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/p4_plots.toml" "rebalance" "threshold_bytes" "10"

toml_set "${PELAGO_CONF_DIR}/p4_img.toml" "" "branch_subdir" '"images"'
toml_set "${PELAGO_CONF_DIR}/p4_img.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/p4_img.toml" "rebalance" "threshold_bytes" "10"
toml_set "${PELAGO_CONF_DIR}/p4_img.toml" "staging" "use_pool_staging" '"true"'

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

# 2. Parallel replication wave from staging for replication=2 vault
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
mkdir -p "${PELAGO_STATE_DIR}/log"
: > "${PELAGO_STATE_DIR}/log/p4_plots.log"
for log_i in 1 2 3 4 5 6 7 8; do
  printf '[2099-11-19 14:40:4%d] [STAGE-FLUSH] Moving (ttl, idle=61s) file /scratch/landing/plots:%s (77.96 GiB) -> disk01\n' \
    "${log_i}" "${long_plot}" >> "${PELAGO_STATE_DIR}/log/p4_plots.log"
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
rm -f "${PELAGO_STATE_DIR}/log/p4_plots.log"

rm -rf "${tmpdir}/p4-disks/disk01/plots/.rebalance.test123"
top_idle="$("${REPO_ROOT}/bin/pelago-top" p4_plots --once)"
grep -Fq "(no active reconciler transfers in flight)" <<< "${top_idle}" || fail "Expected idle transfer notice when no workers active, got: ${top_idle}"

"${PELAGO}" pool stage-remove p4pool "${tmpdir}/p4-nvme" --skip-flush >/dev/null
unset PELAGO_TEST_MODE

echo "=== 8n. Cross-vault priority preemption & replication>1 precedence ==="
mkdir -p "${tmpdir}/preempt-disks"/{disk01,disk02,disk03}/{plots,images}
mkdir -p "${tmpdir}/preempt-nvme"
cat > "${PELAGO_POOL_DIR}/st_preempt_pool.toml" <<EOF
name = "st_preempt_pool"
disk_mount_base = "${tmpdir}/preempt-disks"
disk_label_prefix = "preempt-disk"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-PR1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-PR2"
state = "normal"

[[disks]]
slot = "03"
device = "/dev/disk/by-id/ata-PR3"
state = "normal"
EOF
"${PELAGO}" init st_pr_plots --preset chia-plots --pool st_preempt_pool --mount "${tmpdir}/mnt/st_pr_plots" >/dev/null
"${PELAGO}" init st_pr_images --preset general --pool st_preempt_pool --mount "${tmpdir}/mnt/st_pr_images" --colocate-depth 0 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/st_pr_plots.toml" "" "branch_subdir" '"plots"'
toml_set "${PELAGO_CONF_DIR}/st_pr_plots.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/st_pr_plots.toml" "rebalance" "threshold_bytes" "10"
toml_set "${PELAGO_CONF_DIR}/st_pr_plots.toml" "rebalance" "priority" "20"

toml_set "${PELAGO_CONF_DIR}/st_pr_images.toml" "" "branch_subdir" '"images"'
toml_set "${PELAGO_CONF_DIR}/st_pr_images.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/st_pr_images.toml" "rebalance" "threshold_bytes" "10"
toml_set "${PELAGO_CONF_DIR}/st_pr_images.toml" "rebalance" "priority" "50"

"${PELAGO}" pool stage-add st_preempt_pool "${tmpdir}/preempt-nvme" --ttl 0s >/dev/null
for d_i in disk01 disk02 disk03; do
  printf '5000 1000\n' > "${tmpdir}/preempt-disks/${d_i}/plots/.pelago-test-df"
  printf '5000 1000\n' > "${tmpdir}/preempt-disks/${d_i}/images/.pelago-test-df"
done

# 1. Under-replicated replication=2 sibling must preempt replication=-1 staging flush
# Also export PELAGO_CONF (mirroring systemd->runuser privilege drop) to ensure sibling lookup ignores stale PELAGO_CONF.
dd if=/dev/zero of="${tmpdir}/preempt-nvme/plots/p1.plot" bs=1 count=150 status=none
dd if=/dev/zero of="${tmpdir}/preempt-disks/disk01/images/photo_urgent.jpg" bs=1 count=150 status=none

export PELAGO_TEST_MODE=1
export PELAGO_TEST_PREEMPT=1
export PELAGO_TEST_AUTO_BRANCHES=1
preempt_out="$(PELAGO_CONF="${PELAGO_CONF_DIR}/st_pr_plots.toml" "${PELAGO}" rebalance st_pr_plots)"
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
cat > "${PELAGO_POOL_DIR}/st_log_pool.toml" <<EOF
name = "st_log_pool"
disk_mount_base = "${tmpdir}/log-disks"
disk_label_prefix = "log-disk"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-LG1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-LG2"
state = "normal"
EOF
"${PELAGO}" init st_log_img --preset general --pool st_log_pool --mount "${tmpdir}/mnt/st_log_img" --colocate-depth 0 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/st_log_img.toml" "" "branch_subdir" '"images"'
toml_set "${PELAGO_CONF_DIR}/st_log_img.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/st_log_img.toml" "rebalance" "threshold_bytes" "10"
toml_set "${PELAGO_CONF_DIR}/st_log_img.toml" "rebalance" "log_quiet_after" '"15m"'
printf '5000 1000\n' > "${tmpdir}/log-disks/disk01/images/.pelago-test-df"
printf '5000 1000\n' > "${tmpdir}/log-disks/disk02/images/.pelago-test-df"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_AUTO_BRANCHES=1
mkdir -p "${PELAGO_STATE_DIR}/lock" "${PELAGO_STATE_DIR}/log"
log_pool_lock="${PELAGO_STATE_DIR}/lock/pelago-pool-st_log_pool.lock"
vault_log_file="${PELAGO_STATE_DIR}/log/st_log_img.log"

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

# 3. Lock-busy ('already running') silencing via SQLite VaultStateDB
vault_lock_file="${PELAGO_STATE_DIR}/lock/pelago-vault-st_log_img.lock"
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
cat > "${PELAGO_POOL_DIR}/st_tm_pool.toml" <<EOF
name = "st_tm_pool"
disk_mount_base = "${tmpdir}/tm-disks"
disk_label_prefix = "tm-disk"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-TM1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-TM2"
state = "normal"
EOF
"${PELAGO}" init tm_img --preset general --pool st_tm_pool --mount "${tmpdir}/mnt/tm_img" --colocate-depth 0 --replication 2 >/dev/null
"${PELAGO}" init tm_docs --preset general --pool st_tm_pool --mount "${tmpdir}/mnt/tm_docs" --colocate-depth 1 --replication 1 >/dev/null
"${PELAGO}" init tm_ephem --preset chia-plots --pool st_tm_pool --mount "${tmpdir}/mnt/tm_ephem" >/dev/null
"${PELAGO}" init tm_zero --preset general --pool st_tm_pool --mount "${tmpdir}/mnt/tm_zero" --colocate-depth 0 --replication 0 >/dev/null
for tm_spec in "tm_img:images" "tm_docs:docs" "tm_ephem:ephem" "tm_zero:scratch"; do
  IFS=: read -r tv bs <<< "${tm_spec}"
  toml_set "${PELAGO_CONF_DIR}/${tv}.toml" "" "branch_subdir" "\"${bs}\""
  toml_set "${PELAGO_CONF_DIR}/${tv}.toml" "storage" "min_free_bytes" "100"
  toml_set "${PELAGO_CONF_DIR}/${tv}.toml" "rebalance" "threshold_bytes" "10"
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

# 1. pool mirror-add --transient --simulate is read-only & describes per-vault behavior
sim_pm_out="$("${PELAGO}" pool mirror-add st_tm_pool "${tmpdir}/tm-usb" --transient --simulate)"
grep -Fq "Would add" <<< "${sim_pm_out}" || fail "Expected 'Would add' in pool mirror-add --simulate, got: ${sim_pm_out}"
grep -Fq "Would enable pool mirror for 'tm_img'" <<< "${sim_pm_out}" || fail "Expected tm_img enabled in --simulate, got: ${sim_pm_out}"
grep -Fq "Would enable pool mirror for 'tm_docs'" <<< "${sim_pm_out}" || fail "Expected tm_docs enabled in --simulate, got: ${sim_pm_out}"
grep -Fq "Would skip pool mirror for ephemeral vault 'tm_ephem'" <<< "${sim_pm_out}" || fail "Expected tm_ephem skipped in --simulate, got: ${sim_pm_out}"
assert_not_exists "${tmpdir}/tm-usb/.pelago-mirror-id"
assert_not_exists "${tmpdir}/tm-usb/images"
if grep -Fq '[[mirrors]]' "${PELAGO_POOL_DIR}/st_tm_pool.toml"; then
  fail "pool mirror-add --simulate must not mutate pool conf"
fi

# 2. Live pool mirror-add --transient (defaults: mode=mirror, maxdel=25, stale=14d) + use_pool_mirror="true" opt-in + cross-owner conflict
toml_set "${PELAGO_CONF_DIR}/tm_zero.toml" "mirrors" "use_pool_mirror" '"true"'
"${PELAGO}" pool mirror-add st_tm_pool "${tmpdir}/tm-usb" --transient >/dev/null
assert_exists "${tmpdir}/tm-usb/.pelago-mirror-id"
grep -Fq "scope=pool" "${tmpdir}/tm-usb/.pelago-mirror-id" || fail "Expected scope=pool in sentinel"
grep -Fq "owner=st_tm_pool" "${tmpdir}/tm-usb/.pelago-mirror-id" || fail "Expected owner=st_tm_pool in sentinel"
grep -Fq '[[mirrors]]' "${PELAGO_POOL_DIR}/st_tm_pool.toml" || fail "Expected [[mirrors]] in pool TOML"
grep -Fq 'transient = true' "${PELAGO_POOL_DIR}/st_tm_pool.toml" || fail "Expected transient = true in [[mirrors]]"
grep -Fq 'max_delete_pct = 25' "${PELAGO_POOL_DIR}/st_tm_pool.toml" || fail "Expected max_delete_pct = 25 in [[mirrors]]"
grep -Fq 'stale_after = "14d"' "${PELAGO_POOL_DIR}/st_tm_pool.toml" || fail "Expected stale_after = \"14d\" in [[mirrors]]"
grep -Fq 'id = "' "${PELAGO_POOL_DIR}/st_tm_pool.toml" || fail "Expected id = in [[mirrors]]"
if grep -Fq 'mode = "additive"' "${PELAGO_POOL_DIR}/st_tm_pool.toml"; then
  fail "Expected --transient to default to mode = \"mirror\", not mode = \"additive\""
fi
if "${PELAGO}" mirror-add tm_img "${tmpdir}/tm-usb" >/dev/null 2>&1; then
  fail "Expected cross-owner sentinel conflict when attaching pool mirror root directly to a vault"
fi

sim_tm_img="$("${PELAGO}" rebalance tm_img --mirrors-only --simulate)"
grep -Fq "Projected mirror syncs : 2 unit(s)" <<< "${sim_tm_img}" || fail "Expected 2 projected mirror syncs on tm_img --simulate, got: ${sim_tm_img}"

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
tm_pool_lock="${PELAGO_STATE_DIR}/lock/pelago-pool-st_tm_pool.lock"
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
if grep -Fq '[[mirrors]]' "${PELAGO_POOL_DIR}/st_tm_pool.toml"; then
  fail "Expected [[mirrors]] removed after pool mirror-remove"
fi
assert_exists "${tmpdir}/tm-usb/images/a.jpg"

echo "=== 8q. drop_cache_on_close, SQLite warm write-through catalog, eviction, stage-evict & Option 2 backfill ==="
wq_root="${tmpdir}/wq"
mkdir -p "${wq_root}" "${wq_root}/disks_cache/disk01/data" "${wq_root}/disks_cache/disk01/wq_cache"

# 1. drop_cache_on_close validation, CLI status & rendered mount options (no lib/*.sh)
cat > "${PELAGO_CONF_DIR}/wq_cache.toml" <<EOF
name = "wq_cache"
mount = "${wq_root}/mnt_cache"
branch_subdir = "data"
disk_mount_base = "${wq_root}/disks_cache"

[[disks]]
slot = "01"
device = "test"
state = "normal"

[storage]
balance_strategy = "equal-used-pct"
cache_mode = "partial"
drop_cache_on_close = true

[colocate]
depth = 2
EOF
sys_8q="${tmpdir}/sys_8q"
wq_dummy_seed="${wq_root}/dummy_seed"
mkdir -p "${sys_8q}" "${wq_dummy_seed}"
unit_8q="$(systemd-escape -p --suffix=mount "${wq_root}/mnt_cache")"
: > "${sys_8q}/${unit_8q}"

wq_st_1="$("${PELAGO}" status wq_cache)"
grep -Fq "drop-on-close=1" <<< "${wq_st_1}" || fail "Expected drop-on-close=1 by default"
PELAGO_TEST_MODE=1 PELAGO_SYSTEMD_UNIT_DIR="${sys_8q}" "${PELAGO}" seed-add wq_cache "${wq_dummy_seed}" >/dev/null
grep -Fq "dropcacheonclose=true" "${sys_8q}/${unit_8q}" || fail "Expected dropcacheonclose=true in rendered mount unit"

toml_set "${PELAGO_CONF_DIR}/wq_cache.toml" "storage" "drop_cache_on_close" "false"
wq_st_0="$("${PELAGO}" status wq_cache)"
grep -Fq "drop-on-close=0" <<< "${wq_st_0}" || fail "Expected drop-on-close=0 when false"
PELAGO_TEST_MODE=1 PELAGO_SYSTEMD_UNIT_DIR="${sys_8q}" "${PELAGO}" seed-remove wq_cache "${wq_dummy_seed}" >/dev/null
grep -Fq "dropcacheonclose=false" "${sys_8q}/${unit_8q}" || fail "Expected dropcacheonclose=false in rendered mount unit"

toml_set "${PELAGO_CONF_DIR}/wq_cache.toml" "storage" "drop_cache_on_close" "2"
if "${PELAGO}" status wq_cache >/dev/null 2>&1; then
  fail "Expected invalid drop_cache_on_close=2 to fail config validation"
fi
toml_set "${PELAGO_CONF_DIR}/wq_cache.toml" "storage" "drop_cache_on_close" "false"

# 2. CLI stage-add validation & option persistence (high_water < low_water guard + in-place update)
wq_cli_st="${wq_root}/cli_stage"
mkdir -p "${wq_cli_st}"
if "${PELAGO}" stage-add wq_cache "${wq_cli_st}" --high-water 50 --low-water 70 >/dev/null 2>&1; then
  fail "Expected stage-add with high_water < low_water to fail validation"
fi
"${PELAGO}" stage-add wq_cache "${wq_cli_st}" --ttl 2h --min-free 2M --high-water 80 --low-water 60 --backfill-age 1h --backfill-max-pct 45 >/dev/null
for pat in 'ttl = "2h"' 'min_free = "2M"' 'high_water_pct = 80' 'low_water_pct = 60' 'backfill_age = "1h"' 'backfill_max_pct = 45'; do
  grep -Fq "${pat}" "${PELAGO_CONF_DIR}/wq_cache.toml" || fail "stage-add missing persisted field: ${pat}"
done
"${PELAGO}" stage-add wq_cache "${wq_cli_st}" --high-water 75 --low-water 55 >/dev/null
for pat in 'ttl = "2h"' 'min_free = "2M"' 'high_water_pct = 75' 'low_water_pct = 55' 'backfill_age = "1h"' 'backfill_max_pct = 45'; do
  grep -Fq "${pat}" "${PELAGO_CONF_DIR}/wq_cache.toml" || fail "stage-add in-place update missing field: ${pat}"
done

# Shared setup weights: 1 MiB = 1048576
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

cat <<EOF > "${PELAGO_CONF_DIR}/wq_warm.toml"
name = "wq_warm"
mount = "${wq_root}/mnt_warm"
branch_subdir = "data"
disk_mount_base = "${wq_root}/w_disks"

[[disks]]
slot = "01"
device = "t1"
state = "normal"

[[disks]]
slot = "02"
device = "t2"
state = "normal"

[storage]
replication = 1
min_free_bytes = $((5 * MB))

[colocate]
depth = 0

[rebalance]
threshold_bytes = $((10 * MB))

[staging]
min_free = "$((1 * MB))"
high_water_pct = 75
low_water_pct = 50

[[staging.paths]]
path = "${wq_wstage}"
ttl = "1h"
EOF

export PELAGO_TEST_MODE=1
export PELAGO_TEST_BRANCHES="${wq_wb1}:${wq_wb2}"
export PELAGO_TEST_NOW="${T0}"

# #3 Write new file -> syncs promptly write-through to HDD, stays warm on staging, catalog in STATE_DIR SQLite only
truncate -s $((2 * MB)) "${wq_wstage}/f1.mkv"
touch -d "@${T0}" "${wq_wstage}/f1.mkv"
PELAGO_TEST_NOW=$((T0 + 5)) "${PELAGO}" rebalance wq_warm --once >/dev/null
wq_db="${PELAGO_STATE_DIR}/vaults/wq_warm.db"
assert_exists "${wq_db}"
assert_exists "${wq_wstage}/f1.mkv"
if [[ ! -f "${wq_wb1}/f1.mkv" && ! -f "${wq_wb2}/f1.mkv" ]]; then fail "Expected write-through copy on HDD branch"; fi
db_catalog_has wq_warm "f1.mkv" "write" || fail "Expected f1.mkv in SQLite staging_catalog"
[[ -z "$(find "${wq_wstage}" -name '*.catalog' -o -name '*.db' -print -quit)" ]] || fail "Catalog/DB must never live inside volatile staging"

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
assert_not_exists "${wq_wstage}/a_old.bin"
assert_exists "${wq_wstage}/b_mid.bin"
assert_exists "${wq_wstage}/c_new.bin"

# #7 staging.min_free floor violation triggers min-free eviction
toml_set "${PELAGO_CONF_DIR}/wq_warm.toml" "staging" "high_water_pct" "95"
toml_set "${PELAGO_CONF_DIR}/wq_warm.toml" "staging" "low_water_pct" "95"
toml_set "${PELAGO_CONF_DIR}/wq_warm.toml" "staging" "min_free" "\"$((60 * MB))\""
PELAGO_TEST_NOW=$((T0 + 35)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_not_exists "${wq_wstage}/b_mid.bin"
assert_exists "${wq_wstage}/c_new.bin"
toml_set "${PELAGO_CONF_DIR}/wq_warm.toml" "staging" "high_water_pct" "75"
toml_set "${PELAGO_CONF_DIR}/wq_warm.toml" "staging" "low_water_pct" "50"
toml_set "${PELAGO_CONF_DIR}/wq_warm.toml" "staging" "min_free" "\"$((1 * MB))\""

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
# Re-sync by clearing staging_catalog so rebalance restores HDD copy
db_catalog_clear wq_warm
PELAGO_TEST_NOW=$((T0 + 20010)) "${PELAGO}" rebalance wq_warm --once >/dev/null
if [[ ! -f "${wq_wb1}/guarded.bin" && ! -f "${wq_wb2}/guarded.bin" ]]; then fail "Expected rebalance to restore HDD copy"; fi

# #10 Catalog wipe recovery + volatile staging wipe resilience
rm -f "${wq_wstage}/guarded.bin"
PELAGO_TEST_NOW=$((T0 + 20020)) "${PELAGO}" rebalance wq_warm --once >/dev/null
truncate -s $((2 * MB)) "${wq_wstage}/cat_rec.bin"
touch -d "@$((T0 + 20030))" "${wq_wstage}/cat_rec.bin"
PELAGO_TEST_NOW=$((T0 + 20035)) "${PELAGO}" rebalance wq_warm --once >/dev/null
wq_rec_log="${PELAGO_STATE_DIR}/log/wq_warm.log"
rm -f "${wq_db}"
PELAGO_TEST_NOW=$((T0 + 20040)) "${PELAGO}" rebalance wq_warm --once >/dev/null
grep -Fq "[STAGE-CATALOG] Verified existing HDD replica(s) for ${wq_wstage}:cat_rec.bin" "${wq_rec_log}" || fail "Catalog wipe recovery did not verify existing HDD replica without recopy"
# Now simulate volatile staging wipe -> HDD copy remains intact, catalog pruned
hdd_rec=""
[[ -f "${wq_wb1}/cat_rec.bin" ]] && hdd_rec="${wq_wb1}/cat_rec.bin" || hdd_rec="${wq_wb2}/cat_rec.bin"
rm -f "${wq_wstage}/cat_rec.bin"
PELAGO_TEST_NOW=$((T0 + 20045)) "${PELAGO}" rebalance wq_warm --once >/dev/null
assert_exists "${hdd_rec}"
if db_catalog_has wq_warm "cat_rec.bin"; then fail "Stale entry should be pruned from catalog after staging wipe"; fi

# #11 colocate.depth=2 unit placement + partial-unit safety (replication=2)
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

cat <<EOF > "${PELAGO_CONF_DIR}/wq_coloc.toml"
name = "wq_coloc"
mount = "${wq_root}/mnt_coloc"
branch_subdir = "tv"
disk_mount_base = "${wq_root}/c_disks"

[[disks]]
slot = "01"
device = "t1"
state = "normal"

[[disks]]
slot = "02"
device = "t2"
state = "normal"

[[disks]]
slot = "03"
device = "t3"
state = "normal"

[storage]
replication = 2
min_free_bytes = $((5 * MB))

[colocate]
depth = 2

[rebalance]
threshold_bytes = $((10 * MB))

[staging]
min_free = "$((1 * MB))"

[[staging.paths]]
path = "${wq_cstage}"
ttl = "1h"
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

cat <<EOF > "${PELAGO_POOL_DIR}/wq_pool.toml"
name = "wq_pool"
disk_mount_base = "${wq_pbase}"

[[disks]]
slot = "01"
device = "p1"
state = "normal"

[[disks]]
slot = "02"
device = "p2"
state = "normal"

[[staging]]
path = "${wq_pst}"
ttl = "24h"
high_water_pct = 75
low_water_pct = 60
min_free = "10M"
EOF

cat <<EOF > "${PELAGO_CONF_DIR}/wq_va.toml"
name = "wq_va"
pool = "wq_pool"
mount = "${wq_root}/mnt_p_va"
branch_subdir = "va"

[storage]
replication = 1
min_free_bytes = $((5 * MB))

[colocate]
depth = 0

[rebalance]
priority = 60
threshold_bytes = $((100 * MB))
EOF

cat <<EOF > "${PELAGO_CONF_DIR}/wq_vb.toml"
name = "wq_vb"
pool = "wq_pool"
mount = "${wq_root}/mnt_p_vb"
branch_subdir = "vb"

[storage]
replication = 1
min_free_bytes = $((5 * MB))

[colocate]
depth = 0

[rebalance]
priority = 40
threshold_bytes = $((10 * MB))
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
grep -Fq "[STAGE-RECLAIM] Evicted sibling (wq_vb)" "${PELAGO_STATE_DIR}/log/wq_va.log" || fail "Expected cross-vault pool staging reclaim of wq_vb"
assert_not_exists "${wq_pst}/vb/vb_old1.bin"
assert_exists "${wq_pst}/vb/vb_old2.bin"
assert_exists "${wq_pst}/va/va_new.bin"

# #13 Write-gate & preemption via real CLI: backed warm files do NOT trigger STAGE-GATE or stage-flush preemption; un-backed DO trigger preemption
printf '%s %s\n' "$((50 * MB))" "0" > "${wq_pbase}/disk01/va/.pelago-test-df"
printf '%s %s\n' "$((50 * MB))" "0" > "${wq_pbase}/disk02/va/.pelago-test-df"
PELAGO_TEST_NOW=$((T0 + 60)) "${PELAGO}" rebalance wq_va --once >/dev/null
if grep -Fq "STAGE-GATE" "${PELAGO_STATE_DIR}/log/wq_va.log"; then
  fail "Backed warm files must not trigger false STAGE-GATE"
fi
wq_preempt_clean="$(PELAGO_TEST_PREEMPT=1 PELAGO_TEST_NOW=$((T0 + 70)) "${PELAGO}" rebalance wq_vb 2>&1 || true)"
if grep -Fq "(stage-flush)" <<< "${wq_preempt_clean}"; then
  fail "Clean non-expired backed warm files triggered stage-flush preemption: ${wq_preempt_clean}"
fi
truncate -s $((1 * MB)) "${wq_pst}/va/va_unbacked.bin"
touch -d "@$((T0 + 75))" "${wq_pst}/va/va_unbacked.bin"
wq_preempt_new="$(PELAGO_TEST_PREEMPT=1 PELAGO_TEST_NOW=$((T0 + 80)) "${PELAGO}" rebalance wq_vb 2>&1 || true)"
grep -Fq "[PREEMPT] Yielding pool 'wq_pool' (preflight) to higher-priority vault 'wq_va' (stage-flush)." <<< "${wq_preempt_new}" || fail "Expected un-backed write to trigger stage-flush preemption for wq_va, got: ${wq_preempt_new}"
[[ -f "${wq_pbase}/disk01/va/va_unbacked.bin" || -f "${wq_pbase}/disk02/va/va_unbacked.bin" ]] || fail "Expected preempted wq_va pass to sync va_unbacked.bin"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk01/va/.pelago-test-df"
printf '%s %s\n' "$((500 * MB))" "0" > "${wq_pbase}/disk02/va/.pelago-test-df"
toml_set "${PELAGO_CONF_DIR}/wq_va.toml" "rebalance" "threshold_bytes" "$((10 * MB))"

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

ev_all_out="$(PELAGO_TEST_NOW=$((T0 + 1020)) "${PELAGO}" stage-evict wq_va --all 2>&1)"
grep -Fq "skipped 1" <<< "${ev_all_out}" || fail "Expected un-backed file skipped in stage-evict --all: ${ev_all_out}"
assert_not_exists "${wq_pst}/va/ev_new.bin"
assert_exists "${wq_pst}/va/ev_unbacked.bin"
rm -f "${wq_pst}/va/ev_unbacked.bin"

# #15 Option 2 mtime recency backfill (staging.warm_max_age)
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

cat <<EOF > "${PELAGO_CONF_DIR}/wq_bf.toml"
name = "wq_bf"
mount = "${wq_root}/mnt_bf"
branch_subdir = "data"
disk_mount_base = "${wq_root}/bf_disks"

[[disks]]
slot = "01"
device = "t1"
state = "normal"

[[disks]]
slot = "02"
device = "t2"
state = "normal"

[storage]
replication = 1
min_free_bytes = $((5 * MB))

[colocate]
depth = 0

[rebalance]
threshold_bytes = $((100 * MB))

[staging]
min_free = "$((1 * MB))"
high_water_pct = 80
low_water_pct = 65
warm_max_age = "3h"
backfill_max_pct = 50
backfill_max_file_size = "$((15 * MB))"
backfill_per_pass = "$((25 * MB))"

[[staging.paths]]
path = "${wq_bf_st}"
ttl = "2h"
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
db_catalog_has wq_bf "sub/recent1.mkv" "backfill" "$((10 * MB))" "$((T0 + 9700))" || fail "Missing/mismatched backfilled catalog entry for sub/recent1.mkv"

# replication=-1 vault must never backfill
toml_set "${PELAGO_CONF_DIR}/wq_bf.toml" "storage" "replication" "-1"
rm -f "${wq_bf_st}/sub/recent1.mkv" "${wq_bf_st}/recent2.mkv"
PELAGO_TEST_NOW=$((T0 + 10000)) "${PELAGO}" rebalance wq_bf --once >/dev/null
assert_not_exists "${wq_bf_st}/sub/recent1.mkv"

unset PELAGO_TEST_MODE PELAGO_TEST_AUTO_BRANCHES PELAGO_TEST_BRANCHES PELAGO_TEST_NOW PELAGO_TEST_MIRROR_FSTYPE PELAGO_TEST_MIRROR_MOUNT PELAGO_HOLD_POOL_LOCK

echo "=== 8r. 1.0.0 migration, pool reconcile priority, incremental mirror inode sync, F_SETLEASE, adversarial names & --json ==="
r8_root="${tmpdir}/r8"
mkdir -p "${r8_root}"

# 1. Legacy .conf -> .toml migration (`pelago config migrate`) + validation
mkdir -p "${r8_root}/mig_disks"/{disk01,disk02}/migmedia "${r8_root}/mig_ro"
cat > "${PELAGO_POOL_DIR}/r8_migpool.conf" <<EOF
POOL_NAME="r8_migpool"
DISK_MOUNT_BASE="${r8_root}/mig_disks"
DISK_LABEL_PREFIX="r8m-"
VAULT_DISKS=(
  "01:/dev/disk/by-id/ata-R8M1"
  "02:/dev/disk/by-id/ata-R8M2"
)
EOF
cat > "${PELAGO_CONF_DIR}/r8_migvault.conf" <<EOF
VAULT_NAME="r8_migvault"
DISK_POOL="r8_migpool"
VAULT_MOUNT="${r8_root}/mnt/mig"
BRANCH_SUBDIR="migmedia"
BALANCE_STRATEGY="equal-used-pct"
COLOCATE_DEPTH=1
COLOCATE_RULES=("albums:2")
EXTRA_RO_BRANCHES=("${r8_root}/mig_ro")
EOF

mig_dry_json="$("${PELAGO}" config migrate --all --dry-run --json)"
python3 -m json.tool <<< "${mig_dry_json}" >/dev/null || fail "Invalid JSON from config migrate --dry-run --json"
assert_exists "${PELAGO_POOL_DIR}/r8_migpool.conf"
assert_exists "${PELAGO_CONF_DIR}/r8_migvault.conf"
assert_not_exists "${PELAGO_POOL_DIR}/r8_migpool.toml"
assert_not_exists "${PELAGO_CONF_DIR}/r8_migvault.toml"

"${PELAGO}" config migrate "${PELAGO_POOL_DIR}/r8_migpool.conf" "${PELAGO_CONF_DIR}/r8_migvault.conf" >/dev/null
assert_exists "${PELAGO_POOL_DIR}/r8_migpool.toml"
assert_exists "${PELAGO_POOL_DIR}/r8_migpool.conf.bak"
assert_exists "${PELAGO_CONF_DIR}/r8_migvault.toml"
assert_exists "${PELAGO_CONF_DIR}/r8_migvault.conf.bak"
assert_not_exists "${PELAGO_POOL_DIR}/r8_migpool.conf"
assert_not_exists "${PELAGO_CONF_DIR}/r8_migvault.conf"

r8_mig_st="$("${PELAGO}" status r8_migvault)"
grep -Fq "Disk Pool  : r8_migpool" <<< "${r8_mig_st}" || fail "Migrated vault missing Disk Pool: ${r8_mig_st}"
grep -Fq "Strategy   : equal-used-pct" <<< "${r8_mig_st}" || fail "Migrated vault missing Strategy: ${r8_mig_st}"
grep -Fq "rules: albums:2" <<< "${r8_mig_st}" || fail "Migrated vault missing colocate rule albums:2: ${r8_mig_st}"
grep -Fq "Seed Paths : ${r8_root}/mig_ro" <<< "${r8_mig_st}" || fail "Migrated vault missing seed path: ${r8_mig_st}"
"${PELAGO}" status r8_migvault --json | python3 -m json.tool >/dev/null || fail "Migrated vault status --json invalid"
rm -f "${PELAGO_CONF_DIR}/r8_migvault.toml" "${PELAGO_CONF_DIR}/r8_migvault.conf.bak" \
      "${PELAGO_POOL_DIR}/r8_migpool.toml" "${PELAGO_POOL_DIR}/r8_migpool.conf.bak"

# 2 & 3 & 5. `pelago pool reconcile` priority ordering + `sync_dir_incremental` + adversarial filenames
mkdir -p "${r8_root}/disks"/{disk01,disk02}/{high,low,docs} \
         "${r8_root}/mir_strict" "${r8_root}/mir_arch"
cat > "${PELAGO_POOL_DIR}/r8_pool.toml" <<EOF
name = "r8_pool"
disk_mount_base = "${r8_root}/disks"
disk_label_prefix = "r8-"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-R81"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-R82"
state = "normal"
EOF

"${PELAGO}" init r8_high --preset general --pool r8_pool --mount "${r8_root}/mnt/r8_high" --strategy equal-used-pct --priority 80 --colocate-depth 0 --replication 2 >/dev/null
"${PELAGO}" init r8_low --preset general --pool r8_pool --mount "${r8_root}/mnt/r8_low" --strategy equal-used-pct --priority 20 --colocate-depth 0 --replication 1 >/dev/null
"${PELAGO}" init r8_sync --preset general --pool r8_pool --mount "${r8_root}/mnt/r8_sync" --strategy equal-used --priority 40 --colocate-depth 1 --replication 1 >/dev/null
for r8_spec in "r8_high:high" "r8_low:low" "r8_sync:docs"; do
  IFS=: read -r vn bs <<< "${r8_spec}"
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "" "branch_subdir" "\"${bs}\""
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "storage" "min_free_bytes" "100"
  toml_set "${PELAGO_CONF_DIR}/${vn}.toml" "rebalance" "threshold_bytes" "10"
done

for d_i in disk01 disk02; do
  printf '5000 1000\n' > "${r8_root}/disks/${d_i}/high/.pelago-test-df"
  printf '5000 1000\n' > "${r8_root}/disks/${d_i}/docs/.pelago-test-df"
done
printf '5000 3000\n' > "${r8_root}/disks/disk01/low/.pelago-test-df"
printf '5000 0\n' > "${r8_root}/disks/disk02/low/.pelago-test-df"

# High-priority under-replicated file
dd if=/dev/zero of="${r8_root}/disks/disk01/high/crit.jpg" bs=1 count=150 status=none

# Low-priority adversarial filenames (subject to rebalance + mirror)
for adv in 'Song $(id)' '`cmd`' 'O'\''Reilly & "Friends"' 'a]b'; do
  dd if=/dev/zero of="${r8_root}/disks/disk01/low/${adv}" bs=1 count=150 status=none
done

# Incremental dir sync unit (colocate depth=1) + adversarial filenames inside directory unit
mkdir -p "${r8_root}/disks/disk01/docs/album" "${r8_root}/disks/disk01/docs/tick"
printf 'keep-v1' > "${r8_root}/disks/disk01/docs/album/keep.jpg"
printf 'mod-v1' > "${r8_root}/disks/disk01/docs/album/modify.jpg"
printf 'rem-v1' > "${r8_root}/disks/disk01/docs/album/remove.jpg"
printf 'song-v1' > "${r8_root}/disks/disk01/docs/album/Song \$(id)"
printf 'oreilly-v1' > "${r8_root}/disks/disk01/docs/album/O'Reilly & \"Friends\""
printf 'tick-v1' > "${r8_root}/disks/disk01/docs/tick/\`cmd\`"
printf 'bracket-v1' > "${r8_root}/disks/disk01/docs/tick/a]b"
touch -d "@200000" \
  "${r8_root}/disks/disk01/docs/album/keep.jpg" \
  "${r8_root}/disks/disk01/docs/album/modify.jpg" \
  "${r8_root}/disks/disk01/docs/album/remove.jpg"

"${PELAGO}" mirror-add r8_sync "${r8_root}/mir_strict" --mode mirror >/dev/null
"${PELAGO}" mirror-add r8_sync "${r8_root}/mir_arch" --mode archive >/dev/null

export PELAGO_TEST_MODE=1 PELAGO_TEST_AUTO_BRANCHES=1
pool_rec_out="$(PELAGO_TEST_NOW=200050 "${PELAGO}" pool reconcile r8_pool)"
line_r8_high="$(grep -n '\[REPLICATE\].*crit\.jpg' <<< "${pool_rec_out}" | head -n1 | cut -d: -f1 || true)"
line_r8_sync="$(grep -n "Imbalance detected in 'r8_sync'" <<< "${pool_rec_out}" | head -n1 | cut -d: -f1 || true)"
line_r8_low="$(grep -n "Imbalance detected in 'r8_low'" <<< "${pool_rec_out}" | head -n1 | cut -d: -f1 || true)"
[[ -n "${line_r8_high}" && -n "${line_r8_sync}" && -n "${line_r8_low}" && "${line_r8_high}" -lt "${line_r8_sync}" && "${line_r8_sync}" -lt "${line_r8_low}" ]] || fail "Expected priority order r8_high(80)->r8_sync(40)->r8_low(20), got high=${line_r8_high:-none} sync=${line_r8_sync:-none} low=${line_r8_low:-none}, out=${pool_rec_out}"
assert_exists "${r8_root}/disks/disk02/high/crit.jpg"

# Verify all 4 adversarial filenames survived rebalance cleanly without shell interpolation
for adv in 'Song $(id)' '`cmd`' 'O'\''Reilly & "Friends"' 'a]b'; do
  if [[ ! -f "${r8_root}/disks/disk01/low/${adv}" && ! -f "${r8_root}/disks/disk02/low/${adv}" ]]; then
    fail "Missing adversarial filename '${adv}' after rebalance"
  fi
done
# Verify moved onto disk02 cleanly (disk01 was much fuller)
assert_exists "${r8_root}/disks/disk02/low/Song \$(id)"

# Verify initial mirror sync of dir units + adversarial names
for mdir in "${r8_root}/mir_strict" "${r8_root}/mir_arch"; do
  assert_exists "${mdir}/album/keep.jpg"
  assert_exists "${mdir}/album/modify.jpg"
  assert_exists "${mdir}/album/remove.jpg"
  assert_exists "${mdir}/album/Song \$(id)"
  assert_exists "${mdir}/album/O'Reilly & \"Friends\""
  assert_exists "${mdir}/tick/\`cmd\`"
  assert_exists "${mdir}/tick/a]b"
done

# Incremental mirror dir sync: capture keep.jpg inode before 2nd sync, update modify.jpg, delete remove.jpg
keep_ino_arch="$(stat -c '%i' "${r8_root}/mir_arch/album/keep.jpg")"
keep_ino_strict="$(stat -c '%i' "${r8_root}/mir_strict/album/keep.jpg")"
album_src_dir="$(find "${r8_root}/disks"/disk*/docs/album -maxdepth 0 -type d | head -n 1)"
[[ -n "${album_src_dir}" ]] || fail "Expected album source dir on pool disk"
printf 'mod-v2-updated' > "${album_src_dir}/modify.jpg"
touch -d "@200100" "${album_src_dir}/modify.jpg"
rm -f "${album_src_dir}/remove.jpg"

PELAGO_TEST_NOW=200200 "${PELAGO}" pool reconcile r8_pool --force-prune >/dev/null
[[ "$(stat -c '%i' "${r8_root}/mir_arch/album/keep.jpg")" == "${keep_ino_arch}" ]] || fail "Incremental archive sync altered keep.jpg inode"
[[ "$(stat -c '%i' "${r8_root}/mir_strict/album/keep.jpg")" == "${keep_ino_strict}" ]] || fail "Incremental mirror sync altered keep.jpg inode"
[[ "$(cat "${r8_root}/mir_arch/album/modify.jpg")" == "mod-v2-updated" ]] || fail "Archive mirror failed to update modify.jpg"
[[ "$(cat "${r8_root}/mir_strict/album/modify.jpg")" == "mod-v2-updated" ]] || fail "Strict mirror failed to update modify.jpg"
assert_not_exists "${r8_root}/mir_strict/album/remove.jpg"
assert_not_exists "${r8_root}/mir_arch/album/remove.jpg"
(( $(find "${r8_root}/mir_arch/.pelago-archive" -type f -name 'remove.jpg' | wc -l) == 1 )) || fail "Expected remove.jpg archived into .pelago-archive"
unset PELAGO_TEST_AUTO_BRANCHES

# 4. Real kernel F_SETLEASE open-writer protection during BOTH `pelago rebalance` and `pelago stage-evict`
r8_st="${r8_root}/st_nvme"
r8_sd1="${r8_root}/st_d01/stdata"
r8_sd2="${r8_root}/st_d02/stdata"
mkdir -p "${r8_st}" "${r8_sd1}" "${r8_sd2}"
printf '100000 0\n' > "${r8_st}/.pelago-test-df"
printf '500000 0\n' > "${r8_sd1}/.pelago-test-df"
printf '500000 0\n' > "${r8_sd2}/.pelago-test-df"
cat > "${PELAGO_CONF_DIR}/r8_stage.toml" <<EOF
name = "r8_stage"
mount = "${r8_root}/mnt/r8_stage"
branch_subdir = "stdata"
disk_mount_base = "${r8_root}/st_disks"

[[disks]]
slot = "01"
device = "s1"
state = "normal"

[[disks]]
slot = "02"
device = "s2"
state = "normal"

[storage]
replication = 1
min_free_bytes = 100

[colocate]
depth = 0

[rebalance]
threshold_bytes = 10

[staging]
min_free = "1K"

[[staging.paths]]
path = "${r8_st}"
ttl = "1h"
EOF

export PELAGO_TEST_BRANCHES="${r8_sd1}=RW:${r8_sd2}=RW"
# Case A: F_SETLEASE blocks flush/write-through during `pelago rebalance` while FD 3 is open for writing
lease_rebal_file="${r8_st}/lease_rebalance.bin"
exec 3>"${lease_rebal_file}"
printf 'streaming-open-writer-payload\n' >&3
touch -d "@310000" "${lease_rebal_file}"
PELAGO_TEST_NOW=310005 "${PELAGO}" rebalance r8_stage >/dev/null
assert_exists "${lease_rebal_file}"
assert_not_exists "${r8_sd1}/lease_rebalance.bin"
assert_not_exists "${r8_sd2}/lease_rebalance.bin"
exec 3>&-
# Now closed -> write-through syncs to HDD and after TTL expires it cleanly flushes/evicts
PELAGO_TEST_NOW=310010 "${PELAGO}" rebalance r8_stage >/dev/null
[[ -f "${r8_sd1}/lease_rebalance.bin" || -f "${r8_sd2}/lease_rebalance.bin" ]] || fail "Expected closed file synced to HDD"
PELAGO_TEST_NOW=315000 "${PELAGO}" rebalance r8_stage >/dev/null
assert_not_exists "${lease_rebal_file}"

# Case B: F_SETLEASE blocks eviction during `pelago stage-evict` while FD 3 is open for writing
lease_evict_file="${r8_st}/lease_evict.bin"
printf 'warm-backed-payload\n' > "${lease_evict_file}"
touch -d "@320000" "${lease_evict_file}"
PELAGO_TEST_NOW=320010 "${PELAGO}" rebalance r8_stage >/dev/null
assert_exists "${lease_evict_file}"

exec 3>>"${lease_evict_file}"
PELAGO_TEST_NOW=320020 "${PELAGO}" stage-evict r8_stage --all >/dev/null 2>&1
assert_exists "${lease_evict_file}"
exec 3>&-
PELAGO_TEST_NOW=320030 "${PELAGO}" stage-evict r8_stage --all >/dev/null
assert_not_exists "${lease_evict_file}"
[[ -f "${r8_sd1}/lease_evict.bin" || -f "${r8_sd2}/lease_evict.bin" ]] || fail "Expected evicted warm file's HDD replica intact"
unset PELAGO_TEST_BRANCHES

# 6. Structured `--json` verification across CLI status, pool status, rebalance --plan, pelago-top & pelago top
json_st="$("${PELAGO}" status r8_high --json)"
python3 -m json.tool <<< "${json_st}" >/dev/null
python3 - "${json_st}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert d["vault"] == "r8_high"
assert d["pool"] == "r8_pool"
assert d["replication"] == 2
assert d["strategy"] == "equal-used-pct"
PY

json_pst="$("${PELAGO}" pool status r8_pool --json)"
python3 -m json.tool <<< "${json_pst}" >/dev/null
python3 - "${json_pst}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert d["pool"] == "r8_pool"
assert len(d["disks"]) == 2
assert "r8_high" in d["vaults"] and "r8_low" in d["vaults"]
PY

export PELAGO_TEST_AUTO_BRANCHES=1
json_plan="$("${PELAGO}" rebalance r8_high --plan --json)"
python3 -m json.tool <<< "${json_plan}" >/dev/null
python3 - "${json_plan}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert d["vault"] == "r8_high"
assert d["priority"] == 80
assert d["effective_priority"] == 200080
assert d["strategy"] == "equal-used-pct"
PY
unset PELAGO_TEST_AUTO_BRANCHES

json_top_bin="$("${REPO_ROOT}/bin/pelago-top" --pool r8_pool --once --json)"
python3 -m json.tool <<< "${json_top_bin}" >/dev/null
python3 - "${json_top_bin}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert any(p["pool"] == "r8_pool" for p in d["pools"])
assert any(v["vault"] == "r8_high" for v in d["vaults"])
PY

json_top_sub="$("${PELAGO}" top --pool r8_pool --once --json)"
python3 -m json.tool <<< "${json_top_sub}" >/dev/null
python3 - "${json_top_sub}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert any(p["pool"] == "r8_pool" for p in d["pools"])
PY

unset PELAGO_TEST_MODE

echo "=== 8s. Pelago 1.1.0 replica consistency, 17:17:45 reproducer, 3-way fast-forward, conflicts lifecycle & scrub ==="
s8_root="${tmpdir}/s8"
s8_d1="${s8_root}/disks/disk01/images"
s8_d2="${s8_root}/disks/disk02/images"
mkdir -p "${s8_d1}" "${s8_d2}" "${s8_root}/mnt/s8_img"

cat > "${PELAGO_POOL_DIR}/s8_pool.toml" <<EOF
name = "s8_pool"
disk_mount_base = "${s8_root}/disks"
disk_label_prefix = "s8-"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-S81"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-S82"
state = "normal"
EOF

"${PELAGO}" init s8_img --preset general --pool s8_pool --mount "${s8_root}/mnt/s8_img" --colocate-depth 1 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/s8_img.toml" "" "branch_subdir" '"images"'
toml_set "${PELAGO_CONF_DIR}/s8_img.toml" "colocate" "exclude_glob" '["*.tmp"]'
toml_set "${PELAGO_CONF_DIR}/s8_img.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/s8_img.toml" "rebalance" "threshold_bytes" "10"

printf '1000000 100000\n' > "${s8_d1}/.pelago-test-df"
printf '1000000 100000\n' > "${s8_d2}/.pelago-test-df"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_AUTO_BRANCHES=1
S8_T0=1700000000

# (a) Exact 17:17:45 excluded-file collision reproducer
mkdir -p "${s8_d1}/Important" "${s8_d2}/Important/legacy" "${s8_d2}/Important/sub"
printf 'partial-d1-note\n' > "${s8_d1}/Important/note.txt"
printf 'crystal-payload-from-d2-larger\n' > "${s8_d2}/Important/unique_crystal.dat"
printf 'word-lock-temp\n' > "${s8_d2}/Important/legacy/~WRL1471.tmp"
printf 'deep-nested-from-d2\n' > "${s8_d2}/Important/sub/deep.txt"
touch -d "@$((S8_T0 + 5))" "${s8_d1}/Important/note.txt"
touch -d "@${S8_T0}" \
  "${s8_d2}/Important/unique_crystal.dat" \
  "${s8_d2}/Important/legacy/~WRL1471.tmp" \
  "${s8_d2}/Important/sub/deep.txt"

PELAGO_TEST_NOW=$((S8_T0 + 10)) "${PELAGO}" rebalance s8_img --once >/dev/null

# Zero files deleted on disk02; ~WRL1471.tmp untouched ONLY on disk02; non-excluded union-merged to BOTH disks
assert_exists "${s8_d1}/Important/note.txt"
assert_exists "${s8_d2}/Important/note.txt"
assert_exists "${s8_d1}/Important/unique_crystal.dat"
assert_exists "${s8_d2}/Important/unique_crystal.dat"
assert_exists "${s8_d1}/Important/sub/deep.txt"
assert_exists "${s8_d2}/Important/sub/deep.txt"
assert_exists "${s8_d2}/Important/legacy/~WRL1471.tmp"
assert_not_exists "${s8_d1}/Important/legacy/~WRL1471.tmp"
cmp -s "${s8_d1}/Important/note.txt" "${s8_d2}/Important/note.txt" || fail "8s(a) note.txt mismatch across replicas"
cmp -s "${s8_d1}/Important/unique_crystal.dat" "${s8_d2}/Important/unique_crystal.dat" || fail "8s(a) unique_crystal.dat mismatch across replicas"
cmp -s "${s8_d1}/Important/sub/deep.txt" "${s8_d2}/Important/sub/deep.txt" || fail "8s(a) deep.txt mismatch across replicas"
[[ "$(cat "${s8_d2}/Important/legacy/~WRL1471.tmp")" == "word-lock-temp" ]] || fail "8s(a) ~WRL1471.tmp was modified"
[[ "$(stat -c '%Y' "${s8_d2}/Important/legacy/~WRL1471.tmp")" == "${S8_T0}" ]] || fail "8s(a) ~WRL1471.tmp mtime altered"
"${PELAGO}" status s8_img --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["open_conflicts"]==0'

# (b) Split mergerfs creates + single-side edit 3-way fast-forward via replica_manifest
printf 'new-create-on-d2\n' > "${s8_d2}/Important/new_from_d2.txt"
touch -d "@$((S8_T0 + 20))" "${s8_d2}/Important/new_from_d2.txt"
printf 'note-edited-only-on-d1\n' > "${s8_d1}/Important/note.txt"
touch -d "@$((S8_T0 + 25))" "${s8_d1}/Important/note.txt"

PELAGO_TEST_NOW=$((S8_T0 + 30)) "${PELAGO}" rebalance s8_img --once >/dev/null
assert_exists "${s8_d1}/Important/new_from_d2.txt"
assert_exists "${s8_d2}/Important/new_from_d2.txt"
cmp -s "${s8_d1}/Important/new_from_d2.txt" "${s8_d2}/Important/new_from_d2.txt" || fail "8s(b) split create mismatch"
[[ "$(cat "${s8_d1}/Important/note.txt")" == "note-edited-only-on-d1" ]] || fail "8s(b) note.txt d1 unexpected"
[[ "$(cat "${s8_d2}/Important/note.txt")" == "note-edited-only-on-d1" ]] || fail "8s(b) note.txt d2 failed fast-forward"
"${PELAGO}" status s8_img --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["open_conflicts"]==0'
"${PELAGO}" conflicts list s8_img --status all --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["total"]==0'

# (c) Divergent content conflict + .pelago-conflicts/ + pelago conflicts lifecycle + status/top badges
# Exercise dismiss --delete-archive & prune on a dedicated scratch conflict to verify full .pelago-conflicts/ cleanup
mkdir -p "${s8_d1}/ScratchConf" "${s8_d2}/ScratchConf"
printf 'scratch-win\n' > "${s8_d1}/ScratchConf/c.txt"
printf 'scratch-lose\n' > "${s8_d2}/ScratchConf/c.txt"
touch -d "@$((S8_T0 + 50))" "${s8_d1}/ScratchConf/c.txt"
touch -d "@$((S8_T0 + 40))" "${s8_d2}/ScratchConf/c.txt"
PELAGO_TEST_NOW=$((S8_T0 + 55)) "${PELAGO}" rebalance s8_img --once >/dev/null
cid_dis="$("${PELAGO}" conflicts list s8_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["open_conflicts"]==1; print(d["conflicts"][0]["conflict_id"])')"
"${PELAGO}" conflicts dismiss "${cid_dis}" --delete-archive -v s8_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["dismissed_count"]==1 and d["deleted_archive_files"]==2, d'
"${PELAGO}" conflicts prune -v s8_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["pruned_count"]==1, d'
assert_not_exists "${s8_d1}/.pelago-conflicts"
assert_not_exists "${s8_d2}/.pelago-conflicts"
rm -f "${s8_d1}/ScratchConf/c.txt" "${s8_d2}/ScratchConf/c.txt"
rmdir "${s8_d1}/ScratchConf" "${s8_d2}/ScratchConf"
PELAGO_TEST_NOW=$((S8_T0 + 60)) "${PELAGO}" rebalance s8_img --once >/dev/null

# Main divergent conflict on manifested Important/note.txt
printf 'note-winner-d1\n' > "${s8_d1}/Important/note.txt"
touch -d "@$((S8_T0 + 200))" "${s8_d1}/Important/note.txt"
printf 'note-loser-d2\n' > "${s8_d2}/Important/note.txt"
touch -d "@$((S8_T0 + 100))" "${s8_d2}/Important/note.txt"

PELAGO_TEST_NOW=$((S8_T0 + 210)) "${PELAGO}" rebalance s8_img --once >/dev/null
[[ "$(cat "${s8_d1}/Important/note.txt")" == "note-winner-d1" ]] || fail "8s(c) winner missing on d1"
[[ "$(cat "${s8_d2}/Important/note.txt")" == "note-winner-d1" ]] || fail "8s(c) winner missing on d2"

st_c_json="$("${PELAGO}" status s8_img --json)"
st_c_txt="$("${PELAGO}" status s8_img)"
pst_c_json="$("${PELAGO}" pool status s8_pool --json)"
pst_c_txt="$("${PELAGO}" pool status s8_pool)"
plan_c_json="$("${PELAGO}" rebalance s8_img --plan --json)"
plan_c_txt="$("${PELAGO}" rebalance s8_img --plan)"
top_c_json="$("${REPO_ROOT}/bin/pelago-top" s8_img --once --json)"
top_c_txt="$("${REPO_ROOT}/bin/pelago-top" s8_img --once)"
python3 - "${st_c_json}" "${pst_c_json}" "${plan_c_json}" "${top_c_json}" <<'PY'
import json, sys
sj, pj, plj, tj = (json.loads(a) for a in sys.argv[1:5])
assert sj["open_conflicts"] == 1, sj
assert pj["open_conflicts"] == 1, pj
assert plj["open_conflicts"] == 1, plj
assert tj["open_conflicts"] == 1, tj
PY
grep -Fq "[CONFLICTS]" <<< "${st_c_txt}" || fail "8s(c) status missing [CONFLICTS]: ${st_c_txt}"
grep -Fq "[CONFLICTS]" <<< "${pst_c_txt}" || fail "8s(c) pool status missing [CONFLICTS]: ${pst_c_txt}"
grep -Fq "[CONFLICTS]" <<< "${plan_c_txt}" || fail "8s(c) rebalance --plan missing [CONFLICTS]: ${plan_c_txt}"
grep -Fq "[CONFLICTS]" <<< "${top_c_txt}" || fail "8s(c) pelago-top missing [CONFLICTS]: ${top_c_txt}"

clist_json="$("${PELAGO}" conflicts list s8_img --json)"
read -r s8_cid s8_arch_rel < <(python3 - "${clist_json}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert d["open_conflicts"] == 1 and d["total"] == 1, d
c = d["conflicts"][0]
assert c["canonical_rel"] == "Important/note.txt", c
assert c["winner_disk"] == "disk01" and c["loser_disk"] == "disk02", c
assert set(c["archive_disks"]) == {"disk01", "disk02"}, c
print(c["conflict_id"], c["archive_rel"])
PY
)
assert_exists "${s8_d1}/${s8_arch_rel}"
assert_exists "${s8_d2}/${s8_arch_rel}"
[[ "$(cat "${s8_d1}/${s8_arch_rel}")" == "note-loser-d2" ]] || fail "8s(c) loser archive missing on d1"
[[ "$(cat "${s8_d2}/${s8_arch_rel}")" == "note-loser-d2" ]] || fail "8s(c) loser archive missing on d2"

show_txt="$("${PELAGO}" conflicts show "${s8_cid}" -v s8_img)"
grep -Fq "Conflict ID      : ${s8_cid}" <<< "${show_txt}" || fail "8s(c) show missing conflict ID: ${show_txt}"
grep -Fq "Important/note.txt" <<< "${show_txt}" || fail "8s(c) show missing canonical path: ${show_txt}"
"${PELAGO}" conflicts show "${s8_cid}" --vault s8_img --json | python3 -m json.tool >/dev/null

restore_json="$("${PELAGO}" conflicts restore "${s8_cid}" --to-canonical -v s8_img --json)"
s8_prev_arch="$(python3 - "${restore_json}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert d["status"] == "resolved", d
assert set(d["restored_to"]) == {"disk01", "disk02"}, d
assert len(d["archived_canonical"]) == 1, d
print(d["archived_canonical"][0])
PY
)"
[[ "$(cat "${s8_d1}/Important/note.txt")" == "note-loser-d2" ]] || fail "8s(c) restored content missing on d1"
[[ "$(cat "${s8_d2}/Important/note.txt")" == "note-loser-d2" ]] || fail "8s(c) restored content missing on d2"
[[ "$(cat "${s8_d1}/${s8_prev_arch}")" == "note-winner-d1" ]] || fail "8s(c) previous canonical backup missing on d1"
[[ "$(cat "${s8_d2}/${s8_prev_arch}")" == "note-winner-d1" ]] || fail "8s(c) previous canonical backup missing on d2"

"${PELAGO}" status s8_img --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["open_conflicts"]==0'
"${REPO_ROOT}/bin/pelago-top" s8_img --once --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["open_conflicts"]==0'
"${PELAGO}" conflicts prune -v s8_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["pruned_count"]==1 and d["deleted_archive_files"]==2, d'
assert_not_exists "${s8_d1}/${s8_arch_rel}"
assert_not_exists "${s8_d2}/${s8_arch_rel}"
"${PELAGO}" conflicts list s8_img --status all --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["total"]==0'

# (d) Single-branch wipe healing vs epall prune
rm -rf "${s8_d1}/Important"
PELAGO_TEST_NOW=$((S8_T0 + 250)) "${PELAGO}" rebalance s8_img --once >/dev/null
assert_exists "${s8_d1}/Important/note.txt"
assert_exists "${s8_d1}/Important/unique_crystal.dat"
assert_exists "${s8_d1}/Important/sub/deep.txt"
assert_exists "${s8_d1}/Important/new_from_d2.txt"
assert_exists "${s8_d2}/Important/note.txt"
assert_exists "${s8_d2}/Important/unique_crystal.dat"
assert_exists "${s8_d2}/Important/sub/deep.txt"
assert_exists "${s8_d2}/Important/legacy/~WRL1471.tmp"
assert_not_exists "${s8_d1}/Important/legacy/~WRL1471.tmp"
cmp -s "${s8_d1}/Important/note.txt" "${s8_d2}/Important/note.txt" || fail "8s(d) healed note.txt mismatch"
cmp -s "${s8_d1}/Important/unique_crystal.dat" "${s8_d2}/Important/unique_crystal.dat" || fail "8s(d) healed unique_crystal.dat mismatch"
cmp -s "${s8_d1}/Important/sub/deep.txt" "${s8_d2}/Important/sub/deep.txt" || fail "8s(d) healed sub/deep.txt mismatch"

# epall delete across ALL online branches -> manifest entry pruned cleanly
rm -f "${s8_d1}/Important/new_from_d2.txt" "${s8_d2}/Important/new_from_d2.txt"
PELAGO_TEST_NOW=$((S8_T0 + 260)) "${PELAGO}" rebalance s8_img --once >/dev/null
assert_not_exists "${s8_d1}/Important/new_from_d2.txt"
assert_not_exists "${s8_d2}/Important/new_from_d2.txt"
python3 - "${PELAGO_STATE_DIR}/vaults/s8_img.db" <<'PY'
import sqlite3, sys
conn = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
row = conn.execute(
    "SELECT 1 FROM replica_manifest WHERE unit_rel=? AND file_rel=?",
    ("Important", "new_from_d2.txt"),
).fetchone()
conn.close()
assert row is None, f"Expected manifest row pruned, got {row}"
PY

# (e) Bit-rot detection & auto-healing (pelago scrub) preserving size & mtime_ns
python3 - "${s8_d1}/Important/unique_crystal.dat" <<'PY'
import os, pathlib, sys
p = pathlib.Path(sys.argv[1])
st = p.stat()
raw = bytearray(p.read_bytes())
raw[0] ^= 0x01
p.write_bytes(bytes(raw))
os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
PY
[[ "$(stat -c '%s:%Y' "${s8_d1}/Important/unique_crystal.dat")" == "$(stat -c '%s:%Y' "${s8_d2}/Important/unique_crystal.dat")" ]] || fail "8s(e) expected identical size and mtime after 1-byte flip"

scrub_det_rc=0
scrub_det_json="$("${PELAGO}" scrub s8_img --json)" || scrub_det_rc=$?
[[ "${scrub_det_rc}" -eq 2 ]] || fail "8s(e) expected scrub exit code 2 on bit-rot, got ${scrub_det_rc}: ${scrub_det_json}"
python3 - "${scrub_det_json}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert d["corrupt_count"] == 1 and d["repaired_count"] == 0, d
assert any(
    i["issue_type"] == "corrupt" and i["disk_name"] == "disk01" and i["file_rel"] == "unique_crystal.dat"
    for i in d["issues"]
), d
PY

scrub_rep_rc=0
scrub_rep_json="$("${PELAGO}" scrub s8_img --repair --json)" || scrub_rep_rc=$?
[[ "${scrub_rep_rc}" -eq 0 ]] || fail "8s(e) expected scrub --repair exit code 0, got ${scrub_rep_rc}: ${scrub_rep_json}"
python3 - "${scrub_rep_json}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert d["repaired_count"] >= 1, d
PY
cmp -s "${s8_d1}/Important/unique_crystal.dat" "${s8_d2}/Important/unique_crystal.dat" || fail "8s(e) repaired file mismatch"
"${PELAGO}" conflicts list s8_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["open_conflicts"]==1 and d["conflicts"][0]["reason"]=="scrub-corrupt", d'
"${PELAGO}" conflicts dismiss --all --delete-archive -v s8_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["dismissed_count"]==1, d'
"${PELAGO}" conflicts prune -v s8_img --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["pruned_count"]==1'

scrub_clean_rc=0
"${PELAGO}" scrub s8_img >/dev/null || scrub_clean_rc=$?
[[ "${scrub_clean_rc}" -eq 0 ]] || fail "8s(e) expected clean scrub exit code 0, got ${scrub_clean_rc}"

unset PELAGO_TEST_MODE PELAGO_TEST_AUTO_BRANCHES

echo "=== 8t. Pelago 1.2.0 dir_cache rolling walk, auto-integrity baselining/verification, DB corruption isolation & pelago db repair ==="
s8t_root="${tmpdir}/s8t"
s8t_d1_img="${s8t_root}/disks/disk01/images"
s8t_d2_img="${s8t_root}/disks/disk02/images"
s8t_d1_med="${s8t_root}/disks/disk01/media"
s8t_d2_med="${s8t_root}/disks/disk02/media"
s8t_d1_plt="${s8t_root}/disks/disk01/plots"
s8t_d2_plt="${s8t_root}/disks/disk02/plots"
s8t_nvme_med="${s8t_root}/nvme_media"
mkdir -p \
  "${s8t_d1_img}" "${s8t_d2_img}" \
  "${s8t_d1_med}" "${s8t_d2_med}" \
  "${s8t_d1_plt}" "${s8t_d2_plt}" \
  "${s8t_nvme_med}" \
  "${s8t_root}/mnt/s8t_img" "${s8t_root}/mnt/s8t_media" "${s8t_root}/mnt/s8t_plots"

cat > "${PELAGO_POOL_DIR}/s8t_pool.toml" <<EOF
name = "s8t_pool"
disk_mount_base = "${s8t_root}/disks"
disk_label_prefix = "s8t-"
ext4_mkfs_args = ["-m", "0"]

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-S8T1"
state = "normal"

[[disks]]
slot = "02"
device = "/dev/disk/by-id/ata-S8T2"
state = "normal"
EOF

printf '1000000 100000\n' > "${s8t_root}/disks/disk01/.pelago-test-df"
printf '1000000 100000\n' > "${s8t_root}/disks/disk02/.pelago-test-df"
printf '500000 0\n' > "${s8t_nvme_med}/.pelago-test-df"

"${PELAGO}" init s8t_img --preset general --pool s8t_pool --mount "${s8t_root}/mnt/s8t_img" --colocate-depth 1 --replication 2 >/dev/null
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "" "branch_subdir" '"images"'
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "rebalance" "threshold_bytes" "10"
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "integrity" "enabled" '"auto"'
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "integrity" "verify_deadline" '"100s"'
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "integrity" "full_scan_interval" '"120s"'
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "integrity" "budget_seconds" "30"
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "integrity" "budget_bytes" '"0"'
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "integrity" "auto_repair" "true"

"${PELAGO}" init s8t_media --preset general --pool s8t_pool --mount "${s8t_root}/mnt/s8t_media" --colocate-depth 1 --replication 1 >/dev/null
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "" "branch_subdir" '"media"'
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "rebalance" "threshold_bytes" "10"
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "enabled" '"true"'
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "verify_deadline" '"100s"'
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "full_scan_interval" '"120s"'
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "budget_seconds" "30"
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "budget_bytes" '"0"'
"${PELAGO}" stage-add s8t_media "${s8t_nvme_med}" --ttl 0s >/dev/null
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "staging" "sync_delay" '"0s"'

"${PELAGO}" init s8t_plots --preset chia-plots --pool s8t_pool --mount "${s8t_root}/mnt/s8t_plots" >/dev/null
toml_set "${PELAGO_CONF_DIR}/s8t_plots.toml" "" "branch_subdir" '"plots"'
toml_set "${PELAGO_CONF_DIR}/s8t_plots.toml" "storage" "min_free_bytes" "100"
toml_set "${PELAGO_CONF_DIR}/s8t_plots.toml" "rebalance" "threshold_bytes" "10"

export PELAGO_TEST_MODE=1
export PELAGO_TEST_AUTO_BRANCHES=1
S8T_T0=1700000000

# 8t(a): dir_cache population, stability on unchanged pass, dir creation/mtime updates,
# rolling full-walk catching in-place byte write without parent dir mtime bump, and --full-scan
mkdir -p "${s8t_d1_img}/UnitA" "${s8t_d1_img}/UnitB" "${s8t_d1_med}/MedUnit" "${s8t_nvme_med}/MedStaged"
python3 - "${s8t_d1_img}/UnitA/alpha.bin" "${s8t_d1_img}/UnitB/beta.bin" "${s8t_d1_med}/MedUnit/m_direct.bin" "${s8t_nvme_med}/MedStaged/m_staged.bin" "${s8t_d1_plt}/plot01.plot" "${S8T_T0}" <<'PY'
import os, pathlib, sys
paths = sys.argv[1:6]
ts = int(sys.argv[6])
payloads = [
    b"ALPHA-" + b"A" * 58,
    b"BETA--" + b"B" * 58,
    b"MDIR--" + b"M" * 58,
    b"MSTG--" + b"S" * 122,
    b"PLOT--" + b"P" * 58,
]
for raw_p, data in zip(paths, payloads):
    p = pathlib.Path(raw_p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(data)
    os.utime(p, (ts, ts))
PY

PELAGO_TEST_NOW="${S8T_T0}" "${PELAGO}" pool reconcile s8t_pool >/dev/null
# Second pass converges dir_cache for newly replicated/flushed copies on disk02
PELAGO_TEST_NOW="$((S8T_T0 + 1))" "${PELAGO}" pool reconcile s8t_pool >/dev/null

dc_before="$(python3 - "${PELAGO_STATE_DIR}/vaults/s8t_img.db" "${PELAGO_STATE_DIR}/vaults/s8t_media.db" "${s8t_d1_img}" "${s8t_d2_img}" <<'PY'
import json, sqlite3, sys
img_db, med_db, d1_img, d2_img = sys.argv[1:5]
def dump(db_path):
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT branch_path, unit_rel, dir_rel, mtime_ns, ctime_ns, file_count, total_bytes, max_mtime_ns, last_full_scan_at "
        "FROM dir_cache ORDER BY branch_path, unit_rel, dir_rel;"
    ).fetchall()
    conn.close()
    return [list(r) for r in rows]
img_rows = dump(img_db)
med_rows = dump(med_db)
assert len(img_rows) == 4, img_rows
assert {(r[0], r[1]) for r in img_rows} == {
    (d1_img, "UnitA"), (d1_img, "UnitB"), (d2_img, "UnitA"), (d2_img, "UnitB")
}, img_rows
assert len(med_rows) >= 2 and {"MedUnit", "MedStaged"}.issubset({r[1] for r in med_rows}), med_rows
print(json.dumps({"img": img_rows, "med": med_rows}))
PY
)"

# Unchanged pass keeps dir_cache timestamps identical
PELAGO_TEST_NOW="$((S8T_T0 + 10))" "${PELAGO}" pool reconcile s8t_pool >/dev/null
python3 - "${dc_before}" "${PELAGO_STATE_DIR}/vaults/s8t_img.db" "${PELAGO_STATE_DIR}/vaults/s8t_media.db" <<'PY'
import json, sqlite3, sys
expected = json.loads(sys.argv[1])
def dump(db_path):
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    rows = conn.execute(
        "SELECT branch_path, unit_rel, dir_rel, mtime_ns, ctime_ns, file_count, total_bytes, max_mtime_ns, last_full_scan_at "
        "FROM dir_cache ORDER BY branch_path, unit_rel, dir_rel;"
    ).fetchall()
    conn.close()
    return [list(r) for r in rows]
assert dump(sys.argv[2]) == expected["img"], "8t(a) s8t_img dir_cache mutated on unchanged pass"
assert dump(sys.argv[3]) == expected["med"], "8t(a) s8t_media dir_cache mutated on unchanged pass"
PY

# Directory creation (UnitC) + directory mtime change (UnitA/added_in_a.bin) updates cleanly while untouched UnitB stays stable
mkdir -p "${s8t_d1_img}/UnitC"
printf 'added-in-a-payload\n' > "${s8t_d1_img}/UnitA/added_in_a.bin"
printf 'GAMMA-' > "${s8t_d1_img}/UnitC/gamma.bin"
python3 - "${s8t_d1_img}/UnitC/gamma.bin" "${s8t_d1_img}/UnitA/added_in_a.bin" "$((S8T_T0 + 20))" <<'PY'
import os, pathlib, sys
p_c, p_a = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
ts = int(sys.argv[3])
p_c.write_bytes(b"GAMMA-" + b"G" * 58)
os.utime(p_c, (ts, ts))
os.utime(p_a, (ts, ts))
PY
PELAGO_TEST_NOW="$((S8T_T0 + 20))" "${PELAGO}" rebalance s8t_img --once >/dev/null
PELAGO_TEST_NOW="$((S8T_T0 + 21))" "${PELAGO}" rebalance s8t_img --once >/dev/null
cmp -s "${s8t_d1_img}/UnitA/added_in_a.bin" "${s8t_d2_img}/UnitA/added_in_a.bin" || fail "8t(a) UnitA/added_in_a.bin not replicated"
cmp -s "${s8t_d1_img}/UnitC/gamma.bin" "${s8t_d2_img}/UnitC/gamma.bin" || fail "8t(a) UnitC/gamma.bin not replicated"
python3 - "${PELAGO_STATE_DIR}/vaults/s8t_img.db" "${s8t_d1_img}" "${S8T_T0}" <<'PY'
import sqlite3, sys
db_path, d1_img, t0 = sys.argv[1], sys.argv[2], int(sys.argv[3])
conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
rows = {
    (r[0], r[1]): (r[2], r[3])
    for r in conn.execute(
        "SELECT branch_path, unit_rel, file_count, last_full_scan_at FROM dir_cache WHERE dir_rel='';"
    ).fetchall()
}
conn.close()
assert rows[(d1_img, "UnitA")] == (2, float(t0 + 20)), rows
assert rows[(d1_img, "UnitC")] == (1, float(t0 + 20)), rows
assert rows[(d1_img, "UnitB")] == (1, float(t0)), rows
PY

# In-place byte write on UnitB/beta.bin (same size, parent dir mtime_ns & ctime_ns UNCHANGED!)
unit_b_dir_stat="$(python3 - "${s8t_d1_img}/UnitB" <<'PY'
import os, sys
st = os.lstat(sys.argv[1])
print(f"{st.st_mtime_ns}:{st.st_ctime_ns}")
PY
)"
python3 - "${s8t_d1_img}/UnitB/beta.bin" "$((S8T_T0 + 30))" <<'PY'
import os, sys
p, ts = sys.argv[1], int(sys.argv[2])
with open(p, "r+b") as fh:
    fh.seek(0)
    fh.write(b"BETA2-" + b"X" * 58)
os.utime(p, (ts, ts))
PY
unit_b_dir_stat_after="$(python3 - "${s8t_d1_img}/UnitB" <<'PY'
import os, sys
st = os.lstat(sys.argv[1])
print(f"{st.st_mtime_ns}:{st.st_ctime_ns}")
PY
)"
[[ "${unit_b_dir_stat}" == "${unit_b_dir_stat_after}" ]] || fail "8t(a) expected UnitB dir mtime/ctime unchanged after in-place write"

# Before full_scan_interval elapses, dir_cache skips UnitB
PELAGO_TEST_NOW="$((S8T_T0 + 35))" "${PELAGO}" rebalance s8t_img --once >/dev/null
if cmp -s "${s8t_d1_img}/UnitB/beta.bin" "${s8t_d2_img}/UnitB/beta.bin"; then
  fail "8t(a) expected in-place edit on UnitB to be skipped before full_scan_interval"
fi

# After full_scan_interval (120s) elapses, rolling sweep catches UnitB and replicates edited beta.bin
PELAGO_TEST_NOW="$((S8T_T0 + 130))" "${PELAGO}" rebalance s8t_img --once >/dev/null
cmp -s "${s8t_d1_img}/UnitB/beta.bin" "${s8t_d2_img}/UnitB/beta.bin" || fail "8t(a) rolling sweep failed to catch in-place edit on UnitB"
python3 - "${PELAGO_STATE_DIR}/vaults/s8t_img.db" "${s8t_d1_img}" "$((S8T_T0 + 130))" <<'PY'
import sqlite3, sys
conn = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
ts = conn.execute(
    "SELECT last_full_scan_at FROM dir_cache WHERE branch_path=? AND unit_rel='UnitB' AND dir_rel='';",
    (sys.argv[2],),
).fetchone()[0]
conn.close()
assert ts == float(sys.argv[3]), ts
PY

# Verify `pelago pool reconcile ... --full-scan` and `pelago rebalance ... --full-scan` refresh dir_cache immediately
PELAGO_TEST_NOW="$((S8T_T0 + 131))" "${PELAGO}" pool reconcile s8t_pool --full-scan >/dev/null
python3 - "${PELAGO_STATE_DIR}/vaults/s8t_img.db" "${PELAGO_STATE_DIR}/vaults/s8t_media.db" "$((S8T_T0 + 131))" <<'PY'
import sqlite3, sys
exp = float(sys.argv[3])
for p in sys.argv[1:3]:
    conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    vals = {r[0] for r in conn.execute("SELECT last_full_scan_at FROM dir_cache;").fetchall()}
    conn.close()
    assert vals == {exp}, (p, vals, exp)
PY

python3 - "${s8t_d1_img}/UnitC/gamma.bin" "$((S8T_T0 + 135))" <<'PY'
import os, sys
p, ts = sys.argv[1], int(sys.argv[2])
with open(p, "r+b") as fh:
    fh.seek(0)
    fh.write(b"GAMM2-" + b"Y" * 58)
os.utime(p, (ts, ts))
PY
PELAGO_TEST_NOW="$((S8T_T0 + 135))" "${PELAGO}" rebalance s8t_img --once >/dev/null
if cmp -s "${s8t_d1_img}/UnitC/gamma.bin" "${s8t_d2_img}/UnitC/gamma.bin"; then
  fail "8t(a) expected UnitC in-place edit skipped without --full-scan 4s after refresh"
fi
PELAGO_TEST_NOW="$((S8T_T0 + 136))" "${PELAGO}" rebalance s8t_img --once --full-scan >/dev/null
cmp -s "${s8t_d1_img}/UnitC/gamma.bin" "${s8t_d2_img}/UnitC/gamma.bin" || fail "8t(a) rebalance --full-scan failed to sync UnitC in-place edit"

med_dir_file="$(find "${s8t_root}/disks"/disk*/media/MedUnit/m_direct.bin -maxdepth 0 -type f | head -n1)"
python3 - "${med_dir_file}" "$((S8T_T0 + 138))" <<'PY'
import os, sys
p, ts = sys.argv[1], int(sys.argv[2])
with open(p, "r+b") as fh:
    fh.seek(0)
    fh.write(b"MDIR2-" + b"D" * 58)
os.utime(p, (ts, ts))
PY
PELAGO_TEST_NOW="$((S8T_T0 + 138))" "${PELAGO}" pool reconcile s8t_pool --full-scan >/dev/null
python3 - "${PELAGO_STATE_DIR}/vaults/s8t_img.db" "${PELAGO_STATE_DIR}/vaults/s8t_media.db" "$((S8T_T0 + 138))" <<'PY'
import sqlite3, sys
exp = float(sys.argv[3])
for p in sys.argv[1:3]:
    conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
    vals = {r[0] for r in conn.execute("SELECT last_full_scan_at FROM dir_cache;").fetchall()}
    conn.close()
    assert vals == {exp}, (p, vals, exp)
PY

# Restore normal 24h full_scan_interval for remaining integrity tests
toml_set "${PELAGO_CONF_DIR}/s8t_img.toml" "integrity" "full_scan_interval" '"24h"'
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "full_scan_interval" '"24h"'

# 8t(b): Orthogonal auto-baselining (inline staging/rebalance copy + background _run_integrity_pass) & chia-plots exclusion
mkdir -p "${s8t_d1_img}/PreMatched" "${s8t_d2_img}/PreMatched" "${s8t_nvme_med}/MedStaged2" "${s8t_d1_med}/MedDirect2"
python3 - "${s8t_d1_img}/PreMatched/pm.bin" "${s8t_d2_img}/PreMatched/pm.bin" "${s8t_nvme_med}/MedStaged2/ms2.bin" "${s8t_d1_med}/MedDirect2/md2.bin" "$((S8T_T0 + 150))" <<'PY'
import os, pathlib, sys
p1, p2, ps2, pd2 = (pathlib.Path(x) for x in sys.argv[1:5])
ts = int(sys.argv[5])
for p, data in ((p1, b"PMATCH" * 16), (p2, b"PMATCH" * 16), (ps2, b"STG2--" * 20), (pd2, b"DIR2--" * 16)):
    p.write_bytes(data)
    os.utime(p, (ts, ts))
PY
PELAGO_TEST_NOW="$((S8T_T0 + 155))" "${PELAGO}" pool reconcile s8t_pool >/dev/null
assert_not_exists "${s8t_nvme_med}/MedStaged2/ms2.bin"

python3 - "${PELAGO_STATE_DIR}/vaults/s8t_img.db" "${PELAGO_STATE_DIR}/vaults/s8t_media.db" "${PELAGO_STATE_DIR}/vaults/s8t_plots.db" "${s8t_d1_img}" "${s8t_root}/disks" <<'PY'
import hashlib, pathlib, sqlite3, sys
img_db, med_db, plt_db, d1_img, disks_dir = sys.argv[1:6]

def b2(path):
    return hashlib.blake2b(pathlib.Path(path).read_bytes()).hexdigest()

c_img = sqlite3.connect(f"file:{img_db}?mode=ro", uri=True)
img_rows = {
    (r[0], r[1]): (r[2], r[3])
    for r in c_img.execute("SELECT unit_rel, file_rel, blake2b, verified_at FROM replica_manifest;").fetchall()
}
c_img.close()
for u_rel, f_rel in [("UnitA", "alpha.bin"), ("UnitA", "added_in_a.bin"), ("UnitB", "beta.bin"), ("UnitC", "gamma.bin"), ("PreMatched", "pm.bin")]:
    digest, ver = img_rows[(u_rel, f_rel)]
    assert len(digest) == 128 and ver > 0.0, (u_rel, f_rel, digest, ver)
    assert digest == b2(pathlib.Path(d1_img) / u_rel / f_rel), (u_rel, f_rel)

c_med = sqlite3.connect(f"file:{med_db}?mode=ro", uri=True)
med_rows = {
    (r[0], r[1]): (r[2], r[3], r[4])
    for r in c_med.execute("SELECT unit_rel, file_rel, blake2b, verified_at, disks_csv FROM replica_manifest;").fetchall()
}
c_med.close()
for u_rel, f_rel in [("MedUnit", "m_direct.bin"), ("MedStaged", "m_staged.bin"), ("MedStaged2", "ms2.bin"), ("MedDirect2", "md2.bin")]:
    digest, ver, dcsv = med_rows[(u_rel, f_rel)]
    disk = dcsv.split(",")[0]
    assert len(digest) == 128 and ver > 0.0, (u_rel, f_rel, digest, ver)
    assert digest == b2(pathlib.Path(disks_dir) / disk / "media" / u_rel / f_rel), (u_rel, f_rel)

c_plt = sqlite3.connect(f"file:{plt_db}?mode=ro", uri=True)
plt_mf = c_plt.execute("SELECT COUNT(*) FROM replica_manifest;").fetchone()[0]
plt_dc = c_plt.execute("SELECT COUNT(*) FROM dir_cache;").fetchone()[0]
c_plt.close()
assert plt_mf == 0 and plt_dc == 0, (plt_mf, plt_dc)
PY

"${PELAGO}" db status s8t_plots --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["status"]=="ok" and not d["integrity_active"] and d["integrity"] is None and d["manifest_rows"]==0 and d["dir_cache_rows"]==0, d'

# 8t(c): Deadline verification, discard-corrupt auto-heal, single-copy edit vs bit-rot & [INTEGRITY-BUDGET]/[INTEGRITY-OVERDUE]
python3 - "${s8t_d1_img}/UnitA/alpha.bin" <<'PY'
import os, pathlib, sys
p = pathlib.Path(sys.argv[1])
st = p.stat()
raw = bytearray(p.read_bytes())
raw[0] ^= 0x01
p.write_bytes(bytes(raw))
os.utime(p, ns=(st.st_atime_ns, st.st_mtime_ns))
PY
if cmp -s "${s8t_d1_img}/UnitA/alpha.bin" "${s8t_d2_img}/UnitA/alpha.bin"; then
  fail "8t(c) expected 1-byte corruption on disk01 UnitA/alpha.bin"
fi

# Advance past verify_deadline=100s -> pool reconcile auto-heals from clean disk02, 0 files in .pelago-conflicts/
PELAGO_TEST_NOW="$((S8T_T0 + 350))" "${PELAGO}" pool reconcile s8t_pool >/dev/null
cmp -s "${s8t_d1_img}/UnitA/alpha.bin" "${s8t_d2_img}/UnitA/alpha.bin" || fail "8t(c) auto-heal failed on UnitA/alpha.bin"
assert_not_exists "${s8t_d1_img}/.pelago-conflicts"
assert_not_exists "${s8t_d2_img}/.pelago-conflicts"

s8t_cid="$("${PELAGO}" conflicts list s8t_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["open_conflicts"]==1; c=d["conflicts"][0]; assert c["reason"]=="scrub-corrupt" and c["archive_rel"]=="" and c["archive_disks"]==[] and c["loser_disk"]=="disk01" and c["winner_disk"]=="disk02", c; print(c["conflict_id"])')"

s8t_st_txt="$("${PELAGO}" status s8t_img)"
grep -Fq "[CONFLICTS]" <<< "${s8t_st_txt}" || fail "8t(c) pelago status missing [CONFLICTS]: ${s8t_st_txt}"
"${PELAGO}" status s8t_img --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["open_conflicts"]==1'
"${PELAGO_TOP}" s8t_img --once --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["open_conflicts"]==1'

restore_err_rc=0
restore_err_msg="$("${PELAGO}" conflicts restore "${s8t_cid}" -v s8t_img --to-canonical 2>&1)" || restore_err_rc=$?
[[ "${restore_err_rc}" -ne 0 ]] || fail "8t(c) expected conflicts restore to fail when archive_rel is empty"
grep -Fq "no archived payload" <<< "${restore_err_msg}" || fail "8t(c) unexpected restore error message: ${restore_err_msg}"

"${PELAGO}" conflicts dismiss --all --delete-archive -v s8t_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["dismissed_count"]==1 and d["deleted_archive_files"]==0, d'
"${PELAGO}" conflicts prune -v s8t_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["pruned_count"]==1 and d["deleted_archive_files"]==0, d'
"${PELAGO}" conflicts list s8t_img --status all --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["total"]==0'

# replication=1: legitimate edit (size & mtime_ns changed) silently re-baselines with 0 alerts;
# 1-byte bit-rot preserving size & mtime_ns keeps file intact and records open scrub-corrupt alert
med_dir_file="$(find "${s8t_root}/disks"/disk*/media/MedUnit/m_direct.bin -maxdepth 0 -type f | head -n1)"
med_stg_file="$(find "${s8t_root}/disks"/disk*/media/MedStaged/m_staged.bin -maxdepth 0 -type f | head -n1)"
python3 - "${med_dir_file}" "${med_stg_file}" "$((S8T_T0 + 460))" <<'PY'
import os, pathlib, sys
p_edit, p_rot = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
ts_edit = int(sys.argv[3])
p_edit.write_bytes(b"LEGIT-EDITED-PAYLOAD-" * 4)
os.utime(p_edit, (ts_edit, ts_edit))

st = p_rot.stat()
raw = bytearray(p_rot.read_bytes())
raw[0] ^= 0x01
p_rot.write_bytes(bytes(raw))
os.utime(p_rot, ns=(st.st_atime_ns, st.st_mtime_ns))
PY
rot_expected_b2="$(python3 -c 'import hashlib,pathlib,sys; print(hashlib.blake2b(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "${med_stg_file}")"
edit_expected_b2="$(python3 -c 'import hashlib,pathlib,sys; print(hashlib.blake2b(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "${med_dir_file}")"

PELAGO_TEST_NOW="$((S8T_T0 + 470))" "${PELAGO}" rebalance s8t_media --once >/dev/null
rot_actual_b2="$(python3 -c 'import hashlib,pathlib,sys; print(hashlib.blake2b(pathlib.Path(sys.argv[1]).read_bytes()).hexdigest())' "${med_stg_file}")"
[[ "${rot_actual_b2}" == "${rot_expected_b2}" ]] || fail "8t(c) expected single-copy bit-rot file to remain untouched on disk"
python3 - "${PELAGO_STATE_DIR}/vaults/s8t_media.db" "${edit_expected_b2}" <<'PY'
import sqlite3, sys
conn = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
row = conn.execute("SELECT blake2b, size_bytes FROM replica_manifest WHERE unit_rel='MedUnit' AND file_rel='m_direct.bin';").fetchone()
conn.close()
assert row == (sys.argv[2], 84), row
PY
"${PELAGO}" conflicts list s8t_media --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["open_conflicts"]==1 and d["conflicts"][0]["reason"]=="scrub-corrupt" and d["conflicts"][0]["unit_rel"]=="MedStaged" and d["conflicts"][0]["archive_rel"]=="", d'
"${PELAGO}" conflicts dismiss --all --delete-archive -v s8t_media --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["dismissed_count"]==1'
"${PELAGO}" conflicts prune -v s8t_media --json | python3 -c 'import json,sys; assert json.load(sys.stdin)["pruned_count"]==1'

# Cleanly restore MedStaged/m_staged.bin with updated mtime so s8t_media is clean
python3 - "${med_stg_file}" "$((S8T_T0 + 480))" <<'PY'
import os, pathlib, sys
p, ts = pathlib.Path(sys.argv[1]), int(sys.argv[2])
p.write_bytes(b"MSTG--" + b"S" * 122)
os.utime(p, (ts, ts))
PY
PELAGO_TEST_NOW="$((S8T_T0 + 480))" "${PELAGO}" rebalance s8t_media --once --full-scan >/dev/null

# Trigger [INTEGRITY-OVERDUE] & [INTEGRITY-BUDGET] via tight budget_bytes + 3 deficit passes over aged verify_deadline
for b_i in 01 02 03 04 05; do
  mkdir -p "${s8t_d1_med}/Bud${b_i}"
  python3 - "${s8t_d1_med}/Bud${b_i}/b${b_i}.bin" "${b_i}" "$((S8T_T0 + 500))" <<'PY'
import os, pathlib, sys
p, tag, ts = pathlib.Path(sys.argv[1]), sys.argv[2].encode(), int(sys.argv[3])
p.write_bytes((b"BUD" + tag + b"-") * 171)  # 1026 bytes (> 500B budget)
os.utime(p, (ts, ts))
PY
done
PELAGO_TEST_NOW="$((S8T_T0 + 500))" "${PELAGO}" rebalance s8t_media --once --full-scan >/dev/null

toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "verify_deadline" '"60s"'
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "budget_bytes" '"500"'
for step in 570 571 572; do
  PELAGO_TEST_NOW="$((S8T_T0 + step))" "${PELAGO}" rebalance s8t_media --once >/dev/null
done

st_ig_txt="$(PELAGO_TEST_NOW="$((S8T_T0 + 573))" "${PELAGO}" status s8t_media)"
st_ig_json="$(PELAGO_TEST_NOW="$((S8T_T0 + 573))" "${PELAGO}" status s8t_media --json)"
pst_ig_txt="$(PELAGO_TEST_NOW="$((S8T_T0 + 573))" "${PELAGO}" pool status s8t_pool)"
pst_ig_json="$(PELAGO_TEST_NOW="$((S8T_T0 + 573))" "${PELAGO}" pool status s8t_pool --json)"
top_ig_txt="$(PELAGO_TEST_NOW="$((S8T_T0 + 573))" PELAGO_TOP_ROWS=60 PELAGO_TOP_COLS=160 "${PELAGO_TOP}" --pool s8t_pool --once)"
top_ig_json="$(PELAGO_TEST_NOW="$((S8T_T0 + 573))" "${PELAGO_TOP}" --pool s8t_pool --once --json)"

grep -Fq "[INTEGRITY-OVERDUE]" <<< "${st_ig_txt}" || fail "8t(c) status missing [INTEGRITY-OVERDUE]: ${st_ig_txt}"
grep -Fq "[INTEGRITY-BUDGET]" <<< "${st_ig_txt}" || fail "8t(c) status missing [INTEGRITY-BUDGET]: ${st_ig_txt}"
grep -Fq "[INTEGRITY-OVERDUE]" <<< "${pst_ig_txt}" || fail "8t(c) pool status missing [INTEGRITY-OVERDUE]: ${pst_ig_txt}"
grep -Fq "[INTEGRITY-BUDGET]" <<< "${pst_ig_txt}" || fail "8t(c) pool status missing [INTEGRITY-BUDGET]: ${pst_ig_txt}"
grep -Fq "[INTEGRITY-OVERDUE]" <<< "${top_ig_txt}" || fail "8t(c) pelago-top missing [INTEGRITY-OVERDUE]: ${top_ig_txt}"
grep -Fq "[INTEGRITY-BUDGET]" <<< "${top_ig_txt}" || fail "8t(c) pelago-top missing [INTEGRITY-BUDGET]: ${top_ig_txt}"

python3 - "${st_ig_json}" "${pst_ig_json}" "${top_ig_json}" <<'PY'
import json, sys
sj, pj, tj = (json.loads(a) for a in sys.argv[1:4])
assert sj["integrity_summary"]["overdue_files"] >= 1, sj
assert sj["integrity_summary"]["budget_deficit"] is True, sj
assert sj["integrity_summary"]["budget_deficit_streak"] >= 3, sj
assert pj["integrity_summary"]["overdue_files"] >= 1, pj
assert pj["integrity_summary"]["budget_deficit"] is True, pj
assert tj["integrity_overdue_files"] >= 1, tj
assert tj["integrity_budget_deficit"] is True, tj
assert tj["pools"][0]["integrity_overdue_files"] >= 1, tj
assert tj["pools"][0]["integrity_budget_deficit"] is True, tj
PY

# Restore budget_bytes=0 and clear overdue/deficit cleanly across s8t_pool
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "budget_bytes" '"0"'
toml_set "${PELAGO_CONF_DIR}/s8t_media.toml" "integrity" "verify_deadline" '"100s"'
PELAGO_TEST_NOW="$((S8T_T0 + 574))" "${PELAGO}" pool reconcile s8t_pool >/dev/null
PELAGO_TEST_NOW="$((S8T_T0 + 574))" "${PELAGO_TOP}" --pool s8t_pool --once --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["integrity_overdue_files"]==0 and d["integrity_budget_deficit"] is False, d'

# 8t(d): Per-vault DB corruption isolation & pelago db status|repair
mkdir -p "${s8t_d1_img}/IsolatedImg" "${s8t_nvme_med}/IsoMed"
python3 - "${s8t_d1_img}/IsolatedImg/skip_me.bin" "${s8t_nvme_med}/IsoMed/flushed_ok.bin" "$((S8T_T0 + 600))" <<'PY'
import os, pathlib, sys
p1, p2, ts = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), int(sys.argv[3])
p1.write_bytes(b"ISOLATE-IMG-" * 10)
p2.write_bytes(b"ISOLATE-MED-" * 20)
os.utime(p1, (ts, ts))
os.utime(p2, (ts, ts))
PY

python3 - "${PELAGO_STATE_DIR}/vaults/s8t_img.db" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1])
raw = bytearray(p.read_bytes())
for i in range(min(128, len(raw))):
    raw[i] = 0xFF
p.write_bytes(bytes(raw))
PY

db_iso_rc=0
db_iso_err="$(PELAGO_TEST_NOW="$((S8T_T0 + 605))" "${PELAGO}" pool reconcile s8t_pool 2>&1 >/dev/null)" || db_iso_rc=$?
[[ "${db_iso_rc}" -eq 1 ]] || fail "8t(d) expected pool reconcile exit code 1 with corrupt s8t_img.db, got ${db_iso_rc}"
grep -Fq "[DB-ERROR]" <<< "${db_iso_err}" || fail "8t(d) pool reconcile stderr missing [DB-ERROR]: ${db_iso_err}"
grep -Fq "pelago db repair s8t_img" <<< "${db_iso_err}" || fail "8t(d) pool reconcile stderr missing repair hint: ${db_iso_err}"
assert_not_exists "${s8t_d2_img}/IsolatedImg/skip_me.bin"
assert_not_exists "${s8t_nvme_med}/IsoMed/flushed_ok.bin"
iso_med_dst="$(find "${s8t_root}/disks"/disk*/media/IsoMed/flushed_ok.bin -maxdepth 0 -type f | head -n1 || true)"
[[ -n "${iso_med_dst}" ]] || fail "8t(d) sibling s8t_media failed to flush IsoMed/flushed_ok.bin while s8t_img.db was corrupt"

db_all_rc=0
db_all_json="$("${PELAGO}" db status --all --json)" || db_all_rc=$?
[[ "${db_all_rc}" -eq 1 ]] || fail "8t(d) expected db status --all exit code 1 on corrupt DB, got ${db_all_rc}"
python3 - "${db_all_json}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert "s8t_img" in d["corrupt_vaults"], d
by_v = {r["vault"]: r for r in d["vaults"]}
assert by_v["s8t_img"]["status"] == "corrupt" and "DB-ERROR" in by_v["s8t_img"]["alerts"], by_v["s8t_img"]
assert by_v["s8t_media"]["status"] == "ok" and by_v["s8t_media"]["manifest_rows"] > 0, by_v["s8t_media"]
assert by_v["s8t_plots"]["status"] == "ok" and by_v["s8t_plots"]["manifest_rows"] == 0 and by_v["s8t_plots"]["dir_cache_rows"] == 0, by_v["s8t_plots"]
PY

db_img_rc=0
db_img_txt="$("${PELAGO}" db status s8t_img)" || db_img_rc=$?
[[ "${db_img_rc}" -eq 1 ]] || fail "8t(d) expected db status s8t_img exit code 1 on corrupt DB, got ${db_img_rc}"
grep -Fq "[DB-ERROR]" <<< "${db_img_txt}" || fail "8t(d) pelago db status s8t_img missing [DB-ERROR]: ${db_img_txt}"
grep -Fq "pelago db repair s8t_img" <<< "${db_img_txt}" || fail "8t(d) pelago db status s8t_img missing repair hint: ${db_img_txt}"

st_db_err="$("${PELAGO}" status s8t_img)"
pst_db_err="$("${PELAGO}" pool status s8t_pool)"
top_db_err_txt="$(PELAGO_TOP_ROWS=60 PELAGO_TOP_COLS=160 "${PELAGO_TOP}" --pool s8t_pool --once)"
top_db_err_json="$("${PELAGO_TOP}" --pool s8t_pool --once --json)"
grep -Fq "[DB-ERROR]" <<< "${st_db_err}" || fail "8t(d) pelago status s8t_img missing [DB-ERROR]: ${st_db_err}"
grep -Fq "[DB-ERROR] s8t_img:" <<< "${pst_db_err}" || fail "8t(d) pelago pool status missing [DB-ERROR]: ${pst_db_err}"
grep -Fq "[DB-ERROR]" <<< "${top_db_err_txt}" || fail "8t(d) pelago-top missing [DB-ERROR]: ${top_db_err_txt}"
python3 - "${top_db_err_json}" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
assert "s8t_img" in d["db_errors"], d
assert d["pools"][0]["db_errors"] == ["s8t_img"], d["pools"][0]
PY

"${PELAGO}" db repair s8t_img --simulate --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["simulate"] is True and d["action"]=="would_quarantine" and d["repaired"] is False, d'
rep_json="$("${PELAGO}" db repair s8t_img --json)"
python3 - "${rep_json}" "${PELAGO_STATE_DIR}/vaults" <<'PY'
import json, pathlib, sys
d = json.loads(sys.argv[1])
vdir = pathlib.Path(sys.argv[2])
assert d["vault"] == "s8t_img", d
assert d["previous_status"] == "corrupt", d
assert d["repaired"] is True and d["action"] == "quarantined", d
qp = pathlib.Path(d["quarantine_path"])
assert qp.is_file() and ".db.corrupt." in qp.name, d
assert list(vdir.glob("s8t_img.db.corrupt.*")), "Expected quarantined corrupt DB file on disk"
PY

"${PELAGO}" db status s8t_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["status"]=="ok" and d["schema_version"]=="3", d'
"${PELAGO}" db status --all --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["corrupt_vaults"]==[], d'

PELAGO_TEST_NOW="$((S8T_T0 + 610))" "${PELAGO}" reconcile s8t_img >/dev/null
cmp -s "${s8t_d1_img}/IsolatedImg/skip_me.bin" "${s8t_d2_img}/IsolatedImg/skip_me.bin" || fail "8t(d) expected post-repair reconcile to replicate IsolatedImg/skip_me.bin"
"${PELAGO}" db status s8t_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["status"]=="ok" and d["manifest_rows"]>=6 and d["dir_cache_rows"]>=6, d'
"${PELAGO}" scrub s8t_img --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["corrupt_count"]==0, d'
"${PELAGO}" scrub s8t_media --json | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["corrupt_count"]==0, d'

echo "=== 8u. Managed XFS pool init & unmanaged pre-mounted POSIX disk simulation ==="
s8u_root="${tmpdir}/s8u"
mkdir -p "${s8u_root}/ext_btrfs" "${s8u_root}/xpool-disks/disk01" "${s8u_root}/mnt/xmedia"
PELAGO_TEST_MODE=1 PELAGO_CONF_DIR="${s8u_root}/vaults.d" PELAGO_POOL_DIR="${s8u_root}/pools.d" \
  PELAGO_STATE_DIR="${s8u_root}/state" PELAGO_LOG_DIR="${s8u_root}/log" PELAGO_LOCK_DIR="${s8u_root}/lock" \
  bash -c '
    set -euo pipefail
    mkdir -p "${PELAGO_CONF_DIR}" "${PELAGO_POOL_DIR}" "${PELAGO_STATE_DIR}" "${PELAGO_LOG_DIR}" "${PELAGO_LOCK_DIR}"
    "'"${PELAGO}"'" pool init xpool --disks-base "'"${s8u_root}"'/xpool-disks" --filesystem xfs --mkfs-args "-m crc=1" >/dev/null
    grep -Fq "filesystem = \"xfs\"" "${PELAGO_POOL_DIR}/xpool.toml"
    cat >> "${PELAGO_POOL_DIR}/xpool.toml" <<EOF

[[disks]]
slot = "01"
device = "/dev/disk/by-id/ata-FAKE_XFS_01"
state = "normal"

[[disks]]
slot = "02"
managed = false
mount_path = "'"${s8u_root}"'/ext_btrfs"
state = "normal"
EOF
    sim_out="$("'"${PELAGO}"'" pool setup xpool --simulate)"
    grep -Fq "(xfs, if unlabeled)" <<< "${sim_out}"
    grep -Fq "PARTLABEL=pelago-xpool-01" <<< "${sim_out}"
    grep -Fq "pre-mounted unmanaged POSIX disk02" <<< "${sim_out}"
    "'"${PELAGO}"'" pool status xpool --json | python3 -c "import json,sys; d=json.load(sys.stdin); assert d[\"disks\"][1][\"managed\"] is False and d[\"disks\"][1][\"mount_path\"]==\"'"${s8u_root}"'/ext_btrfs\", d"
  '

unset PELAGO_TEST_MODE PELAGO_TEST_AUTO_BRANCHES

echo "=== 9. Debian packaging & systemd safety integration verification ==="
bash "${REPO_ROOT}/tests/packaging-test.sh"

echo "All Pelago & Pelago-Chia smoke, packaging, and integration tests passed."
