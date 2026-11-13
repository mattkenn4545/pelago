# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/common.sh — Core multi-vault config, branch & split-level lib
# ==============================================================================

PELAGO_VERSION="0.3.0"

pelago_init_paths() {
  local lib_dir
  lib_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  PELAGO_LIB_DIR="${PELAGO_LIB_DIR:-${lib_dir}}"

  if [[ -n "${PELAGO_SHARE_DIR:-}" ]]; then
    :
  elif [[ -d "/usr/share/pelago" && "${PELAGO_LIB_DIR}" == "/usr/lib/pelago" ]]; then
    PELAGO_SHARE_DIR="/usr/share/pelago"
  elif [[ -d "${PELAGO_LIB_DIR}/../share" ]]; then
    PELAGO_SHARE_DIR="$(cd "${PELAGO_LIB_DIR}/../share" && pwd)"
  else
    PELAGO_SHARE_DIR="/usr/share/pelago"
  fi

  PELAGO_CONF_DIR="${PELAGO_CONF_DIR:-/etc/pelago/vaults.d}"
}

pelago_list_vaults() {
  pelago_init_paths
  [[ -d "${PELAGO_CONF_DIR}" ]] || return 0
  local f name
  shopt -s nullglob
  for f in "${PELAGO_CONF_DIR}"/*.conf; do
    [[ -f "${f}" ]] || continue
    name="$(basename "${f}" .conf)"
    printf '%s\n' "${name}"
  done
  shopt -u nullglob
}

pelago_list_presets() {
  pelago_init_paths
  local preset_dir="${PELAGO_SHARE_DIR}/presets"
  [[ -d "${preset_dir}" ]] || return 0
  local f
  shopt -s nullglob
  for f in "${preset_dir}"/*.conf; do
    [[ -f "${f}" ]] || continue
    basename "${f}" .conf
  done
  shopt -u nullglob
}

# Resolve target config file into PELAGO_RESOLVED_CONF and PELAGO_RESOLVED_VAULT.
# Accepts optional vault name (empty = auto-select if single vault exists).
pelago_resolve_vault() {
  pelago_init_paths
  local requested="${1:-}"

  if [[ -n "${PELAGO_CONF:-}" ]]; then
    if [[ ! -f "${PELAGO_CONF}" ]]; then
      echo "ERROR: Configuration file not found: ${PELAGO_CONF}" >&2
      return 1
    fi
    PELAGO_RESOLVED_CONF="$(cd "$(dirname "${PELAGO_CONF}")" && pwd)/$(basename "${PELAGO_CONF}")"
    PELAGO_RESOLVED_VAULT="${requested:-$(basename "${PELAGO_RESOLVED_CONF}" .conf)}"
    return 0
  fi

  if [[ -n "${requested}" ]]; then
    if [[ "${requested}" == */* || "${requested}" == *.conf ]]; then
      if [[ -f "${requested}" ]]; then
        PELAGO_RESOLVED_CONF="$(cd "$(dirname "${requested}")" && pwd)/$(basename "${requested}")"
        PELAGO_RESOLVED_VAULT="$(basename "${PELAGO_RESOLVED_CONF}" .conf)"
        return 0
      fi
      echo "ERROR: Configuration file not found: ${requested}" >&2
      return 1
    fi
    local candidate="${PELAGO_CONF_DIR}/${requested}.conf"
    if [[ ! -f "${candidate}" ]]; then
      echo "ERROR: Vault '${requested}' not found (expected ${candidate})." >&2
      local avail
      avail="$(pelago_list_vaults | tr '\n' ' ')"
      if [[ -n "${avail}" ]]; then
        echo "Available vaults: ${avail}" >&2
      else
        echo "Run 'sudo pelago init <vault> --preset <media|largefile|general>' to create one." >&2
      fi
      return 1
    fi
    PELAGO_RESOLVED_CONF="${candidate}"
    PELAGO_RESOLVED_VAULT="${requested}"
    return 0
  fi

  local vaults=()
  mapfile -t vaults < <(pelago_list_vaults)
  if (( ${#vaults[@]} == 0 )); then
    echo "ERROR: No vaults configured in ${PELAGO_CONF_DIR}." >&2
    echo "Create one with: sudo pelago init <vault> --preset <media|largefile|general>" >&2
    return 1
  elif (( ${#vaults[@]} > 1 )); then
    echo "ERROR: Multiple vaults configured (${vaults[*]}); please specify <vault>." >&2
    return 1
  fi

  PELAGO_RESOLVED_VAULT="${vaults[0]}"
  PELAGO_RESOLVED_CONF="${PELAGO_CONF_DIR}/${vaults[0]}.conf"
  return 0
}

pelago_normalize_relpath() {
  local p="$1"
  # Strip leading ./ and /
  while [[ "${p}" == ./* ]]; do p="${p#./}"; done
  while [[ "${p}" == /* ]]; do p="${p#/}"; done
  # Strip trailing /
  while [[ "${p}" == */ ]]; do p="${p%/}"; done
  # Collapse //
  while [[ "${p}" == *//* ]]; do p="${p//\/\//\/}"; done
  printf '%s' "${p}"
}

pelago_path_depth() {
  local p
  p="$(pelago_normalize_relpath "$1")"
  if [[ -z "${p}" ]]; then
    echo 0
    return 0
  fi
  local stripped="${p//[^\/]/}"
  echo $(( ${#stripped} + 1 ))
}

pelago_validate_colocate_config() {
  if [[ ! "${COLOCATE_DEPTH}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: Invalid COLOCATE_DEPTH='${COLOCATE_DEPTH}' in ${CONF_FILE} (must be integer >= 0)." >&2
    return 1
  fi

  NORM_RULE_PREFIXES=()
  NORM_RULE_DEPTHS=()
  declare -A seen_rule_prefix=()

  local rule raw_prefix rdepth norm_prefix pdepth
  for rule in "${COLOCATE_RULES[@]}"; do
    [[ -n "${rule}" ]] || continue
    if [[ "${rule}" != *:* ]]; then
      echo "ERROR: Invalid COLOCATE_RULES entry '${rule}' in ${CONF_FILE} (expected '<prefix>:<depth>')." >&2
      return 1
    fi
    raw_prefix="${rule%:*}"
    rdepth="${rule##*:}"
    norm_prefix="$(pelago_normalize_relpath "${raw_prefix}")"
    if [[ -z "${norm_prefix}" || "/${norm_prefix}/" == *"/../"* || "/${norm_prefix}/" == *"/./"* ]]; then
      echo "ERROR: Invalid COLOCATE_RULES prefix '${raw_prefix}' in ${CONF_FILE}." >&2
      return 1
    fi
    if [[ -n "${seen_rule_prefix[${norm_prefix}]:-}" ]]; then
      echo "ERROR: Duplicate COLOCATE_RULES prefix '${norm_prefix}' in ${CONF_FILE}." >&2
      return 1
    fi
    seen_rule_prefix["${norm_prefix}"]=1
    if [[ ! "${rdepth}" =~ ^[0-9]+$ ]]; then
      echo "ERROR: Invalid COLOCATE_RULES depth '${rdepth}' for '${norm_prefix}' in ${CONF_FILE}." >&2
      return 1
    fi
    pdepth="$(pelago_path_depth "${norm_prefix}")"
    if (( rdepth > 0 && rdepth < pdepth )); then
      echo "ERROR: COLOCATE_RULES '${rule}' has depth ${rdepth} shallower than prefix depth ${pdepth}." >&2
      return 1
    fi
    NORM_RULE_PREFIXES+=("${norm_prefix}")
    NORM_RULE_DEPTHS+=("${rdepth}")
  done
  return 0
}

pelago_load_vault() {
  pelago_resolve_vault "${1:-}" || return 1

  # Clear prior vault globals before sourcing so multi-vault loops never bleed state
  unset VAULT_NAME VAULT_USER VAULT_GROUP VAULT_MOUNT DISK_MOUNT_BASE
  unset BRANCH_SUBDIR DISK_LABEL_PREFIX EXT4_MKFS_ARGS MERGERFS_OPTIONS
  unset MIN_FREE_GIB MIN_FREE_BYTES REBALANCE_ENABLED REBALANCE_THRESHOLD_GIB
  unset REBALANCE_THRESHOLD_BYTES REBALANCE_HYSTERESIS_BYTES
  unset COLOCATE_DEPTH INCLUDE_GLOB EXCLUDE_GLOB CHIA_BIN
  VAULT_DISKS=()
  COLOCATE_RULES=()
  MIGRATION_SOURCES=()

  CONF_FILE="${PELAGO_RESOLVED_CONF}"
  # shellcheck source=/dev/null
  source "${CONF_FILE}"

  VAULT_NAME="${VAULT_NAME:-${PELAGO_RESOLVED_VAULT}}"
  if [[ ! "${VAULT_NAME}" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "ERROR: Invalid VAULT_NAME='${VAULT_NAME}' (allowed: [a-zA-Z0-9_-])." >&2
    return 1
  fi

  local default_user="${SUDO_USER:-${USER:-root}}"
  VAULT_USER="${VAULT_USER:-${default_user}}"
  VAULT_GROUP="${VAULT_GROUP:-$(id -gn "${VAULT_USER}" 2>/dev/null || echo "${VAULT_USER}")}"

  VAULT_MOUNT="${VAULT_MOUNT:-/mnt/${VAULT_NAME}}"
  DISK_MOUNT_BASE="${DISK_MOUNT_BASE:-/mnt/${VAULT_NAME}-disks}"
  BRANCH_SUBDIR="$(pelago_normalize_relpath "${BRANCH_SUBDIR:-data}")"
  if [[ -z "${BRANCH_SUBDIR}" || "/${BRANCH_SUBDIR}/" == *"/../"* || "/${BRANCH_SUBDIR}/" == *"/./"* ]]; then
    echo "ERROR: Invalid BRANCH_SUBDIR='${BRANCH_SUBDIR}' in ${CONF_FILE}." >&2
    return 1
  fi
  DISK_LABEL_PREFIX="${DISK_LABEL_PREFIX:-pelago-${VAULT_NAME}-}"
  EXT4_MKFS_ARGS="${EXT4_MKFS_ARGS:--m 0}"

  COLOCATE_DEPTH="${COLOCATE_DEPTH:-1}"
  INCLUDE_GLOB="${INCLUDE_GLOB:-*}"
  EXCLUDE_GLOB="${EXCLUDE_GLOB:-*.tmp}"

  MIN_FREE_GIB="${MIN_FREE_GIB:-50}"
  REBALANCE_ENABLED="${REBALANCE_ENABLED:-1}"
  REBALANCE_THRESHOLD_GIB="${REBALANCE_THRESHOLD_GIB:-100}"

  local default_policy="mspmfs"
  if (( COLOCATE_DEPTH == 0 && ${#COLOCATE_RULES[@]} == 0 )); then
    default_policy="mfs"
  fi
  MERGERFS_OPTIONS="${MERGERFS_OPTIONS:-cache.files=partial,dropcacheonclose=true,category.create=${default_policy},ignorepponrename=true,minfreespace=${MIN_FREE_GIB}G,moveonenospc=true,fsname=pelago-${VAULT_NAME}}"
  MERGERFS_OPTIONS="${MERGERFS_OPTIONS//@VAULT_NAME@/${VAULT_NAME}}"

  pelago_validate_colocate_config || return 1

  local user_home=""
  user_home="$(getent passwd "${VAULT_USER}" 2>/dev/null | cut -d: -f6 || true)"
  [[ -n "${user_home}" ]] || user_home="${HOME:-/tmp}"

  if [[ -n "${PELAGO_STATE_DIR:-}" ]]; then
    STATE_DIR="${PELAGO_STATE_DIR}/${VAULT_NAME}"
  else
    STATE_DIR="${XDG_STATE_HOME:-${user_home}/.local/state}/pelago/${VAULT_NAME}"
  fi
}

# Classify a normalized relative directory path (depth >= 1).
# Sets globals:
#   PELAGO_DIR_CLASS : "span" | "unit" | "file_level"
#   PELAGO_EFF_DEPTH : integer >= 0
#   PELAGO_IS_RULE_ROOT_ZERO : 1 if exact match for a "<prefix>:0" rule, else 0
pelago_classify_dir() {
  local rel_dir="$1"
  local d
  d="$(pelago_path_depth "${rel_dir}")"
  PELAGO_IS_RULE_ROOT_ZERO=0

  local i rp rd best_len=-1 best_depth="${COLOCATE_DEPTH}" has_child_rule=0
  for (( i = 0; i < ${#NORM_RULE_PREFIXES[@]}; i++ )); do
    rp="${NORM_RULE_PREFIXES[i]}"
    rd="${NORM_RULE_DEPTHS[i]}"
    if [[ "${rp}" == "${rel_dir}/"* ]]; then
      has_child_rule=1
    fi
    if [[ "${rel_dir}" == "${rp}" || "${rel_dir}" == "${rp}/"* ]]; then
      if (( ${#rp} > best_len )); then
        best_len="${#rp}"
        best_depth="${rd}"
        if [[ "${rel_dir}" == "${rp}" ]] && (( rd == 0 )); then
          PELAGO_IS_RULE_ROOT_ZERO=1
        else
          PELAGO_IS_RULE_ROOT_ZERO=0
        fi
      fi
    fi
  done

  PELAGO_EFF_DEPTH="${best_depth}"

  if (( has_child_rule == 1 )); then
    PELAGO_DIR_CLASS="span"
    return 0
  fi

  if (( best_depth == 0 )); then
    PELAGO_DIR_CLASS="file_level"
  elif (( d < best_depth )); then
    PELAGO_DIR_CLASS="span"
  else
    PELAGO_DIR_CLASS="unit"
  fi
}

pelago_is_ignored_entry_name() {
  local bn="$1"
  case "${bn}" in
    .mergerfs|.rebalance.*|.pelago-*|.vault-verify*|.degraded-verify*|lost+found)
      return 0
      ;;
  esac
  return 1
}

pelago_name_matches_glob_list() {
  local bn="$1"
  local glob_list="$2"
  local pat parts=()
  IFS='|' read -r -a parts <<< "${glob_list}"
  for pat in "${parts[@]}"; do
    [[ -n "${pat}" ]] || continue
    # shellcheck disable=SC2053
    if [[ "${bn}" == ${pat} ]]; then
      return 0
    fi
  done
  return 1
}

pelago_find_matches_glob_list() {
  local dir_path="$1"
  local glob_list="$2"
  local only_regular="${3:-0}"
  local pat parts=() expr=()
  IFS='|' read -r -a parts <<< "${glob_list}"
  for pat in "${parts[@]}"; do
    [[ -n "${pat}" ]] || continue
    if (( ${#expr[@]} > 0 )); then
      expr+=("-o")
    fi
    expr+=("-name" "${pat}")
  done
  (( ${#expr[@]} > 0 )) || return 1

  local hit=""
  if (( only_regular == 1 )); then
    hit="$(find "${dir_path}" -type f \( "${expr[@]}" \) -print -quit 2>/dev/null || true)"
  else
    hit="$(find "${dir_path}" \( "${expr[@]}" \) -print -quit 2>/dev/null || true)"
  fi
  [[ -n "${hit}" ]]
}

pelago_file_matches_filters() {
  local bn="$1"
  if pelago_is_ignored_entry_name "${bn}"; then
    return 1
  fi
  # Skip rsync hidden partial files (e.g. .plot-k32.plot.a1B2c3) unless explicitly included
  if [[ "${bn}" == .* ]]; then
    if [[ -z "${INCLUDE_GLOB}" || "${INCLUDE_GLOB}" == "*" ]] || ! pelago_name_matches_glob_list "${bn}" "${INCLUDE_GLOB}"; then
      return 1
    fi
  fi
  if [[ -n "${EXCLUDE_GLOB}" ]] && pelago_name_matches_glob_list "${bn}" "${EXCLUDE_GLOB}"; then
    return 1
  fi
  if [[ -n "${INCLUDE_GLOB}" && "${INCLUDE_GLOB}" != "*" ]] && ! pelago_name_matches_glob_list "${bn}" "${INCLUDE_GLOB}"; then
    return 1
  fi
  return 0
}

pelago_dir_has_excluded_files() {
  local dir_path="$1"
  if [[ -n "${EXCLUDE_GLOB}" ]] && pelago_find_matches_glob_list "${dir_path}" "${EXCLUDE_GLOB}" 0; then
    return 0
  fi
  return 1
}

# Compute "<file_count> <total_file_bytes>" for regular files inside $1
pelago_dir_file_stats() {
  local dir_path="$1"
  find "${dir_path}" -type f -printf '%s\n' 2>/dev/null | awk '
    BEGIN { c = 0; s = 0 }
    { c += 1; s += $1 }
    END { printf "%d %0.f\n", c, s }
  '
}

# Deterministic content/structure digest of a directory subtree (regular file paths+sizes,
# symlink paths+targets, and subdirectory paths, immune to ext4 directory block-size differences)
pelago_dir_tree_digest() {
  local dir_path="$1"
  [[ -d "${dir_path}" ]] || { echo "missing"; return 0; }
  find "${dir_path}" -mindepth 1 \( \
    -type f -printf 'f\t%s\t%P\0' -o \
    -type l -printf 'l\t%l\t%P\0' -o \
    -type d -printf 'd\t%P\0' \
  \) 2>/dev/null | LC_ALL=C sort -z | sha256sum | awk '{print $1}'
}

# Source-mutation digest including mtimes so concurrent writes during rsync are caught
pelago_dir_source_state_digest() {
  local dir_path="$1"
  [[ -d "${dir_path}" ]] || { echo "missing"; return 0; }
  find "${dir_path}" -mindepth 1 \( \
    -type f -printf 'f\t%s\t%T@\t%P\0' -o \
    -type l -printf 'l\t%l\t%T@\t%P\0' -o \
    -type d -printf 'd\t%T@\t%P\0' \
  \) 2>/dev/null | LC_ALL=C sort -z | sha256sum | awk '{print $1}'
}

# Safely remove from $1 only files/symlinks verified to exist identically in $2, then prune empty dirs.
# Any file created or modified concurrently in $1 after copy is preserved untouched.
pelago_safe_remove_copied_tree() {
  local src_dir="$1"
  local dst_dir="$2"
  [[ -d "${src_dir}" && -d "${dst_dir}" ]] || return 0

  local rel_p src_sz dst_sz src_lnk dst_lnk
  while IFS= read -r -d '' rel_p; do
    [[ -f "${dst_dir}/${rel_p}" && ! -L "${dst_dir}/${rel_p}" ]] || continue
    src_sz="$(stat -c '%s' "${src_dir}/${rel_p}" 2>/dev/null || echo -1)"
    dst_sz="$(stat -c '%s' "${dst_dir}/${rel_p}" 2>/dev/null || echo -2)"
    if (( src_sz >= 0 && src_sz == dst_sz )); then
      rm -f "${src_dir}/${rel_p}"
    fi
  done < <(find "${src_dir}" -mindepth 1 -type f -printf '%P\0' 2>/dev/null)

  while IFS= read -r -d '' rel_p; do
    [[ -L "${dst_dir}/${rel_p}" ]] || continue
    src_lnk="$(readlink "${src_dir}/${rel_p}" 2>/dev/null || true)"
    dst_lnk="$(readlink "${dst_dir}/${rel_p}" 2>/dev/null || true)"
    if [[ "${src_lnk}" == "${dst_lnk}" ]]; then
      rm -f "${src_dir}/${rel_p}"
    fi
  done < <(find "${src_dir}" -mindepth 1 -type l -printf '%P\0' 2>/dev/null)

  find "${src_dir}" -depth -type d -empty -delete 2>/dev/null || true
}

pelago_branch_disk_root() {
  local br_path="${1%/}"
  if [[ -n "${BRANCH_SUBDIR:-}" && "${br_path}" == *"/${BRANCH_SUBDIR}" ]]; then
    printf '%s' "${br_path%/"${BRANCH_SUBDIR}"}"
  else
    dirname "${br_path}"
  fi
}

pelago_branch_disk_name() {
  basename "$(pelago_branch_disk_root "$1")"
}

# Scan active RW branches into globals:
#   RW_BRANCHES=()
#   BRANCH_AVAIL=()
#   BRANCH_TOTAL=()
pelago_scan_rw_branches() {
  RW_BRANCHES=()
  BRANCH_AVAIL=()
  BRANCH_TOTAL=()

  local raw=""
  if [[ "${PELAGO_TEST_MODE:-0}" == "1" && -n "${PELAGO_TEST_BRANCHES:-}" ]]; then
    raw="${PELAGO_TEST_BRANCHES}"
  else
    raw="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    if [[ -z "${raw}" ]]; then
      raw="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    fi
  fi
  [[ -n "${raw}" ]] || return 1

  local raw_items=()
  IFS=':' read -r -a raw_items <<< "${raw}"

  local item mode path disk_root df_line total_b avail_b
  for item in "${raw_items[@]}"; do
    [[ -n "${item}" ]] || continue
    mode="RW"
    path="${item}"
    if [[ "${item}" == *=* ]]; then
      path="${item%=*}"
      mode="${item##*=}"
    fi
    [[ "${mode}" == "RW" ]] || continue
    [[ -d "${path}" ]] || continue

    disk_root="$(pelago_branch_disk_root "${path}")"
    if [[ "${PELAGO_TEST_MODE:-0}" != "1" && "${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" != "1" ]]; then
      findmnt -rn "${disk_root}" >/dev/null 2>&1 || continue
    fi

    if [[ "${PELAGO_TEST_MODE:-0}" == "1" && -f "${path}/.pelago-test-df" ]]; then
      local cap_total cap_base_used used_actual
      read -r cap_total cap_base_used < "${path}/.pelago-test-df"
      used_actual="$(find "${path}" -mindepth 1 -not -name '.pelago-test-df' -type f -printf '%s\n' 2>/dev/null | awk 'BEGIN{s=0}{s+=$1}END{printf "%0.f", s}')"
      total_b="${cap_total}"
      avail_b=$(( cap_total - cap_base_used - used_actual ))
      if (( avail_b < 0 )); then
        avail_b=0
      fi
    else
      df_line="$(df -PB1 "${path}" 2>/dev/null | awk 'NR==2 {print $2, $4}')"
      total_b="${df_line%% *}"
      avail_b="${df_line##* }"
    fi
    [[ "${avail_b}" =~ ^[0-9]+$ ]] || continue

    RW_BRANCHES+=("${path}")
    BRANCH_TOTAL+=("${total_b}")
    BRANCH_AVAIL+=("${avail_b}")
  done

  (( ${#RW_BRANCHES[@]} >= 1 ))
}

# Ensure a relative spanning directory exists across all RW_BRANCHES with consistent mode/owner
pelago_mirror_rel_dir_across_branches() {
  local rel_dir="$1"
  [[ -n "${rel_dir}" ]] || return 0

  local ref_mode="0775"
  local ref_uid=""
  local ref_gid=""
  local br
  for br in "${RW_BRANCHES[@]}"; do
    if [[ -d "${br}/${rel_dir}" ]]; then
      ref_mode="$(stat -c '%a' "${br}/${rel_dir}" 2>/dev/null || echo "0775")"
      ref_uid="$(stat -c '%u' "${br}/${rel_dir}" 2>/dev/null || echo "")"
      ref_gid="$(stat -c '%g' "${br}/${rel_dir}" 2>/dev/null || echo "")"
      break
    fi
  done

  for br in "${RW_BRANCHES[@]}"; do
    if [[ ! -d "${br}/${rel_dir}" ]]; then
      mkdir -p "${br}/${rel_dir}"
      chmod "${ref_mode}" "${br}/${rel_dir}" 2>/dev/null || true
      if [[ "${EUID}" -eq 0 ]]; then
        if [[ -n "${ref_uid}" && -n "${ref_gid}" ]]; then
          chown "${ref_uid}:${ref_gid}" "${br}/${rel_dir}" 2>/dev/null || true
        else
          chown "${VAULT_USER}:${VAULT_GROUP}" "${br}/${rel_dir}" 2>/dev/null || true
        fi
      fi
    fi
  done
}

# Synchronize spanning directories (depth < effective target depth) across all RW_BRANCHES
# so category.create=mspmfs distributes new atomic subtrees across all drives while locking
# nested seasons/files inside each atomic unit onto a single drive.
pelago_sync_spanning_dirs() {
  (( ${#RW_BRANCHES[@]} >= 1 )) || return 0

  # 1. Pre-seed spanning prefixes declared in COLOCATE_RULES (so cold-start writes spread immediately)
  local i rp rd pdepth cur part parts=()
  for (( i = 0; i < ${#NORM_RULE_PREFIXES[@]}; i++ )); do
    rp="${NORM_RULE_PREFIXES[i]}"
    rd="${NORM_RULE_DEPTHS[i]}"
    pdepth="$(pelago_path_depth "${rp}")"
    if (( rd == 0 || rd > pdepth )); then
      IFS='/' read -r -a parts <<< "${rp}"
      cur=""
      for part in "${parts[@]}"; do
        cur="${cur:+${cur}/}${part}"
        pelago_mirror_rel_dir_across_branches "${cur}"
      done
    fi
  done

  # If global COLOCATE_DEPTH is 0 and no rules require spanning dirs, we are done
  if (( COLOCATE_DEPTH == 0 && ${#NORM_RULE_PREFIXES[@]} == 0 )); then
    return 0
  fi

  # 2. Discover existing spanning directories across all RW branches via BFS
  declare -A visited_span=()
  local queue=("")
  local q_idx=0 rel_parent br child bn child_rel

  while (( q_idx < ${#queue[@]} )); do
    rel_parent="${queue[q_idx]}"
    q_idx=$(( q_idx + 1 ))

    for br in "${RW_BRANCHES[@]}"; do
      local scan_dir="${br}${rel_parent:+/${rel_parent}}"
      [[ -d "${scan_dir}" ]] || continue
      while IFS= read -r -d '' child; do
        bn="$(basename "${child}")"
        if pelago_is_ignored_entry_name "${bn}"; then
          continue
        fi
        child_rel="${rel_parent:+${rel_parent}/}${bn}"
        if [[ -n "${visited_span[${child_rel}]:-}" ]]; then
          continue
        fi

        pelago_classify_dir "${child_rel}"
        if [[ "${PELAGO_DIR_CLASS}" == "span" ]]; then
          visited_span["${child_rel}"]=1
          pelago_mirror_rel_dir_across_branches "${child_rel}"
          queue+=("${child_rel}")
        elif (( PELAGO_IS_RULE_ROOT_ZERO == 1 )); then
          visited_span["${child_rel}"]=1
          pelago_mirror_rel_dir_across_branches "${child_rel}"
        fi
      done < <(find "${scan_dir}" -mindepth 1 -maxdepth 1 -type d -print0 2>/dev/null)
    done
  done
}

# Scan movable rebalance/migration units inside a root directory ($1).
# Emits NUL-delimited records: "<dir|file>\t<size_bytes>\t<rel_path>\0"
pelago_scan_units_in_root() {
  local root_dir="$1"
  [[ -d "${root_dir}" ]] || return 0

  _pelago_walk_subtree() {
    local cur_rel="$1"
    local cur_abs="${root_dir}${cur_rel:+/${cur_rel}}"
    [[ -d "${cur_abs}" ]] || return 0

    # Fast path if entire vault (or subtree) is file-level (eff_depth == 0 with no child rules)
    if [[ -z "${cur_rel}" ]] && (( COLOCATE_DEPTH == 0 && ${#NORM_RULE_PREFIXES[@]} == 0 )); then
      local fsize rel_f bn
      while IFS=$'\t' read -r -d '' fsize rel_f; do
        bn="$(basename "${rel_f}")"
        pelago_file_matches_filters "${bn}" || continue
        (( fsize > 0 )) || continue
        printf 'file\t%s\t%s\0' "${fsize}" "${rel_f}"
      done < <(find "${root_dir}" -mindepth 1 \( -name '.rebalance.*' -o -name '.pelago-*' -o -name 'lost+found' \) -prune -o -type f -printf '%s\t%P\0' 2>/dev/null)
      return 0
    fi

    # 1. Loose files directly at cur_abs
    local entry bn fsize
    while IFS= read -r -d '' entry; do
      bn="$(basename "${entry}")"
      pelago_file_matches_filters "${bn}" || continue
      fsize="$(stat -c '%s' "${entry}" 2>/dev/null || echo 0)"
      (( fsize > 0 )) || continue
      local rel_file="${cur_rel:+${cur_rel}/}${bn}"
      printf 'file\t%s\t%s\0' "${fsize}" "${rel_file}"
    done < <(find "${cur_abs}" -mindepth 1 -maxdepth 1 -type f -print0 2>/dev/null)

    # 2. Immediate subdirectories at cur_abs
    while IFS= read -r -d '' entry; do
      bn="$(basename "${entry}")"
      if pelago_is_ignored_entry_name "${bn}"; then
        continue
      fi
      local child_rel="${cur_rel:+${cur_rel}/}${bn}"

      pelago_classify_dir "${child_rel}"
      case "${PELAGO_DIR_CLASS}" in
        span)
          _pelago_walk_subtree "${child_rel}"
          ;;
        file_level)
          local sub_fsize sub_rel sub_bn
          while IFS=$'\t' read -r -d '' sub_fsize sub_rel; do
            sub_bn="$(basename "${sub_rel}")"
            pelago_file_matches_filters "${sub_bn}" || continue
            (( sub_fsize > 0 )) || continue
            printf 'file\t%s\t%s\0' "${sub_fsize}" "${child_rel}/${sub_rel}"
          done < <(find "${entry}" -mindepth 1 \( -name '.rebalance.*' -o -name '.pelago-*' \) -prune -o -type f -printf '%s\t%P\0' 2>/dev/null)
          ;;
        unit)
          if pelago_dir_has_excluded_files "${entry}"; then
            continue
          fi
          if [[ -n "${INCLUDE_GLOB}" && "${INCLUDE_GLOB}" != "*" ]]; then
            pelago_find_matches_glob_list "${entry}" "${INCLUDE_GLOB}" 1 || continue
          fi
          local stats_line ucnt usize
          stats_line="$(pelago_dir_file_stats "${entry}")"
          ucnt="${stats_line%% *}"
          usize="${stats_line##* }"
          (( ucnt > 0 && usize > 0 )) || continue
          printf 'dir\t%s\t%s\0' "${usize}" "${child_rel}"
          ;;
      esac
    done < <(find "${cur_abs}" -mindepth 1 -maxdepth 1 -type d -print0 2>/dev/null)
  }

  _pelago_walk_subtree ""
}
