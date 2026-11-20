# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/common.sh — Core multi-vault config, branch & split-level lib
# ==============================================================================

PELAGO_VERSION="0.5.5"
[[ "$(declare -p SIM_BRANCH_AVAIL_DELTA 2>/dev/null || true)" == "declare -A "* ]] || declare -gA SIM_BRANCH_AVAIL_DELTA=()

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
  PELAGO_POOL_DIR="${PELAGO_POOL_DIR:-/etc/pelago/pools.d}"
}

# Run mutating systemctl commands only when running as root outside test/simulate mode.
pelago_systemctl() {
  if [[ "${PELAGO_SIMULATE:-0}" == "1" || "${PELAGO_TEST_MODE:-0}" == "1" || "${EUID}" -ne 0 ]]; then
    return 0
  fi
  command -v systemctl >/dev/null 2>&1 || return 0
  systemctl "$@"
}

pelago_sim_log() {
  printf '[SIMULATE] %s\n' "$*"
}

pelago_format_bytes() {
  local b="$1"
  local abs_b="${b#-}"
  if (( abs_b >= 1024 * 1024 * 1024 )); then
    awk "BEGIN {printf \"%.2f GiB\", ${b} / (1024^3)}"
  else
    awk "BEGIN {printf \"%.2f MiB\", ${b} / (1024^2)}"
  fi
}

pelago_format_human_bytes() {
  local b="${1:-0}"
  local abs_b="${b#-}"
  if (( abs_b >= 1024 * 1024 * 1024 * 1024 )); then
    awk "BEGIN {printf \"%.2f TiB\", ${b} / (1024^4)}"
  elif (( abs_b >= 1024 * 1024 * 1024 )); then
    awk "BEGIN {printf \"%.2f GiB\", ${b} / (1024^3)}"
  elif (( abs_b >= 1024 * 1024 )); then
    awk "BEGIN {printf \"%.2f MiB\", ${b} / (1024^2)}"
  elif (( abs_b >= 1024 )); then
    awk "BEGIN {printf \"%.2f KiB\", ${b} / 1024}"
  else
    printf '%d B' "${b}"
  fi
}

pelago_parse_size_bytes() {
  local raw="${1:-}"
  raw="${raw//[[:space:]]/}"
  if [[ "${raw}" =~ ^([0-9]+)([bB]?)$ ]]; then
    echo "${BASH_REMATCH[1]}"
    return 0
  elif [[ "${raw}" =~ ^([0-9]+)([kKmMgGtTpP])([iI]?[bB]?)$ ]]; then
    local num="${BASH_REMATCH[1]}"
    local unit="${BASH_REMATCH[2],,}"
    case "${unit}" in
      k) echo $(( num * 1024 )) ;;
      m) echo $(( num * 1024 * 1024 )) ;;
      g) echo $(( num * 1024 * 1024 * 1024 )) ;;
      t) echo $(( num * 1024 * 1024 * 1024 * 1024 )) ;;
      p) echo $(( num * 1024 * 1024 * 1024 * 1024 * 1024 )) ;;
    esac
    return 0
  fi
  return 1
}

pelago_parse_duration_seconds() {
  local raw="${1:-}"
  raw="${raw//[[:space:]]/}"
  if [[ "${raw}" =~ ^([0-9]+)$ ]]; then
    echo "${BASH_REMATCH[1]}"
    return 0
  elif [[ "${raw}" =~ ^([0-9]+)([sSmMhHdD])$ ]]; then
    local num="${BASH_REMATCH[1]}"
    local unit="${BASH_REMATCH[2],,}"
    case "${unit}" in
      s) echo "${num}" ;;
      m) echo $(( num * 60 )) ;;
      h) echo $(( num * 3600 )) ;;
      d) echo $(( num * 86400 )) ;;
    esac
    return 0
  fi
  return 1
}

pelago_format_duration() {
  local sec="${1:-0}"
  [[ "${sec}" =~ ^[0-9]+$ ]] || sec=0
  if (( sec < 60 )); then
    printf '%ds' "${sec}"
  elif (( sec < 3600 )); then
    local m=$(( sec / 60 )) s=$(( sec % 60 ))
    if (( s > 0 )); then
      printf '%dm%02ds' "${m}" "${s}"
    else
      printf '%dm' "${m}"
    fi
  elif (( sec < 86400 )); then
    local h=$(( sec / 3600 )) m=$(( (sec % 3600) / 60 ))
    if (( m > 0 )); then
      printf '%dh%02dm' "${h}" "${m}"
    else
      printf '%dh' "${h}"
    fi
  else
    local d=$(( sec / 86400 )) h=$(( (sec % 86400) / 3600 ))
    if (( h > 0 )); then
      printf '%dd%02dh' "${d}" "${h}"
    else
      printf '%dd' "${d}"
    fi
  fi
}

pelago_split_stage_entry() {
  local spec="$1"
  PELAGO_STAGE_PATH="${spec}"
  PELAGO_STAGE_TTL_RAW="1h"
  PELAGO_STAGE_MINFREE_RAW=""
  PELAGO_STAGE_MINFREE_BYTES=-1
  PELAGO_STAGE_HIGH_WATER_PCT=""
  PELAGO_STAGE_LOW_WATER_PCT=""
  PELAGO_STAGE_BACKFILL_RAW=""
  PELAGO_STAGE_BACKFILL_SEC=-1
  PELAGO_STAGE_BACKFILL_PCT=""

  local opts_str=""
  if [[ "${spec}" == *:* ]]; then
    PELAGO_STAGE_PATH="${spec%%:*}"
    opts_str="${spec#*:}"
  fi
  if [[ "${PELAGO_STAGE_PATH}" != /* || "${PELAGO_STAGE_PATH}" == *=* || "${PELAGO_STAGE_PATH}" == *:* ]]; then
    return 1
  fi
  if [[ -n "${opts_str}" ]]; then
    [[ "${opts_str}" != *:* ]] || return 1
    if [[ "${opts_str}" != *=* && "${opts_str}" != *,* ]]; then
      PELAGO_STAGE_TTL_RAW="${opts_str}"
    else
      local kv_arr=() kv k v
      IFS=',' read -r -a kv_arr <<< "${opts_str}"
      for kv in "${kv_arr[@]}"; do
        [[ -n "${kv}" ]] || continue
        [[ "${kv}" == *=* ]] || return 1
        k="${kv%%=*}"
        v="${kv#*=}"
        case "${k}" in
          ttl)
            [[ -n "${v}" ]] && PELAGO_STAGE_TTL_RAW="${v}" || PELAGO_STAGE_TTL_RAW="1h"
            ;;
          minfree)
            if [[ -z "${v}" ]]; then
              PELAGO_STAGE_MINFREE_RAW=""
              PELAGO_STAGE_MINFREE_BYTES=-1
            else
              PELAGO_STAGE_MINFREE_BYTES="$(pelago_parse_size_bytes "${v}")" || return 1
              PELAGO_STAGE_MINFREE_RAW="${v}"
            fi
            ;;
          highwater)
            if [[ -z "${v}" ]]; then
              PELAGO_STAGE_HIGH_WATER_PCT=""
            else
              [[ "${v}" =~ ^[0-9]+$ ]] && (( v >= 1 && v <= 100 )) || return 1
              PELAGO_STAGE_HIGH_WATER_PCT="${v}"
            fi
            ;;
          lowwater)
            if [[ -z "${v}" ]]; then
              PELAGO_STAGE_LOW_WATER_PCT=""
            else
              [[ "${v}" =~ ^[0-9]+$ ]] && (( v >= 0 && v <= 100 )) || return 1
              PELAGO_STAGE_LOW_WATER_PCT="${v}"
            fi
            ;;
          backfill)
            if [[ -z "${v}" ]]; then
              PELAGO_STAGE_BACKFILL_RAW=""
              PELAGO_STAGE_BACKFILL_SEC=-1
            else
              PELAGO_STAGE_BACKFILL_SEC="$(pelago_parse_duration_seconds "${v}")" || return 1
              PELAGO_STAGE_BACKFILL_RAW="${v}"
            fi
            ;;
          backfillpct)
            if [[ -z "${v}" ]]; then
              PELAGO_STAGE_BACKFILL_PCT=""
            else
              [[ "${v}" =~ ^[0-9]+$ ]] && (( v >= 0 && v <= 100 )) || return 1
              PELAGO_STAGE_BACKFILL_PCT="${v}"
            fi
            ;;
          *)
            return 1
            ;;
        esac
      done
    fi
  fi
  if [[ -n "${PELAGO_STAGE_HIGH_WATER_PCT}" && -n "${PELAGO_STAGE_LOW_WATER_PCT}" ]]; then
    (( PELAGO_STAGE_LOW_WATER_PCT <= PELAGO_STAGE_HIGH_WATER_PCT )) || return 1
  fi
  PELAGO_STAGE_TTL_SEC="$(pelago_parse_duration_seconds "${PELAGO_STAGE_TTL_RAW}")" || return 1
  return 0
}

pelago_format_stage_entry() {
  local spath="$1"
  local ttl_raw="${2:-1h}"
  local mf_raw="${3:-}"
  local hw_pct="${4:-}"
  local lw_pct="${5:-}"
  local bf_raw="${6:-}"
  local bf_pct="${7:-}"

  [[ -n "${ttl_raw}" ]] || ttl_raw="1h"
  if [[ -z "${mf_raw}" && -z "${hw_pct}" && -z "${lw_pct}" && -z "${bf_raw}" && -z "${bf_pct}" ]]; then
    printf '%s:%s\n' "${spath}" "${ttl_raw}"
    return 0
  fi

  local out="${spath}:ttl=${ttl_raw}"
  [[ -n "${mf_raw}" ]] && out="${out},minfree=${mf_raw}"
  [[ -n "${hw_pct}" ]] && out="${out},highwater=${hw_pct}"
  [[ -n "${lw_pct}" ]] && out="${out},lowwater=${lw_pct}"
  [[ -n "${bf_raw}" ]] && out="${out},backfill=${bf_raw}"
  [[ -n "${bf_pct}" ]] && out="${out},backfillpct=${bf_pct}"
  printf '%s\n' "${out}"
}

pelago_split_mirror_entry() {
  local spec="$1"
  PELAGO_MIRROR_PATH="${spec}"
  PELAGO_MIRROR_TRANSIENT=0
  PELAGO_MIRROR_MODE="mirror"
  PELAGO_MIRROR_ID=""
  PELAGO_MIRROR_MINFREE_RAW=""
  PELAGO_MIRROR_MINFREE_BYTES=0
  PELAGO_MIRROR_MAXDEL_PCT=0
  PELAGO_MIRROR_STALE_RAW=""
  PELAGO_MIRROR_STALE_SEC=0
  PELAGO_MIRROR_INCLUDE=""
  PELAGO_MIRROR_REQ_MOUNT=0

  local opts_str=""
  if [[ "${spec}" == *:* ]]; then
    PELAGO_MIRROR_PATH="${spec%%:*}"
    opts_str="${spec#*:}"
  fi
  if [[ "${PELAGO_MIRROR_PATH}" != /* || "${PELAGO_MIRROR_PATH}" == *=* || "${PELAGO_MIRROR_PATH}" == *:* ]]; then
    return 1
  fi
  [[ -n "${opts_str}" ]] || return 0
  [[ "${opts_str}" != *:* ]] || return 1

  local kv_arr=() kv k v
  IFS=',' read -r -a kv_arr <<< "${opts_str}"
  for kv in "${kv_arr[@]}"; do
    [[ -n "${kv}" ]] || continue
    [[ "${kv}" == *=* ]] || return 1
    k="${kv%%=*}"
    v="${kv#*=}"
    case "${k}" in
      transient)
        [[ "${v}" == "0" || "${v}" == "1" ]] || return 1
        PELAGO_MIRROR_TRANSIENT="${v}"
        ;;
      mode)
        case "${v}" in
          mirror|additive|archive) PELAGO_MIRROR_MODE="${v}" ;;
          *) return 1 ;;
        esac
        ;;
      id)
        [[ -z "${v}" || "${v}" =~ ^[a-zA-Z0-9_-]+$ ]] || return 1
        PELAGO_MIRROR_ID="${v}"
        ;;
      minfree)
        if [[ -z "${v}" ]]; then
          PELAGO_MIRROR_MINFREE_RAW=""
          PELAGO_MIRROR_MINFREE_BYTES=0
        else
          PELAGO_MIRROR_MINFREE_BYTES="$(pelago_parse_size_bytes "${v}")" || return 1
          PELAGO_MIRROR_MINFREE_RAW="${v}"
        fi
        ;;
      maxdel)
        [[ "${v}" =~ ^[0-9]+$ ]] && (( v >= 0 && v <= 100 )) || return 1
        PELAGO_MIRROR_MAXDEL_PCT="${v}"
        ;;
      stale)
        if [[ -z "${v}" ]]; then
          PELAGO_MIRROR_STALE_RAW=""
          PELAGO_MIRROR_STALE_SEC=0
        else
          PELAGO_MIRROR_STALE_SEC="$(pelago_parse_duration_seconds "${v}")" || return 1
          PELAGO_MIRROR_STALE_RAW="${v}"
        fi
        ;;
      mount)
        [[ "${v}" == "0" || "${v}" == "1" ]] || return 1
        PELAGO_MIRROR_REQ_MOUNT="${v}"
        ;;
      include)
        if [[ -n "${v}" ]]; then
          local inc_parts=() raw_inc norm_inc norm_incs=()
          IFS='|' read -r -a inc_parts <<< "${v}"
          for raw_inc in "${inc_parts[@]}"; do
            norm_inc="$(pelago_normalize_relpath "${raw_inc}")"
            if [[ -z "${norm_inc}" || "/${norm_inc}/" == *"/../"* || "/${norm_inc}/" == *"/./"* ]]; then
              return 1
            fi
            norm_incs+=("${norm_inc}")
          done
          local _old_ifs="${IFS}"
          IFS='|'
          PELAGO_MIRROR_INCLUDE="${norm_incs[*]}"
          IFS="${_old_ifs}"
        else
          PELAGO_MIRROR_INCLUDE=""
        fi
        ;;
      *)
        return 1
        ;;
    esac
  done
  return 0
}

pelago_format_mirror_entry() {
  local mpath="$1" mtrans="${2:-0}" mmode="${3:-mirror}" mid="${4:-}"
  local mminfree="${5:-}" mmaxdel="${6:-0}" mstale="${7:-}" mreqmnt="${8:-0}" minclude="${9:-}"
  local opts=()
  (( mtrans == 1 )) && opts+=("transient=1")
  [[ "${mmode}" != "mirror" ]] && opts+=("mode=${mmode}")
  [[ -n "${mid}" ]] && opts+=("id=${mid}")
  [[ -n "${mminfree}" && "${mminfree}" != "0" ]] && opts+=("minfree=${mminfree}")
  (( mmaxdel > 0 )) && opts+=("maxdel=${mmaxdel}")
  [[ -n "${mstale}" && "${mstale}" != "0" && "${mstale}" != "0s" ]] && opts+=("stale=${mstale}")
  (( mreqmnt == 1 )) && opts+=("mount=1")
  [[ -n "${minclude}" ]] && opts+=("include=${minclude}")
  if (( ${#opts[@]} == 0 )); then
    printf '%s' "${mpath}"
  else
    local _old_ifs="${IFS}"
    IFS=','
    printf '%s:%s' "${mpath}" "${opts[*]}"
    IFS="${_old_ifs}"
  fi
}

pelago_mirror_target_key() {
  printf '%s' "$1" | sha256sum | awk '{print substr($1, 1, 16)}'
}

pelago_gen_mirror_id() {
  if [[ -r /proc/sys/kernel/random/uuid ]]; then
    local u
    u="$(tr -d '-' < /proc/sys/kernel/random/uuid 2>/dev/null || true)"
    if [[ -n "${u}" ]]; then
      printf '%s' "${u:0:12}"
      return 0
    fi
  fi
  printf '%s-%s-%s' "$(date +%s%N 2>/dev/null || date +%s)" "$$" "${RANDOM}" | sha256sum | awk '{print substr($1, 1, 12)}'
}

pelago_read_mirror_sentinel_field() {
  local root_dir="$1" field="$2"
  local sf="${root_dir}/.pelago-mirror-id"
  [[ -f "${sf}" && -r "${sf}" ]] || return 0
  sed -n "s/^${field}=//p" "${sf}" 2>/dev/null | head -n 1 || true
}

pelago_read_mirror_sentinel_id() {
  pelago_read_mirror_sentinel_field "$1" "id"
}

pelago_write_mirror_sentinel() {
  local root_dir="$1" mid="$2" scope="$3" owner="$4"
  local sf="${root_dir}/.pelago-mirror-id"
  local tmp_sf
  tmp_sf="$(mktemp "${root_dir}/.pelago-mirror-id.XXXXXX")" || return 1
  {
    printf 'id=%s\n' "${mid}"
    printf 'scope=%s\n' "${scope}"
    printf 'owner=%s\n' "${owner}"
    printf 'created=%s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  } > "${tmp_sf}" || { rm -f "${tmp_sf}" 2>/dev/null || true; return 1; }
  chmod 0644 "${tmp_sf}" 2>/dev/null || true
  mv -f "${tmp_sf}" "${sf}" || { rm -f "${tmp_sf}" 2>/dev/null || true; return 1; }
  return 0
}

pelago_relpath_matches_prefixes() {
  local urel="$1" pipe_prefixes="${2:-}"
  [[ -n "${pipe_prefixes}" ]] || return 0
  local inc_arr=() p
  IFS='|' read -r -a inc_arr <<< "${pipe_prefixes}"
  for p in "${inc_arr[@]}"; do
    [[ -n "${p}" ]] || continue
    if [[ "${urel}" == "${p}" || "${urel}" == "${p}/"* ]]; then
      return 0
    fi
  done
  return 1
}

pelago_fs_is_non_posix() {
  local dir_p="$1" fstype=""
  if [[ "${PELAGO_TEST_MODE:-0}" == "1" && -n "${PELAGO_TEST_MIRROR_FSTYPE:-}" ]]; then
    fstype="${PELAGO_TEST_MIRROR_FSTYPE}"
  else
    fstype="$(stat -f -c '%T' "${dir_p}" 2>/dev/null || true)"
    if [[ -z "${fstype}" || "${fstype}" == "fuseblk" || "${fstype}" == "fuse" ]]; then
      local df_fs
      df_fs="$(df -PT "${dir_p}" 2>/dev/null | awk 'NR==2 {print $2}' || true)"
      [[ -n "${df_fs}" ]] && fstype="${df_fs}"
    fi
  fi
  case "${fstype,,}" in
    msdos|vfat|exfat|ntfs|ntfs3|fuseblk|cifs|smb2|smb3|smbfs|fuse.rclone|fuse.sshfs|rclone|sshfs)
      return 0
      ;;
  esac
  return 1
}

pelago_verify_mirror_target() {
  local root_dir="$1" dest_dir="$2" expected_id="${3:-}" req_mount="${4:-0}"

  local _sim_match=0
  if [[ "${PELAGO_SIMULATE:-0}" == "1" && -n "${PELAGO_SIM_ADD_MIRROR:-}" ]]; then
    local _sim_p="${PELAGO_SIM_ADD_MIRROR%%:*}"
    if [[ "${_sim_p}" == "${root_dir}" || "${_sim_p}" == "${dest_dir}" ]]; then
      _sim_match=1
    fi
  fi

  if [[ ! -d "${root_dir}" ]]; then
    printf 'OFFLINE'
    return 0
  fi

  if (( req_mount == 1 )); then
    local mnt_tgt=""
    if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
      if [[ -n "${PELAGO_TEST_MIRROR_MOUNT+x}" ]]; then
        mnt_tgt="${PELAGO_TEST_MIRROR_MOUNT}"
        if [[ -z "${mnt_tgt}" || "${mnt_tgt}" == "/" ]]; then
          printf 'OFFLINE'
          return 0
        fi
      fi
    else
      mnt_tgt="$(findmnt -rn -T "${root_dir}" -o TARGET 2>/dev/null || true)"
      if [[ -z "${mnt_tgt}" || "${mnt_tgt}" == "/" ]]; then
        printf 'OFFLINE'
        return 0
      fi
    fi
  fi

  if (( _sim_match == 1 )); then
    printf 'ONLINE'
    return 0
  fi

  if [[ -n "${expected_id}" ]]; then
    if [[ ! -f "${root_dir}/.pelago-mirror-id" ]]; then
      printf 'OFFLINE'
      return 0
    fi
    local actual_id
    actual_id="$(pelago_read_mirror_sentinel_id "${root_dir}")"
    if [[ "${actual_id}" != "${expected_id}" ]]; then
      printf 'WRONG-TARGET'
      return 0
    fi
  fi

  if [[ "${root_dir}" == "${dest_dir}" && ! -d "${dest_dir}" ]]; then
    printf 'OFFLINE'
    return 0
  fi

  printf 'ONLINE'
  return 0
}

pelago_mirror_lock_file() {
  local dest_path="$1"
  local ldir="/run/lock"
  if [[ -n "${PELAGO_STATE_DIR:-}" ]]; then
    ldir="${PELAGO_STATE_DIR}"
  elif [[ ! -w "${ldir}" ]]; then
    ldir="/tmp"
  fi
  printf '%s/pelago-mirror-%s.lock' "${ldir}" "$(pelago_mirror_target_key "${dest_path}")"
}

pelago_mirror_is_syncing() {
  local lf rc=0
  lf="$(pelago_mirror_lock_file "$1")"
  [[ -f "${lf}" && -r "${lf}" ]] || return 1
  (
    exec 6<"${lf}" || exit 2
    flock -n -s 6 || exit 1
  ) 2>/dev/null || rc=$?
  (( rc == 1 ))
}

pelago_mirror_state_file() {
  local dest_path="$1"
  printf '%s/mirrors/%s.state' "${STATE_DIR}" "$(pelago_mirror_target_key "${dest_path}")"
}

pelago_read_mirror_state() {
  local dest_path="$1"
  MIR_ST_STATUS=""
  MIR_ST_LAST_OK=0
  MIR_ST_LAST_ATTEMPT=0
  MIR_ST_COPIED_UNITS=0
  MIR_ST_COPIED_BYTES=0
  MIR_ST_DELETED_UNITS=0
  MIR_ST_PENDING_UNITS=0
  MIR_ST_PENDING_BYTES=0
  MIR_ST_LAST_ERR=""
  local sf _dest=""
  sf="$(pelago_mirror_state_file "${dest_path}")"
  [[ -f "${sf}" && -r "${sf}" ]] || return 0
  IFS=$'\t' read -r MIR_ST_STATUS MIR_ST_LAST_OK MIR_ST_LAST_ATTEMPT MIR_ST_COPIED_UNITS MIR_ST_COPIED_BYTES MIR_ST_DELETED_UNITS MIR_ST_PENDING_UNITS MIR_ST_PENDING_BYTES MIR_ST_LAST_ERR _dest < "${sf}" 2>/dev/null || true
  [[ "${MIR_ST_LAST_OK:-}" =~ ^[0-9]+$ ]] || MIR_ST_LAST_OK=0
  [[ "${MIR_ST_LAST_ATTEMPT:-}" =~ ^[0-9]+$ ]] || MIR_ST_LAST_ATTEMPT=0
  [[ "${MIR_ST_COPIED_UNITS:-}" =~ ^[0-9]+$ ]] || MIR_ST_COPIED_UNITS=0
  [[ "${MIR_ST_COPIED_BYTES:-}" =~ ^[0-9]+$ ]] || MIR_ST_COPIED_BYTES=0
  [[ "${MIR_ST_DELETED_UNITS:-}" =~ ^[0-9]+$ ]] || MIR_ST_DELETED_UNITS=0
  [[ "${MIR_ST_PENDING_UNITS:-}" =~ ^[0-9]+$ ]] || MIR_ST_PENDING_UNITS=0
  [[ "${MIR_ST_PENDING_BYTES:-}" =~ ^[0-9]+$ ]] || MIR_ST_PENDING_BYTES=0
}

pelago_write_mirror_state() {
  [[ "${PELAGO_SIMULATE:-0}" == "1" ]] && return 0
  local dest_path="$1" st="$2" last_ok="${3:-0}" last_att="${4:-0}" cu="${5:-0}" cb="${6:-0}" du="${7:-0}" pu="${8:-0}" pb="${9:-0}" err="${10:-}"
  err="${err//$'\t'/ }"
  err="${err//$'\n'/ }"
  local sf tmp_sf
  sf="$(pelago_mirror_state_file "${dest_path}")"
  mkdir -p "$(dirname "${sf}")" 2>/dev/null || return 0
  tmp_sf="$(mktemp "${sf}.XXXXXX" 2>/dev/null)" || return 0
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "${st}" "${last_ok}" "${last_att}" "${cu}" "${cb}" "${du}" "${pu}" "${pb}" "${err}" "${dest_path}" \
    > "${tmp_sf}" 2>/dev/null || { rm -f "${tmp_sf}" 2>/dev/null || true; return 0; }
  chmod 0644 "${tmp_sf}" 2>/dev/null || true
  mv -f "${tmp_sf}" "${sf}" 2>/dev/null || rm -f "${tmp_sf}" 2>/dev/null || true
}

pelago_stage_catalog_key() {
  printf '%s' "$1" | sha256sum | cut -c1-16
}

pelago_stage_catalog_file() {
  local s_dir="$1"
  local state_dir="${2:-${STATE_DIR:-${PELAGO_STATE_DIR:-/tmp}/pelago}}"
  printf '%s/staging/%s.catalog' "${state_dir}" "$(pelago_stage_catalog_key "${s_dir}")"
}

pelago_stage_catalog_load() {
  local s_dir="$1"
  local cat_file
  cat_file="$(pelago_stage_catalog_file "${s_dir}")"

  declare -gA STAGE_CAT_SIZE=()
  declare -gA STAGE_CAT_MTIME=()
  declare -gA STAGE_CAT_DISKS=()
  declare -gA STAGE_CAT_SYNCED=()
  declare -gA STAGE_CAT_ORIGIN=()
  declare -gA STAGE_CAT_ALIVE=()
  declare -ga STAGE_CAT_KEYS=()

  [[ -f "${cat_file}" ]] || return 0
  local line rel sz mt dks sy orig
  while IFS= read -r line || [[ -n "${line}" ]]; do
    [[ -n "${line}" && "${line}" != \#* ]] || continue
    IFS=$'\t' read -r rel sz mt dks sy orig <<< "${line}"
    [[ -n "${rel}" && "${sz}" =~ ^[0-9]+$ && "${mt}" =~ ^[0-9]+$ && "${sy}" =~ ^[0-9]+$ ]] || continue
    [[ -n "${orig:-}" ]] || orig="write"
    if [[ -z "${STAGE_CAT_ALIVE[${rel}]+_}" ]]; then
      STAGE_CAT_KEYS+=("${rel}")
    fi
    STAGE_CAT_SIZE["${rel}"]="${sz}"
    STAGE_CAT_MTIME["${rel}"]="${mt}"
    STAGE_CAT_DISKS["${rel}"]="${dks:-}"
    STAGE_CAT_SYNCED["${rel}"]="${sy}"
    STAGE_CAT_ORIGIN["${rel}"]="${orig}"
    STAGE_CAT_ALIVE["${rel}"]=1
  done < "${cat_file}"
}

pelago_stage_catalog_save() {
  local s_dir="$1"
  [[ "${PELAGO_SIMULATE:-0}" == "1" ]] && return 0

  local cat_file cat_dir tmp_cf k
  cat_file="$(pelago_stage_catalog_file "${s_dir}")"
  cat_dir="$(dirname "${cat_file}")"
  mkdir -p "${cat_dir}" || return 1

  tmp_cf="${cat_file}.tmp.$$"
  {
    printf '# pelago-stage-catalog v1 dir=%s\n' "${s_dir}"
    for k in "${STAGE_CAT_KEYS[@]}"; do
      [[ "${STAGE_CAT_ALIVE[${k}]:-0}" == "1" ]] || continue
      printf '%s\t%s\t%s\t%s\t%s\t%s\n' \
        "${k}" \
        "${STAGE_CAT_SIZE[${k}]:-0}" \
        "${STAGE_CAT_MTIME[${k}]:-0}" \
        "${STAGE_CAT_DISKS[${k}]:-}" \
        "${STAGE_CAT_SYNCED[${k}]:-0}" \
        "${STAGE_CAT_ORIGIN[${k}]:-write}"
    done
  } > "${tmp_cf}" 2>/dev/null || { rm -f "${tmp_cf}" 2>/dev/null || true; return 1; }
  chmod 0644 "${tmp_cf}" 2>/dev/null || true
  mv -f "${tmp_cf}" "${cat_file}" || { rm -f "${tmp_cf}" 2>/dev/null || true; return 1; }
}

pelago_escape_find_pat() {
  local s="$1"
  s="${s//\\/\\\\}"
  s="${s//\*/\\*}"
  s="${s//\?/\\?}"
  s="${s//\[/\\[}"
  s="${s//\]/\\]}"
  printf '%s' "${s}"
}

pelago_fd_is_writable() {
  local pid="$1" fd="$2" flags_line=""
  flags_line="$(awk '/^flags:/ {print $2; exit}' "/proc/${pid}/fdinfo/${fd}" 2>/dev/null || true)"
  [[ "${flags_line}" =~ ^[0-7]+$ ]] || return 1
  (( (8#${flags_line} & 3) != 0 ))
}

pelago_staging_file_has_open_writer() {
  local abs_file="$1"
  local canon esc_a esc_c find_args=() fd_link pid fd
  esc_a="$(pelago_escape_find_pat "${abs_file}")"
  find_args=(-lname "${esc_a}")
  canon="$(readlink -f -- "${abs_file}" 2>/dev/null || printf '%s' "${abs_file}")"
  if [[ "${canon}" != "${abs_file}" ]]; then
    esc_c="$(pelago_escape_find_pat "${canon}")"
    find_args+=(-o -lname "${esc_c}")
  fi
  while IFS= read -r -d '' fd_link; do
    [[ -n "${fd_link}" ]] || continue
    pid="${fd_link#/proc/}"
    fd="${pid#*/fd/}"
    pid="${pid%%/fd/*}"
    pelago_fd_is_writable "${pid}" "${fd}" && return 0
  done < <(find /proc/[0-9]*/fd \( "${find_args[@]}" \) -print0 2>/dev/null || true)
  return 1
}

pelago_pool_lock_file() {
  local pname="$1"
  local pool_lock_dir="/run/lock"
  if [[ -n "${PELAGO_STATE_DIR:-}" ]]; then
    pool_lock_dir="${PELAGO_STATE_DIR}"
  elif [[ ! -w "${pool_lock_dir}" ]]; then
    pool_lock_dir="/tmp"
  fi
  printf '%s/pelago-pool-%s.lock' "${pool_lock_dir}" "${pname}"
}

pelago_list_pools() {
  pelago_init_paths
  [[ -d "${PELAGO_POOL_DIR}" ]] || return 0
  local f
  shopt -s nullglob
  for f in "${PELAGO_POOL_DIR}"/*.conf; do
    [[ -f "${f}" ]] || continue
    basename "${f}" .conf
  done
  shopt -u nullglob
}

pelago_resolve_pool() {
  pelago_init_paths
  local requested="${1:-}"

  if [[ -n "${requested}" ]]; then
    if [[ "${requested}" == */* || "${requested}" == *.conf ]]; then
      if [[ -f "${requested}" ]]; then
        PELAGO_RESOLVED_POOL_CONF="$(cd "$(dirname "${requested}")" && pwd)/$(basename "${requested}")"
        PELAGO_RESOLVED_POOL="$(basename "${PELAGO_RESOLVED_POOL_CONF}" .conf)"
        return 0
      fi
      echo "ERROR: Pool configuration file not found: ${requested}" >&2
      return 1
    fi
    local candidate="${PELAGO_POOL_DIR}/${requested}.conf"
    if [[ ! -f "${candidate}" ]]; then
      echo "ERROR: Pool '${requested}' not found (expected ${candidate})." >&2
      local avail
      avail="$(pelago_list_pools | tr '\n' ' ')"
      if [[ -n "${avail}" ]]; then
        echo "Available pools: ${avail}" >&2
      fi
      echo "Guidance: Create it with 'sudo pelago pool init ${requested}'." >&2
      return 1
    fi
    PELAGO_RESOLVED_POOL_CONF="${candidate}"
    PELAGO_RESOLVED_POOL="${requested}"
    return 0
  fi

  local pools=()
  mapfile -t pools < <(pelago_list_pools)
  if (( ${#pools[@]} == 0 )); then
    echo "ERROR: No pools configured in ${PELAGO_POOL_DIR}." >&2
    echo "Guidance: Create one with 'sudo pelago pool init <pool>'." >&2
    return 1
  elif (( ${#pools[@]} > 1 )); then
    echo "ERROR: Multiple pools configured (${pools[*]}); please specify <pool>." >&2
    return 1
  fi

  PELAGO_RESOLVED_POOL="${pools[0]}"
  PELAGO_RESOLVED_POOL_CONF="${PELAGO_POOL_DIR}/${pools[0]}.conf"
  return 0
}

pelago_load_pool() {
  pelago_resolve_pool "${1:-}" || return 1

  unset POOL_NAME DISK_MOUNT_BASE DISK_LABEL_PREFIX EXT4_MKFS_ARGS
  VAULT_DISKS=()
  CORDONED_DISKS=()
  DRAINED_DISKS=()
  REMOVING_DISKS=()
  POOL_STAGING_PATHS=()
  POOL_MIRROR_PATHS=()

  POOL_CONF_FILE="${PELAGO_RESOLVED_POOL_CONF}"
  # shellcheck source=/dev/null
  source "${POOL_CONF_FILE}"

  POOL_NAME="${POOL_NAME:-${PELAGO_RESOLVED_POOL}}"
  if [[ ! "${POOL_NAME}" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "ERROR: Invalid POOL_NAME='${POOL_NAME}' (allowed: [a-zA-Z0-9_-])." >&2
    return 1
  fi
  DISK_MOUNT_BASE="${DISK_MOUNT_BASE:-/mnt/${POOL_NAME}-disks}"
  DISK_LABEL_PREFIX="${DISK_LABEL_PREFIX:-pelago-${POOL_NAME}-}"
  EXT4_MKFS_ARGS="${EXT4_MKFS_ARGS:--m 0}"
  local ps
  for ps in "${POOL_STAGING_PATHS[@]}"; do
    if ! pelago_split_stage_entry "${ps}"; then
      echo "ERROR: Invalid POOL_STAGING_PATHS entry '${ps}' in ${POOL_CONF_FILE} (expected '</abs/path>[:<ttl>]')." >&2
      return 1
    fi
  done
  local pm
  for pm in "${POOL_MIRROR_PATHS[@]}"; do
    if ! pelago_split_mirror_entry "${pm}"; then
      echo "ERROR: Invalid POOL_MIRROR_PATHS entry '${pm}' in ${POOL_CONF_FILE} (expected '</abs/path>[:<k=v,...>]')." >&2
      return 1
    fi
  done
  return 0
}

# List all configured vault names that belong to pool $1
pelago_vaults_in_pool() {
  local target_pool="$1"
  pelago_init_paths
  [[ -d "${PELAGO_CONF_DIR}" ]] || return 0
  local f vname vpool
  shopt -s nullglob
  for f in "${PELAGO_CONF_DIR}"/*.conf; do
    [[ -f "${f}" ]] || continue
    vname="$(basename "${f}" .conf)"
    vpool="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${DISK_POOL:-}"' _ "${f}")"
    if [[ "${vpool}" == "${target_pool}" ]]; then
      printf '%s\n' "${vname}"
    fi
  done
  shopt -u nullglob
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
# Accepts optional vault name (empty = use PELAGO_CONF or auto-select if single vault exists).
pelago_resolve_vault() {
  pelago_init_paths
  local requested="${1:-}"

  if [[ -n "${PELAGO_CONF:-}" ]]; then
    local _pc_base
    _pc_base="$(basename "${PELAGO_CONF}" .conf)"
    if [[ -z "${requested}" || "${requested}" == "${PELAGO_CONF}" || "${requested}" == "${_pc_base}" ]]; then
      if [[ ! -f "${PELAGO_CONF}" ]]; then
        echo "ERROR: Configuration file not found: ${PELAGO_CONF}" >&2
        return 1
      fi
      PELAGO_RESOLVED_CONF="$(cd "$(dirname "${PELAGO_CONF}")" && pwd)/$(basename "${PELAGO_CONF}")"
      PELAGO_RESOLVED_VAULT="${requested:-${_pc_base}}"
      return 0
    fi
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
  unset DISK_POOL POOL_NAME POOL_CONF_FILE ALLOW_MIXED_STRATEGIES
  unset BRANCH_SUBDIR DISK_LABEL_PREFIX EXT4_MKFS_ARGS MERGERFS_OPTIONS
  unset BALANCE_STRATEGY CACHE_MODE EXTRA_MOUNT_OPTIONS
  unset PELAGO_CREATE_POLICY PELAGO_MOUNT_OPTIONS
  unset MIN_FREE_GIB MIN_FREE_BYTES REBALANCE_ENABLED REBALANCE_THRESHOLD_GIB
  unset REBALANCE_THRESHOLD_BYTES REBALANCE_HYSTERESIS_BYTES REPLICATION
  unset REBALANCE_PRIORITY REBALANCE_SCOPE ALLOW_MIXED_STRATEGIES
  unset USE_POOL_STAGING USE_POOL_MIRROR STAGING_TTL STAGING_SCRATCH_TTL STAGING_HIGH_WATER_PCT RECONCILE_PARALLEL RECONCILE_LOG_QUIET_AFTER
  unset DROP_CACHE_ON_CLOSE STAGING_WARM_RETENTION STAGING_WARM_ACTIVE STAGING_MIN_FREE
  unset PELAGO_VAULT_STAGE_MINFREE_BYTES STAGING_LOW_WATER_PCT STAGING_SYNC_DELAY STAGING_SYNC_DELAY_SEC
  unset STAGING_WARM_MAX_AGE STAGING_WARM_MAX_AGE_SEC STAGING_BACKFILL_MAX_PCT
  unset STAGING_BACKFILL_MAX_FILE_SIZE STAGING_BACKFILL_MAX_FILE_BYTES
  unset STAGING_BACKFILL_PER_PASS STAGING_BACKFILL_PER_PASS_BYTES
  unset COLOCATE_DEPTH INCLUDE_GLOB EXCLUDE_GLOB CHIA_BIN
  VAULT_DISKS=()
  COLOCATE_RULES=()
  MIGRATION_SOURCES=()
  SEED_PATHS=()
  EXTRA_RO_BRANCHES=()
  POOL_MIRROR_PATHS=()
  MIRROR_PATHS=()
  POOL_MIRROR_ACTIVE=0
  MIRROR_DESTS=()
  MIRROR_ROOTS=()
  MIRROR_SCOPES=()
  MIRROR_TRANSIENT=()
  MIRROR_MODES=()
  MIRROR_IDS=()
  MIRROR_MINFREE_B=()
  MIRROR_MINFREE_RAWS=()
  MIRROR_MAXDEL_PCT=()
  MIRROR_STALE_SEC=()
  MIRROR_STALE_RAWS=()
  MIRROR_INCLUDES=()
  MIRROR_REQ_MOUNT=()
  POOL_STAGING_PATHS=()
  STAGING_PATHS=()
  STAGING_DIRS=()
  STAGING_TTLS=()
  STAGING_ROOTS=()
  STAGING_SCOPES=()
  STAGING_MINFREE_B=()
  STAGING_HW_PCT=()
  STAGING_LW_PCT=()
  STAGING_BACKFILL_SEC=()
  STAGING_BACKFILL_PCT=()
  STAGING_BRANCHES=()
  POOL_STAGING_ACTIVE=0
  RO_BRANCHES=()
  NC_BRANCHES=()
  DRAINED_BRANCHES=()
  RO_BRANCH_MISSING=0
  CORDONED_DISKS=()
  DRAINED_DISKS=()
  REMOVING_DISKS=()

  CONF_FILE="${PELAGO_RESOLVED_CONF}"
  # shellcheck source=/dev/null
  source "${CONF_FILE}"

  VAULT_NAME="${VAULT_NAME:-${PELAGO_RESOLVED_VAULT}}"
  if [[ ! "${VAULT_NAME}" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "ERROR: Invalid VAULT_NAME='${VAULT_NAME}' (allowed: [a-zA-Z0-9_-])." >&2
    return 1
  fi

  DISK_POOL="${DISK_POOL:-}"
  ALLOW_MIXED_STRATEGIES="${ALLOW_MIXED_STRATEGIES:-0}"

  if [[ -n "${DISK_POOL}" ]]; then
    if (( ${#VAULT_DISKS[@]} > 0 )); then
      echo "ERROR: Vault '${VAULT_NAME}' references DISK_POOL='${DISK_POOL}' and must not also define VAULT_DISKS." >&2
      echo "Guidance: Define physical drives in ${PELAGO_POOL_DIR}/${DISK_POOL}.conf, or unset DISK_POOL for a standalone vault." >&2
      return 1
    fi
    if [[ -n "${DISK_MOUNT_BASE:-}" ]]; then
      echo "ERROR: Vault '${VAULT_NAME}' references DISK_POOL='${DISK_POOL}' and must not also set DISK_MOUNT_BASE." >&2
      echo "Guidance: DISK_MOUNT_BASE is owned by ${PELAGO_POOL_DIR}/${DISK_POOL}.conf." >&2
      return 1
    fi
    pelago_resolve_pool "${DISK_POOL}" || return 1
    POOL_CONF_FILE="${PELAGO_RESOLVED_POOL_CONF}"
    # shellcheck source=/dev/null
    source "${POOL_CONF_FILE}"
    POOL_NAME="${POOL_NAME:-${PELAGO_RESOLVED_POOL}}"
    DISK_MOUNT_BASE="${DISK_MOUNT_BASE:-/mnt/${POOL_NAME}-disks}"
    DISK_LABEL_PREFIX="${DISK_LABEL_PREFIX:-pelago-${POOL_NAME}-}"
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

  if [[ -n "${DISK_POOL}" ]]; then
    local sibling sibling_conf sibling_sub
    while IFS= read -r sibling; do
      [[ -n "${sibling}" && "${sibling}" != "${VAULT_NAME}" ]] || continue
      sibling_conf="${PELAGO_CONF_DIR}/${sibling}.conf"
      [[ -f "${sibling_conf}" ]] || continue
      sibling_sub="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${BRANCH_SUBDIR:-data}"' _ "${sibling_conf}")"
      sibling_sub="$(pelago_normalize_relpath "${sibling_sub}")"
      if [[ "${sibling_sub}" == "${BRANCH_SUBDIR}" ]]; then
        echo "ERROR: Vault '${VAULT_NAME}' and vault '${sibling}' both use BRANCH_SUBDIR='${BRANCH_SUBDIR}' on DISK_POOL='${DISK_POOL}'." >&2
        echo "Guidance: Set distinct BRANCH_SUBDIR values in ${CONF_FILE} and ${sibling_conf} (e.g., '${VAULT_NAME}' and '${sibling}')." >&2
        return 1
      fi
    done < <(pelago_vaults_in_pool "${DISK_POOL}")
  fi

  COLOCATE_DEPTH="${COLOCATE_DEPTH:-1}"
  INCLUDE_GLOB="${INCLUDE_GLOB:-*}"
  EXCLUDE_GLOB="${EXCLUDE_GLOB:-*.tmp}"

  MIN_FREE_GIB="${MIN_FREE_GIB:-50}"
  REBALANCE_ENABLED="${REBALANCE_ENABLED:-1}"
  REBALANCE_THRESHOLD_GIB="${REBALANCE_THRESHOLD_GIB:-100}"
  REBALANCE_PRIORITY="${REBALANCE_PRIORITY:-50}"
  if [[ ! "${REBALANCE_PRIORITY}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: Invalid REBALANCE_PRIORITY='${REBALANCE_PRIORITY}' in ${CONF_FILE} (must be integer >= 0)." >&2
    return 1
  fi
  REBALANCE_SCOPE="${REBALANCE_SCOPE:-auto}"
  case "${REBALANCE_SCOPE}" in
    auto|pool|vault|yield) ;;
    *)
      echo "ERROR: Invalid REBALANCE_SCOPE='${REBALANCE_SCOPE}' in ${CONF_FILE} (expected: auto, pool, vault, yield)." >&2
      return 1
      ;;
  esac
  REPLICATION="${REPLICATION:-1}"
  if [[ ! "${REPLICATION}" =~ ^-?[0-9]+$ ]] || (( REPLICATION < -1 )); then
    echo "ERROR: Invalid REPLICATION='${REPLICATION}' in ${CONF_FILE} (must be integer >= -1)." >&2
    return 1
  fi
  local c_slot d_slot
  for c_slot in "${CORDONED_DISKS[@]}"; do
    for d_slot in "${DRAINED_DISKS[@]}"; do
      if [[ "${c_slot}" == "${d_slot}" ]]; then
        echo "ERROR: Disk slot '${c_slot}' cannot be both cordoned and drained." >&2
        return 1
      fi
    done
  done
  if (( ${#SEED_PATHS[@]} == 0 && ${#EXTRA_RO_BRANCHES[@]} > 0 )); then
    SEED_PATHS=("${EXTRA_RO_BRANCHES[@]}")
  fi
  EXTRA_RO_BRANCHES=("${SEED_PATHS[@]}")

  local ro_p
  for ro_p in "${SEED_PATHS[@]}"; do
    if [[ "${ro_p}" != /* || "${ro_p}" == *:* || "${ro_p}" == *=* ]]; then
      echo "ERROR: Invalid SEED_PATHS entry '${ro_p}' in ${CONF_FILE} (must be an absolute path without ':' or '=')." >&2
      return 1
    fi
  done
  USE_POOL_MIRROR="${USE_POOL_MIRROR:-auto}"
  case "${USE_POOL_MIRROR}" in
    auto|1|0) ;;
    *)
      echo "ERROR: Invalid USE_POOL_MIRROR='${USE_POOL_MIRROR}' in ${CONF_FILE} (expected: auto, 1, 0)." >&2
      return 1
      ;;
  esac
  POOL_MIRROR_ACTIVE=0
  if [[ -n "${DISK_POOL:-}" ]]; then
    if [[ "${USE_POOL_MIRROR}" == "1" ]] || { [[ "${USE_POOL_MIRROR}" == "auto" ]] && (( REPLICATION >= 1 )); }; then
      POOL_MIRROR_ACTIVE=1
    fi
  fi

  local _all_mirror_paths=() mp sp
  _pelago_append_resolved_mirror() {
    local spec="$1" scope="$2" label="$3" cfile="$4"
    if ! pelago_split_mirror_entry "${spec}"; then
      echo "ERROR: Invalid ${label} entry '${spec}' in ${cfile} (expected '</abs/path>[:<k=v,...>]')." >&2
      return 1
    fi
    local m_root="${PELAGO_MIRROR_PATH}"
    local m_dest="${m_root}"
    if [[ "${scope}" == "pool" ]]; then
      m_dest="${m_root}/${BRANCH_SUBDIR}"
    fi
    if [[ -n "${VAULT_MOUNT:-}" && ( "${m_root}" == "${VAULT_MOUNT}" || "${m_dest}" == "${VAULT_MOUNT}" ) ]]; then
      echo "ERROR: ${label} entry '${spec}' cannot equal VAULT_MOUNT '${VAULT_MOUNT}'." >&2
      return 1
    fi
    if [[ -n "${DISK_MOUNT_BASE:-}" && ( "${m_root}" == "${DISK_MOUNT_BASE}" || "${m_root}" == "${DISK_MOUNT_BASE}/"* ) ]]; then
      echo "ERROR: ${label} entry '${spec}' cannot be inside pool disk base '${DISK_MOUNT_BASE}'." >&2
      return 1
    fi
    local sp_i
    for sp_i in "${SEED_PATHS[@]}"; do
      if [[ "${m_root}" == "${sp_i}" || "${m_dest}" == "${sp_i}" ]]; then
        echo "ERROR: ${label} entry '${spec}' cannot also be in SEED_PATHS." >&2
        return 1
      fi
    done

    local m_idx=-1 _mi
    for (( _mi = 0; _mi < ${#MIRROR_DESTS[@]}; _mi++ )); do
      if [[ "${MIRROR_DESTS[_mi]}" == "${m_dest}" ]]; then
        m_idx="${_mi}"
        break
      fi
    done
    if (( m_idx >= 0 )); then
      MIRROR_ROOTS[m_idx]="${m_root}"
      MIRROR_SCOPES[m_idx]="${scope}"
      MIRROR_TRANSIENT[m_idx]="${PELAGO_MIRROR_TRANSIENT}"
      MIRROR_MODES[m_idx]="${PELAGO_MIRROR_MODE}"
      MIRROR_IDS[m_idx]="${PELAGO_MIRROR_ID}"
      MIRROR_MINFREE_B[m_idx]="${PELAGO_MIRROR_MINFREE_BYTES}"
      MIRROR_MINFREE_RAWS[m_idx]="${PELAGO_MIRROR_MINFREE_RAW}"
      MIRROR_MAXDEL_PCT[m_idx]="${PELAGO_MIRROR_MAXDEL_PCT}"
      MIRROR_STALE_SEC[m_idx]="${PELAGO_MIRROR_STALE_SEC}"
      MIRROR_STALE_RAWS[m_idx]="${PELAGO_MIRROR_STALE_RAW}"
      MIRROR_INCLUDES[m_idx]="${PELAGO_MIRROR_INCLUDE}"
      MIRROR_REQ_MOUNT[m_idx]="${PELAGO_MIRROR_REQ_MOUNT}"
    else
      MIRROR_DESTS+=("${m_dest}")
      MIRROR_ROOTS+=("${m_root}")
      MIRROR_SCOPES+=("${scope}")
      MIRROR_TRANSIENT+=("${PELAGO_MIRROR_TRANSIENT}")
      MIRROR_MODES+=("${PELAGO_MIRROR_MODE}")
      MIRROR_IDS+=("${PELAGO_MIRROR_ID}")
      MIRROR_MINFREE_B+=("${PELAGO_MIRROR_MINFREE_BYTES}")
      MIRROR_MINFREE_RAWS+=("${PELAGO_MIRROR_MINFREE_RAW}")
      MIRROR_MAXDEL_PCT+=("${PELAGO_MIRROR_MAXDEL_PCT}")
      MIRROR_STALE_SEC+=("${PELAGO_MIRROR_STALE_SEC}")
      MIRROR_STALE_RAWS+=("${PELAGO_MIRROR_STALE_RAW}")
      MIRROR_INCLUDES+=("${PELAGO_MIRROR_INCLUDE}")
      MIRROR_REQ_MOUNT+=("${PELAGO_MIRROR_REQ_MOUNT}")
    fi
    return 0
  }

  for mp in "${POOL_MIRROR_PATHS[@]}"; do
    if ! pelago_split_mirror_entry "${mp}"; then
      echo "ERROR: Invalid POOL_MIRROR_PATHS entry '${mp}' in ${POOL_CONF_FILE}." >&2
      return 1
    fi
    _all_mirror_paths+=("${PELAGO_MIRROR_PATH}" "${PELAGO_MIRROR_PATH}/${BRANCH_SUBDIR}")
    if (( POOL_MIRROR_ACTIVE == 1 )); then
      _pelago_append_resolved_mirror "${mp}" "pool" "POOL_MIRROR_PATHS" "${POOL_CONF_FILE}" || return 1
    fi
  done
  for mp in "${MIRROR_PATHS[@]}"; do
    _pelago_append_resolved_mirror "${mp}" "vault" "MIRROR_PATHS" "${CONF_FILE}" || return 1
    _all_mirror_paths+=("${PELAGO_MIRROR_PATH}")
  done

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    if [[ -n "${PELAGO_SIM_REM_MIRROR:-}" ]]; then
      local _nm_dests=() _nm_roots=() _nm_scopes=() _nm_trans=() _nm_modes=() _nm_ids=()
      local _nm_mfb=() _nm_mfr=() _nm_mdp=() _nm_sts=() _nm_str=() _nm_inc=() _nm_rm=() _mi
      for (( _mi = 0; _mi < ${#MIRROR_DESTS[@]}; _mi++ )); do
        if [[ "${MIRROR_DESTS[_mi]}" == "${PELAGO_SIM_REM_MIRROR}" || "${MIRROR_ROOTS[_mi]}" == "${PELAGO_SIM_REM_MIRROR}" || "${MIRROR_DESTS[_mi]}" == "${PELAGO_SIM_REM_MIRROR}/${BRANCH_SUBDIR}" ]]; then
          continue
        fi
        _nm_dests+=("${MIRROR_DESTS[_mi]}")
        _nm_roots+=("${MIRROR_ROOTS[_mi]}")
        _nm_scopes+=("${MIRROR_SCOPES[_mi]}")
        _nm_trans+=("${MIRROR_TRANSIENT[_mi]}")
        _nm_modes+=("${MIRROR_MODES[_mi]}")
        _nm_ids+=("${MIRROR_IDS[_mi]}")
        _nm_mfb+=("${MIRROR_MINFREE_B[_mi]}")
        _nm_mfr+=("${MIRROR_MINFREE_RAWS[_mi]}")
        _nm_mdp+=("${MIRROR_MAXDEL_PCT[_mi]}")
        _nm_sts+=("${MIRROR_STALE_SEC[_mi]}")
        _nm_str+=("${MIRROR_STALE_RAWS[_mi]}")
        _nm_inc+=("${MIRROR_INCLUDES[_mi]}")
        _nm_rm+=("${MIRROR_REQ_MOUNT[_mi]}")
      done
      MIRROR_DESTS=("${_nm_dests[@]}")
      MIRROR_ROOTS=("${_nm_roots[@]}")
      MIRROR_SCOPES=("${_nm_scopes[@]}")
      MIRROR_TRANSIENT=("${_nm_trans[@]}")
      MIRROR_MODES=("${_nm_modes[@]}")
      MIRROR_IDS=("${_nm_ids[@]}")
      MIRROR_MINFREE_B=("${_nm_mfb[@]}")
      MIRROR_MINFREE_RAWS=("${_nm_mfr[@]}")
      MIRROR_MAXDEL_PCT=("${_nm_mdp[@]}")
      MIRROR_STALE_SEC=("${_nm_sts[@]}")
      MIRROR_STALE_RAWS=("${_nm_str[@]}")
      MIRROR_INCLUDES=("${_nm_inc[@]}")
      MIRROR_REQ_MOUNT=("${_nm_rm[@]}")
    fi
    if [[ -n "${PELAGO_SIM_ADD_MIRROR:-}" ]]; then
      local _sim_mscope="${PELAGO_SIM_ADD_MIRROR_SCOPE:-vault}"
      if [[ "${_sim_mscope}" != "pool" ]] || (( POOL_MIRROR_ACTIVE == 1 )); then
        _pelago_append_resolved_mirror "${PELAGO_SIM_ADD_MIRROR}" "${_sim_mscope}" "SIM_MIRROR" "${CONF_FILE}" || return 1
      fi
    fi
  fi

  DROP_CACHE_ON_CLOSE="${DROP_CACHE_ON_CLOSE:-1}"
  case "${DROP_CACHE_ON_CLOSE}" in
    1|0) ;;
    *)
      echo "ERROR: Invalid DROP_CACHE_ON_CLOSE='${DROP_CACHE_ON_CLOSE}' in ${CONF_FILE} (expected: 1, 0)." >&2
      return 1
      ;;
  esac

  STAGING_WARM_RETENTION="${STAGING_WARM_RETENTION:-auto}"
  case "${STAGING_WARM_RETENTION}" in
    auto|1|0) ;;
    *)
      echo "ERROR: Invalid STAGING_WARM_RETENTION='${STAGING_WARM_RETENTION}' in ${CONF_FILE} (expected: auto, 1, 0)." >&2
      return 1
      ;;
  esac
  STAGING_WARM_ACTIVE=0
  if (( REPLICATION >= 1 )) && [[ "${STAGING_WARM_RETENTION}" != "0" ]]; then
    STAGING_WARM_ACTIVE=1
  fi

  local _vault_hw_explicit=0 _vault_lw_explicit=0 _vault_mf_explicit=0 _vault_bf_explicit=0 _vault_bfp_explicit=0
  [[ -n "${STAGING_HIGH_WATER_PCT:-}" ]] && _vault_hw_explicit=1
  [[ -n "${STAGING_LOW_WATER_PCT:-}" ]] && _vault_lw_explicit=1
  [[ -n "${STAGING_MIN_FREE:-}" ]] && _vault_mf_explicit=1
  [[ -n "${STAGING_WARM_MAX_AGE:-}" ]] && _vault_bf_explicit=1
  [[ -n "${STAGING_BACKFILL_MAX_PCT:-}" ]] && _vault_bfp_explicit=1

  USE_POOL_STAGING="${USE_POOL_STAGING:-auto}"
  case "${USE_POOL_STAGING}" in
    auto|1|0) ;;
    *)
      echo "ERROR: Invalid USE_POOL_STAGING='${USE_POOL_STAGING}' in ${CONF_FILE} (expected: auto, 1, 0)." >&2
      return 1
      ;;
  esac
  STAGING_HIGH_WATER_PCT="${STAGING_HIGH_WATER_PCT:-75}"
  if [[ ! "${STAGING_HIGH_WATER_PCT}" =~ ^[0-9]+$ ]] || (( STAGING_HIGH_WATER_PCT < 1 || STAGING_HIGH_WATER_PCT > 100 )); then
    echo "ERROR: Invalid STAGING_HIGH_WATER_PCT='${STAGING_HIGH_WATER_PCT}' in ${CONF_FILE} (expected integer 1..100)." >&2
    return 1
  fi
  STAGING_LOW_WATER_PCT="${STAGING_LOW_WATER_PCT:-65}"
  if [[ ! "${STAGING_LOW_WATER_PCT}" =~ ^[0-9]+$ ]] || (( STAGING_LOW_WATER_PCT < 0 || STAGING_LOW_WATER_PCT > 100 )); then
    echo "ERROR: Invalid STAGING_LOW_WATER_PCT='${STAGING_LOW_WATER_PCT}' in ${CONF_FILE} (expected integer 0..100)." >&2
    return 1
  fi
  if (( STAGING_LOW_WATER_PCT > STAGING_HIGH_WATER_PCT )); then
    if (( _vault_lw_explicit == 0 )); then
      STAGING_LOW_WATER_PCT="${STAGING_HIGH_WATER_PCT}"
    else
      echo "ERROR: STAGING_LOW_WATER_PCT (${STAGING_LOW_WATER_PCT}) cannot exceed STAGING_HIGH_WATER_PCT (${STAGING_HIGH_WATER_PCT}) in ${CONF_FILE}." >&2
      return 1
    fi
  fi
  STAGING_MIN_FREE="${STAGING_MIN_FREE:-}"
  if [[ -n "${STAGING_MIN_FREE}" ]]; then
    if ! PELAGO_VAULT_STAGE_MINFREE_BYTES="$(pelago_parse_size_bytes "${STAGING_MIN_FREE}")"; then
      echo "ERROR: Invalid STAGING_MIN_FREE='${STAGING_MIN_FREE}' in ${CONF_FILE}." >&2
      return 1
    fi
  elif [[ -n "${MIN_FREE_BYTES:-}" ]]; then
    PELAGO_VAULT_STAGE_MINFREE_BYTES="${MIN_FREE_BYTES}"
  else
    PELAGO_VAULT_STAGE_MINFREE_BYTES=$(( MIN_FREE_GIB * 1024 * 1024 * 1024 ))
  fi
  local _vault_stage_minfree_b="${PELAGO_VAULT_STAGE_MINFREE_BYTES}"
  STAGING_SYNC_DELAY="${STAGING_SYNC_DELAY:-0}"
  if ! STAGING_SYNC_DELAY_SEC="$(pelago_parse_duration_seconds "${STAGING_SYNC_DELAY}")"; then
    echo "ERROR: Invalid STAGING_SYNC_DELAY='${STAGING_SYNC_DELAY}' in ${CONF_FILE}." >&2
    return 1
  fi
  STAGING_WARM_MAX_AGE="${STAGING_WARM_MAX_AGE:-}"
  STAGING_WARM_MAX_AGE_SEC=0
  if [[ -n "${STAGING_WARM_MAX_AGE}" ]]; then
    if ! STAGING_WARM_MAX_AGE_SEC="$(pelago_parse_duration_seconds "${STAGING_WARM_MAX_AGE}")"; then
      echo "ERROR: Invalid STAGING_WARM_MAX_AGE='${STAGING_WARM_MAX_AGE}' in ${CONF_FILE}." >&2
      return 1
    fi
  fi
  STAGING_BACKFILL_MAX_PCT="${STAGING_BACKFILL_MAX_PCT:-50}"
  if [[ ! "${STAGING_BACKFILL_MAX_PCT}" =~ ^[0-9]+$ ]] || (( STAGING_BACKFILL_MAX_PCT < 0 || STAGING_BACKFILL_MAX_PCT > 100 )); then
    echo "ERROR: Invalid STAGING_BACKFILL_MAX_PCT='${STAGING_BACKFILL_MAX_PCT}' in ${CONF_FILE} (expected integer 0..100)." >&2
    return 1
  fi
  STAGING_BACKFILL_MAX_FILE_SIZE="${STAGING_BACKFILL_MAX_FILE_SIZE:-25G}"
  if ! STAGING_BACKFILL_MAX_FILE_BYTES="$(pelago_parse_size_bytes "${STAGING_BACKFILL_MAX_FILE_SIZE}")"; then
    echo "ERROR: Invalid STAGING_BACKFILL_MAX_FILE_SIZE='${STAGING_BACKFILL_MAX_FILE_SIZE}' in ${CONF_FILE}." >&2
    return 1
  fi
  STAGING_BACKFILL_PER_PASS="${STAGING_BACKFILL_PER_PASS:-50G}"
  if ! STAGING_BACKFILL_PER_PASS_BYTES="$(pelago_parse_size_bytes "${STAGING_BACKFILL_PER_PASS}")"; then
    echo "ERROR: Invalid STAGING_BACKFILL_PER_PASS='${STAGING_BACKFILL_PER_PASS}' in ${CONF_FILE}." >&2
    return 1
  fi
  STAGING_TTL="${STAGING_TTL:-}"
  if [[ -n "${STAGING_TTL}" ]] && ! pelago_parse_duration_seconds "${STAGING_TTL}" >/dev/null; then
    echo "ERROR: Invalid STAGING_TTL='${STAGING_TTL}' in ${CONF_FILE}." >&2
    return 1
  fi
  STAGING_SCRATCH_TTL="${STAGING_SCRATCH_TTL:-24h}"
  if ! pelago_parse_duration_seconds "${STAGING_SCRATCH_TTL}" >/dev/null; then
    echo "ERROR: Invalid STAGING_SCRATCH_TTL='${STAGING_SCRATCH_TTL}' in ${CONF_FILE}." >&2
    return 1
  fi
  RECONCILE_PARALLEL="${RECONCILE_PARALLEL:-auto}"
  if [[ "${RECONCILE_PARALLEL}" != "auto" ]] && { [[ ! "${RECONCILE_PARALLEL}" =~ ^[0-9]+$ ]] || (( RECONCILE_PARALLEL < 1 || RECONCILE_PARALLEL > 32 )); }; then
    echo "ERROR: Invalid RECONCILE_PARALLEL='${RECONCILE_PARALLEL}' in ${CONF_FILE} (expected 'auto' or integer 1..32)." >&2
    return 1
  fi
  RECONCILE_LOG_QUIET_AFTER="${RECONCILE_LOG_QUIET_AFTER:-15m}"
  case "${RECONCILE_LOG_QUIET_AFTER,,}" in
    off|never) ;;
    *)
      if ! pelago_parse_duration_seconds "${RECONCILE_LOG_QUIET_AFTER}" >/dev/null; then
        echo "ERROR: Invalid RECONCILE_LOG_QUIET_AFTER='${RECONCILE_LOG_QUIET_AFTER}' in ${CONF_FILE} (expected duration e.g. 15m, 1h, or 'off')." >&2
        return 1
      fi
      ;;
  esac

  POOL_STAGING_ACTIVE=0
  if [[ -n "${DISK_POOL:-}" ]]; then
    if [[ "${USE_POOL_STAGING}" == "1" ]] || { [[ "${USE_POOL_STAGING}" == "auto" ]] && (( REPLICATION <= 1 )); }; then
      POOL_STAGING_ACTIVE=1
    fi
  fi

  STAGING_DIRS=()
  STAGING_TTLS=()
  STAGING_ROOTS=()
  STAGING_SCOPES=()
  STAGING_MINFREE_B=()
  STAGING_HW_PCT=()
  STAGING_LW_PCT=()
  STAGING_BACKFILL_SEC=()
  STAGING_BACKFILL_PCT=()
  local _s_entry _s_dir
  declare -A _seen_stage_dirs=()

  _pelago_append_stage_dir() {
    local scope="$1" s_root="$2" s_dir="$3"
    [[ -z "${_seen_stage_dirs[${s_dir}]:-}" ]] || return 0
    _seen_stage_dirs["${s_dir}"]=1

    local eff_ttl="${PELAGO_STAGE_TTL_SEC}"
    local eff_mf="${_vault_stage_minfree_b}"
    local eff_hw="${STAGING_HIGH_WATER_PCT}"
    local eff_lw="${STAGING_LOW_WATER_PCT}"
    local eff_bf_sec="${STAGING_WARM_MAX_AGE_SEC}"
    local eff_bf_pct="${STAGING_BACKFILL_MAX_PCT}"

    if [[ "${scope}" == "pool" ]]; then
      [[ -n "${STAGING_TTL}" ]] && eff_ttl="$(pelago_parse_duration_seconds "${STAGING_TTL}")"
      (( _vault_mf_explicit == 0 && PELAGO_STAGE_MINFREE_BYTES >= 0 )) && eff_mf="${PELAGO_STAGE_MINFREE_BYTES}"
      (( _vault_hw_explicit == 0 )) && [[ -n "${PELAGO_STAGE_HIGH_WATER_PCT}" ]] && eff_hw="${PELAGO_STAGE_HIGH_WATER_PCT}"
      (( _vault_lw_explicit == 0 )) && [[ -n "${PELAGO_STAGE_LOW_WATER_PCT}" ]] && eff_lw="${PELAGO_STAGE_LOW_WATER_PCT}"
      (( _vault_bf_explicit == 0 && PELAGO_STAGE_BACKFILL_SEC >= 0 )) && eff_bf_sec="${PELAGO_STAGE_BACKFILL_SEC}"
      (( _vault_bfp_explicit == 0 )) && [[ -n "${PELAGO_STAGE_BACKFILL_PCT}" ]] && eff_bf_pct="${PELAGO_STAGE_BACKFILL_PCT}"
    else
      (( PELAGO_STAGE_MINFREE_BYTES >= 0 )) && eff_mf="${PELAGO_STAGE_MINFREE_BYTES}"
      [[ -n "${PELAGO_STAGE_HIGH_WATER_PCT}" ]] && eff_hw="${PELAGO_STAGE_HIGH_WATER_PCT}"
      [[ -n "${PELAGO_STAGE_LOW_WATER_PCT}" ]] && eff_lw="${PELAGO_STAGE_LOW_WATER_PCT}"
      (( PELAGO_STAGE_BACKFILL_SEC >= 0 )) && eff_bf_sec="${PELAGO_STAGE_BACKFILL_SEC}"
      [[ -n "${PELAGO_STAGE_BACKFILL_PCT}" ]] && eff_bf_pct="${PELAGO_STAGE_BACKFILL_PCT}"
    fi
    (( eff_lw > eff_hw )) && eff_lw="${eff_hw}"

    STAGING_DIRS+=("${s_dir}")
    STAGING_TTLS+=("${eff_ttl}")
    STAGING_ROOTS+=("${s_root}")
    STAGING_SCOPES+=("${scope}")
    STAGING_MINFREE_B+=("${eff_mf}")
    STAGING_HW_PCT+=("${eff_hw}")
    STAGING_LW_PCT+=("${eff_lw}")
    STAGING_BACKFILL_SEC+=("${eff_bf_sec}")
    STAGING_BACKFILL_PCT+=("${eff_bf_pct}")
  }

  if (( POOL_STAGING_ACTIVE == 1 )); then
    for _s_entry in "${POOL_STAGING_PATHS[@]}"; do
      if ! pelago_split_stage_entry "${_s_entry}"; then
        echo "ERROR: Invalid POOL_STAGING_PATHS entry '${_s_entry}' in ${POOL_CONF_FILE}." >&2
        return 1
      fi
      _s_dir="${PELAGO_STAGE_PATH}/${BRANCH_SUBDIR}"
      for sp in "${_all_mirror_paths[@]}"; do
        if [[ "${_s_dir}" == "${sp}" || "${PELAGO_STAGE_PATH}" == "${sp}" ]]; then
          echo "ERROR: POOL_STAGING_PATHS entry '${_s_entry}' cannot collide with mirror path '${sp}'." >&2
          return 1
        fi
      done
      _pelago_append_stage_dir "pool" "${PELAGO_STAGE_PATH}" "${_s_dir}"
    done
  fi
  for _s_entry in "${STAGING_PATHS[@]}"; do
    if ! pelago_split_stage_entry "${_s_entry}"; then
      echo "ERROR: Invalid STAGING_PATHS entry '${_s_entry}' in ${CONF_FILE} (expected '</abs/path>[:<ttl>]')." >&2
      return 1
    fi
    _s_dir="${PELAGO_STAGE_PATH}"
    if [[ -n "${VAULT_MOUNT:-}" && "${_s_dir}" == "${VAULT_MOUNT}" ]]; then
      echo "ERROR: STAGING_PATHS entry '${_s_dir}' cannot equal VAULT_MOUNT." >&2
      return 1
    fi
    if [[ -n "${DISK_MOUNT_BASE:-}" && ( "${_s_dir}" == "${DISK_MOUNT_BASE}" || "${_s_dir}" == "${DISK_MOUNT_BASE}/"* ) ]]; then
      echo "ERROR: STAGING_PATHS entry '${_s_dir}' cannot be inside pool disk base '${DISK_MOUNT_BASE}'." >&2
      return 1
    fi
    for sp in "${SEED_PATHS[@]}" "${_all_mirror_paths[@]}"; do
      if [[ "${_s_dir}" == "${sp}" ]]; then
        echo "ERROR: STAGING_PATHS entry '${_s_dir}' cannot collide with SEED_PATHS or MIRROR_PATHS." >&2
        return 1
      fi
    done
    _pelago_append_stage_dir "vault" "${_s_dir}" "${_s_dir}"
  done

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    if [[ -n "${PELAGO_SIM_REM_STAGE:-}" ]]; then
      local _new_sd=() _new_st=() _new_sr=() _new_sc=() _new_smf=() _new_shw=() _new_slw=() _new_sbf=() _new_sbfp=() _idx_s
      for (( _idx_s = 0; _idx_s < ${#STAGING_DIRS[@]}; _idx_s++ )); do
        if [[ "${STAGING_DIRS[_idx_s]}" != "${PELAGO_SIM_REM_STAGE}" && "${STAGING_DIRS[_idx_s]}" != "${PELAGO_SIM_REM_STAGE}/${BRANCH_SUBDIR}" ]]; then
          _new_sd+=("${STAGING_DIRS[_idx_s]}")
          _new_st+=("${STAGING_TTLS[_idx_s]}")
          _new_sr+=("${STAGING_ROOTS[_idx_s]}")
          _new_sc+=("${STAGING_SCOPES[_idx_s]}")
          _new_smf+=("${STAGING_MINFREE_B[_idx_s]}")
          _new_shw+=("${STAGING_HW_PCT[_idx_s]}")
          _new_slw+=("${STAGING_LW_PCT[_idx_s]}")
          _new_sbf+=("${STAGING_BACKFILL_SEC[_idx_s]}")
          _new_sbfp+=("${STAGING_BACKFILL_PCT[_idx_s]}")
        fi
      done
      STAGING_DIRS=("${_new_sd[@]}")
      STAGING_TTLS=("${_new_st[@]}")
      STAGING_ROOTS=("${_new_sr[@]}")
      STAGING_SCOPES=("${_new_sc[@]}")
      STAGING_MINFREE_B=("${_new_smf[@]}")
      STAGING_HW_PCT=("${_new_shw[@]}")
      STAGING_LW_PCT=("${_new_slw[@]}")
      STAGING_BACKFILL_SEC=("${_new_sbf[@]}")
      STAGING_BACKFILL_PCT=("${_new_sbfp[@]}")
    fi
    if [[ -n "${PELAGO_SIM_ADD_STAGE:-}" ]] && pelago_split_stage_entry "${PELAGO_SIM_ADD_STAGE}"; then
      _pelago_append_stage_dir "vault" "${PELAGO_STAGE_PATH}" "${PELAGO_STAGE_PATH}"
    fi
  fi
  CACHE_MODE="${CACHE_MODE:-partial}"
  EXTRA_MOUNT_OPTIONS="${EXTRA_MOUNT_OPTIONS:-}"

  case "${CACHE_MODE}" in
    off|partial|full|auto-full|per-process) ;;
    *)
      echo "ERROR: Invalid CACHE_MODE='${CACHE_MODE}' in ${CONF_FILE} (expected: off, partial, full, auto-full, per-process)." >&2
      return 1
      ;;
  esac

  pelago_validate_colocate_config || return 1

  # Infer BALANCE_STRATEGY from legacy MERGERFS_OPTIONS if BALANCE_STRATEGY is unset
  if [[ -z "${BALANCE_STRATEGY:-}" && -n "${MERGERFS_OPTIONS:-}" ]]; then
    case ",${MERGERFS_OPTIONS}," in
      *,category.create=pfrd,*|*,category.create=msppfrd,*|*,category.create=eppfrd,*)
        BALANCE_STRATEGY="equal-used-pct"
        ;;
      *,category.create=lus,*|*,category.create=msplus,*|*,category.create=eplus,*)
        BALANCE_STRATEGY="equal-used"
        ;;
      *,category.create=lfs,*|*,category.create=msplfs,*|*,category.create=eplfs,*)
        BALANCE_STRATEGY="pack"
        ;;
      *)
        BALANCE_STRATEGY="equal-free"
        ;;
    esac
  fi
  BALANCE_STRATEGY="${BALANCE_STRATEGY:-equal-free}"

  local has_colocate=0
  if (( COLOCATE_DEPTH > 0 || ${#NORM_RULE_PREFIXES[@]} > 0 )); then
    has_colocate=1
  fi

  case "${BALANCE_STRATEGY}" in
    equal-free)
      if (( has_colocate == 1 )); then PELAGO_CREATE_POLICY="mspmfs"; else PELAGO_CREATE_POLICY="mfs"; fi
      ;;
    equal-used-pct)
      if (( has_colocate == 1 )); then PELAGO_CREATE_POLICY="msppfrd"; else PELAGO_CREATE_POLICY="pfrd"; fi
      ;;
    equal-used)
      if (( has_colocate == 1 )); then PELAGO_CREATE_POLICY="msplus"; else PELAGO_CREATE_POLICY="lus"; fi
      ;;
    pack)
      if (( has_colocate == 1 )); then PELAGO_CREATE_POLICY="msplfs"; else PELAGO_CREATE_POLICY="lfs"; fi
      ;;
    *)
      echo "ERROR: Invalid BALANCE_STRATEGY='${BALANCE_STRATEGY}' in ${CONF_FILE} (expected: equal-free, equal-used-pct, equal-used, pack)." >&2
      return 1
      ;;
  esac

  if (( ${#STAGING_DIRS[@]} > 0 )); then
    PELAGO_CREATE_POLICY="ff"
  fi

  if [[ -n "${MERGERFS_OPTIONS:-}" ]]; then
    PELAGO_MOUNT_OPTIONS="${MERGERFS_OPTIONS//@VAULT_NAME@/${VAULT_NAME}}"
  else
    local _drop_cache_opt="true"
    [[ "${DROP_CACHE_ON_CLOSE}" == "0" ]] && _drop_cache_opt="false"
    PELAGO_MOUNT_OPTIONS="cache.files=${CACHE_MODE},dropcacheonclose=${_drop_cache_opt},category.create=${PELAGO_CREATE_POLICY},ignorepponrename=true,minfreespace=${MIN_FREE_GIB}G,moveonenospc=true,parallel-direct-writes=true,fsname=pelago-${VAULT_NAME}"
    if [[ -n "${EXTRA_MOUNT_OPTIONS}" ]]; then
      PELAGO_MOUNT_OPTIONS="${PELAGO_MOUNT_OPTIONS},${EXTRA_MOUNT_OPTIONS//@VAULT_NAME@/${VAULT_NAME}}"
    fi
    MERGERFS_OPTIONS="${PELAGO_MOUNT_OPTIONS}"
  fi

  local user_home=""
  user_home="$(getent passwd "${VAULT_USER}" 2>/dev/null | cut -d: -f6 || true)"
  [[ -n "${user_home}" ]] || user_home="${HOME:-/tmp}"

  if [[ -n "${PELAGO_STATE_DIR:-}" ]]; then
    STATE_DIR="${PELAGO_STATE_DIR}/${VAULT_NAME}"
  else
    STATE_DIR="${XDG_STATE_HOME:-${user_home}/.local/state}/pelago/${VAULT_NAME}"
  fi
}

# Resolve the pool's primary equalizing strategy and the current vault's effective rebalance scope.
# Populates: POOL_PRIMARY_VAULT, POOL_PRIMARY_STRATEGY, POOL_PRIMARY_PRIORITY,
#            EFFECTIVE_REBALANCE_SCOPE (pool|vault|yield|pack|disabled), POOL_CONFLICT_REASON
pelago_resolve_pool_rebalance_role() {
  POOL_PRIMARY_VAULT="${VAULT_NAME}"
  POOL_PRIMARY_STRATEGY="${BALANCE_STRATEGY:-equal-free}"
  POOL_PRIMARY_PRIORITY="${REBALANCE_PRIORITY:-50}"
  EFFECTIVE_REBALANCE_SCOPE="pool"
  POOL_CONFLICT_REASON=""

  if [[ "${REBALANCE_ENABLED:-1}" != "1" ]]; then
    EFFECTIVE_REBALANCE_SCOPE="disabled"
    return 0
  fi
  if [[ "${BALANCE_STRATEGY:-equal-free}" == "pack" ]]; then
    EFFECTIVE_REBALANCE_SCOPE="pack"
    return 0
  fi
  if [[ -z "${DISK_POOL:-}" ]]; then
    return 0
  fi

  local sibling sibling_conf sibling_info sib_reb sib_strat sib_prio
  local best_v="" best_strat="" best_prio=-1
  while IFS= read -r sibling; do
    [[ -n "${sibling}" ]] || continue
    sibling_conf="${PELAGO_CONF_DIR}/${sibling}.conf"
    [[ -f "${sibling_conf}" ]] || continue
    sibling_info="$(bash -c '
      source "$1" 2>/dev/null || exit 0
      printf "%s\t%s\t%s" "${REBALANCE_ENABLED:-1}" "${BALANCE_STRATEGY:-equal-free}" "${REBALANCE_PRIORITY:-50}"
    ' _ "${sibling_conf}")"
    IFS=$'\t' read -r sib_reb sib_strat sib_prio <<< "${sibling_info}"
    [[ "${sib_reb}" == "1" ]] || continue
    [[ "${sib_strat}" != "pack" ]] || continue
    [[ "${sib_prio}" =~ ^[0-9]+$ ]] || sib_prio=50
    if (( sib_prio > best_prio )) || { (( sib_prio == best_prio )) && [[ "${sibling}" < "${best_v}" ]]; }; then
      best_prio="${sib_prio}"
      best_v="${sibling}"
      best_strat="${sib_strat}"
    fi
  done < <(pelago_vaults_in_pool "${DISK_POOL}")

  if [[ -n "${best_v}" ]]; then
    POOL_PRIMARY_VAULT="${best_v}"
    POOL_PRIMARY_STRATEGY="${best_strat}"
    POOL_PRIMARY_PRIORITY="${best_prio}"
  fi

  case "${REBALANCE_SCOPE:-auto}" in
    yield)
      EFFECTIVE_REBALANCE_SCOPE="yield"
      POOL_CONFLICT_REASON="explicit REBALANCE_SCOPE=yield"
      return 0
      ;;
    vault)
      EFFECTIVE_REBALANCE_SCOPE="vault"
      POOL_CONFLICT_REASON="explicit REBALANCE_SCOPE=vault"
      return 0
      ;;
  esac

  if [[ "${BALANCE_STRATEGY:-equal-free}" == "${POOL_PRIMARY_STRATEGY}" ]]; then
    EFFECTIVE_REBALANCE_SCOPE="pool"
    return 0
  fi

  if [[ "${REBALANCE_SCOPE:-auto}" == "pool" && "${ALLOW_MIXED_STRATEGIES:-0}" == "1" ]]; then
    EFFECTIVE_REBALANCE_SCOPE="pool"
    POOL_CONFLICT_REASON="ALLOW_MIXED_STRATEGIES=1"
    return 0
  fi

  if [[ "${BALANCE_STRATEGY:-equal-free}" == "equal-used" || "${BALANCE_STRATEGY:-equal-free}" == "equal-used-pct" ]]; then
    EFFECTIVE_REBALANCE_SCOPE="vault"
  else
    EFFECTIVE_REBALANCE_SCOPE="yield"
  fi
  if [[ "${REBALANCE_SCOPE:-auto}" == "pool" ]]; then
    POOL_CONFLICT_REASON="demoted from explicit pool scope (conflict with '${POOL_PRIMARY_VAULT}' [${POOL_PRIMARY_STRATEGY}, priority=${POOL_PRIMARY_PRIORITY}])"
  else
    POOL_CONFLICT_REASON="conflict with '${POOL_PRIMARY_VAULT}' (${POOL_PRIMARY_STRATEGY}, priority=${POOL_PRIMARY_PRIORITY})"
  fi
  return 0
}

# Warn if explicit REBALANCE_SCOPE=pool conflicted and was demoted; always returns 0.
pelago_check_pool_strategy_compatibility() {
  pelago_resolve_pool_rebalance_role
  if [[ "${REBALANCE_SCOPE:-auto}" == "pool" && "${EFFECTIVE_REBALANCE_SCOPE}" != "pool" && "${EFFECTIVE_REBALANCE_SCOPE}" != "pack" && "${EFFECTIVE_REBALANCE_SCOPE}" != "disabled" ]]; then
    echo "[WARN] Vault '${VAULT_NAME}' requested REBALANCE_SCOPE=pool (${BALANCE_STRATEGY}), but was demoted to '${EFFECTIVE_REBALANCE_SCOPE}': ${POOL_CONFLICT_REASON}." >&2
  fi
  return 0
}

pelago_pool_reap_log_file() {
  local pname="$1"
  local sdir="${PELAGO_STATE_DIR:-/var/lib/pelago}"
  echo "${sdir}/pool-${pname}-reap.log"
}

pelago_record_reap_event() {
  local pname="$1" src_vault="$2" target_vault="$3" disk="$4" utype="$5" urel="$6" bytes="$7"
  local rfile
  rfile="$(pelago_pool_reap_log_file "${pname}")"
  mkdir -p "$(dirname "${rfile}")" 2>/dev/null || return 0
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$(date '+%Y-%m-%d %H:%M:%S')" "${src_vault}" "${target_vault}" "${disk}" "${utype}" "${urel}" "${bytes}" \
    >> "${rfile}" 2>/dev/null || true
}

pelago_print_pool_reap_warnings() {
  local pname="$1"
  local rfile
  rfile="$(pelago_pool_reap_log_file "${pname}")"
  [[ -s "${rfile}" ]] || return 0
  local total_cnt total_bytes last_line last_ts
  total_cnt="$(wc -l < "${rfile}" 2>/dev/null || echo 0)"
  total_bytes="$(awk -F'\t' 'BEGIN{s=0} {s+=$7} END{printf "%.0f", s}' "${rfile}" 2>/dev/null || echo 0)"
  last_line="$(tail -n 1 "${rfile}" 2>/dev/null || true)"
  last_ts="${last_line%%$'\t'*}"
  echo "WARNING    : Autonomous reap has reclaimed ${total_cnt} unit(s) ($(pelago_format_bytes "${total_bytes}")) in pool '${pname}' (last: ${last_ts}; log: ${rfile})"
}

# Output "<total_bytes> <avail_bytes>" for a disk mount ($1) and optional branch subdir ($2),
# honoring .pelago-test-df in PELAGO_TEST_MODE=1.
pelago_branch_or_disk_df_bytes() {
  local d_dir="$1"
  local br_dir="${2:-}"
  local test_df=""
  if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
    if [[ -n "${br_dir}" && -f "${br_dir}/.pelago-test-df" ]]; then
      test_df="${br_dir}/.pelago-test-df"
    elif [[ -f "${d_dir}/.pelago-test-df" ]]; then
      test_df="${d_dir}/.pelago-test-df"
    else
      local cand
      for cand in "${d_dir}"/*/.pelago-test-df; do
        [[ -f "${cand}" ]] && { test_df="${cand}"; break; }
      done
    fi
  fi
  if [[ -n "${test_df}" ]]; then
    local cap_total cap_base_used scan_root used_actual avail_b
    read -r cap_total cap_base_used < "${test_df}"
    scan_root="$(dirname "${test_df}")"
    used_actual="$(find "${scan_root}" -mindepth 1 -not -name '.pelago-test-df' -not -name '.pelago-mirror-id' -type f -printf '%s\n' 2>/dev/null | awk 'BEGIN{s=0}{s+=$1}END{printf "%0.f", s}')"
    avail_b=$(( cap_total - cap_base_used - used_actual ))
    (( avail_b < 0 )) && avail_b=0
    printf '%s %s\n' "${cap_total}" "${avail_b}"
    return 0
  fi
  local df_line total_b avail_b
  df_line="$(df -PB1 "${d_dir}" 2>/dev/null | awk 'NR==2 {print $2, $4}')"
  total_b="${df_line%% *}"
  avail_b="${df_line##* }"
  [[ "${total_b:-}" =~ ^[0-9]+$ ]] || total_b=0
  [[ "${avail_b:-}" =~ ^[0-9]+$ ]] || avail_b=0
  printf '%s %s\n' "${total_b}" "${avail_b}"
}

# Output "<total_bytes> <avail_bytes>" for a staging tier dir ($1) and optional pool root ($2),
# honoring .pelago-test-df on s_dir or s_root in PELAGO_TEST_MODE=1.
pelago_staging_df_bytes() {
  local s_dir="$1"
  local s_root="${2:-}"
  if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
    local test_df=""
    if [[ -f "${s_dir}/.pelago-test-df" ]]; then
      test_df="${s_dir}/.pelago-test-df"
    elif [[ -n "${s_root}" && -f "${s_root}/.pelago-test-df" ]]; then
      test_df="${s_root}/.pelago-test-df"
    fi
    if [[ -n "${test_df}" ]]; then
      local cap_total cap_base_used scan_root used_actual avail_b
      read -r cap_total cap_base_used < "${test_df}"
      scan_root="$(dirname "${test_df}")"
      used_actual="$(find "${scan_root}" -mindepth 1 -not -name '.pelago-test-df' -not -name '.pelago-mirror-id' -type f -printf '%s\n' 2>/dev/null | awk 'BEGIN{s=0}{s+=$1}END{printf "%0.f", s}')"
      avail_b=$(( cap_total - cap_base_used - used_actual ))
      (( avail_b < 0 )) && avail_b=0
      printf '%s %s\n' "${cap_total}" "${avail_b}"
      return 0
    fi
  fi
  if [[ ! -d "${s_dir}" && -n "${s_root}" && -d "${s_root}" ]]; then
    pelago_branch_or_disk_df_bytes "${s_root}" ""
    return 0
  fi
  pelago_branch_or_disk_df_bytes "${s_dir}" ""
}

# Compute total and per-disk reapable bytes/units/files across all REPLICATION<0 vaults in pool $1.
# Sets globals:
#   POOL_REAPABLE_VAULTS=()
#   POOL_REAPABLE_TOTAL_BYTES
#   POOL_REAPABLE_TOTAL_UNITS
#   POOL_REAPABLE_TOTAL_FILES
#   POOL_DISK_REAPABLE_BYTES[diskXX]
#   POOL_DISK_REAPABLE_UNITS[diskXX]
#   POOL_DISK_REAPABLE_FILES[diskXX]
pelago_calc_pool_reapable() {
  local pname="$1"
  POOL_REAPABLE_VAULTS=()
  POOL_REAPABLE_TOTAL_BYTES=0
  POOL_REAPABLE_TOTAL_UNITS=0
  POOL_REAPABLE_TOTAL_FILES=0
  declare -gA POOL_DISK_REAPABLE_BYTES=()
  declare -gA POOL_DISK_REAPABLE_UNITS=()
  declare -gA POOL_DISK_REAPABLE_FILES=()
  [[ -n "${pname}" ]] || return 0

  local rv tag col1 col2 col3 col4
  while IFS= read -r rv; do
    [[ -n "${rv}" ]] || continue
    while IFS=$'\t' read -r tag col1 col2 col3 col4; do
      case "${tag}" in
        VAULT)
          POOL_REAPABLE_VAULTS+=("${col1}")
          ;;
        DISK)
          POOL_DISK_REAPABLE_UNITS["${col1}"]=$(( ${POOL_DISK_REAPABLE_UNITS["${col1}"]:-0} + col2 ))
          POOL_DISK_REAPABLE_BYTES["${col1}"]=$(( ${POOL_DISK_REAPABLE_BYTES["${col1}"]:-0} + col3 ))
          POOL_DISK_REAPABLE_FILES["${col1}"]=$(( ${POOL_DISK_REAPABLE_FILES["${col1}"]:-0} + ${col4:-0} ))
          POOL_REAPABLE_TOTAL_UNITS=$(( POOL_REAPABLE_TOTAL_UNITS + col2 ))
          POOL_REAPABLE_TOTAL_BYTES=$(( POOL_REAPABLE_TOTAL_BYTES + col3 ))
          POOL_REAPABLE_TOTAL_FILES=$(( POOL_REAPABLE_TOTAL_FILES + ${col4:-0} ))
          ;;
      esac
    done < <(
      (
        pelago_load_vault "${rv}" >/dev/null 2>&1 || exit 0
        (( REPLICATION < 0 )) || exit 0
        printf 'VAULT\t%s\n' "${VAULT_NAME}"
        shopt -s nullglob
        local d_dirs=( "${DISK_MOUNT_BASE}"/disk* )
        shopt -u nullglob
        local d r_br ucnt ubytes fcnt utype usize urel dstats
        for d in "${d_dirs[@]}"; do
          if findmnt -rn "${d}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
            r_br="${d}/${BRANCH_SUBDIR}"
            ucnt=0
            ubytes=0
            fcnt=0
            if [[ -d "${r_br}" ]]; then
              while IFS=$'\t' read -r -d '' utype usize urel; do
                if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${r_br}/${urel}"; then
                  continue
                fi
                ucnt=$(( ucnt + 1 ))
                ubytes=$(( ubytes + usize ))
                if [[ "${utype}" == "file" ]]; then
                  fcnt=$(( fcnt + 1 ))
                else
                  dstats="$(pelago_dir_file_stats "${r_br}/${urel}")"
                  fcnt=$(( fcnt + ${dstats%% *} ))
                fi
              done < <(pelago_scan_units_in_root "${r_br}")
            fi
            printf 'DISK\t%s\t%d\t%s\t%d\n' "$(basename "${d}")" "${ucnt}" "${ubytes}" "${fcnt}"
          fi
        done
      )
    )
  done < <(pelago_vaults_in_pool "${pname}")
}

# Inspect ZFS dataset properties for a staging path ($1) and emit tuning
# recommendations if recordsize, compression, primarycache, direct, or sync are suboptimal.
pelago_check_staging_zfs_tuning() {
  local target_dir="$1"
  [[ -n "${target_dir}" ]] || return 0
  if [[ "${PELAGO_TEST_MODE:-0}" == "1" && "${PELAGO_TEST_ZFS:-0}" != "1" ]]; then
    return 0
  fi
  local zfs_bin="zfs"
  if [[ "${PELAGO_TEST_MODE:-0}" == "1" && -n "${PELAGO_ZFS_BIN:-}" ]]; then
    zfs_bin="${PELAGO_ZFS_BIN}"
  fi
  command -v "${zfs_bin}" >/dev/null 2>&1 || return 0

  local check_dir="${target_dir}"
  if [[ ! -d "${check_dir}" ]]; then
    check_dir="$(dirname "${check_dir}")"
  fi
  [[ -d "${check_dir}" ]] || return 0

  if [[ "${PELAGO_TEST_MODE:-0}" != "1" ]]; then
    local fstype
    fstype="$(df -PT "${check_dir}" 2>/dev/null | awk 'NR==2 {print $2}')"
    [[ "${fstype}" == "zfs" ]] || return 0
  fi

  local z_line="" z_ds="" z_rec="" z_comp="" z_pcache="" z_direct="" z_sync=""
  z_line="$("${zfs_bin}" list -H -o name,recordsize,compression,primarycache,direct,sync "${check_dir}" 2>/dev/null || true)"
  if [[ -z "${z_line}" ]]; then
    z_line="$("${zfs_bin}" list -H -o name,recordsize,compression,primarycache,direct "${check_dir}" 2>/dev/null || true)"
  fi
  if [[ -z "${z_line}" ]]; then
    z_line="$("${zfs_bin}" list -H -o name,recordsize,compression,primarycache "${check_dir}" 2>/dev/null || true)"
  fi
  [[ -n "${z_line}" ]] || return 0
  IFS=$'\t' read -r z_ds z_rec z_comp z_pcache z_direct z_sync <<< "${z_line}"
  [[ -n "${z_ds}" ]] || return 0

  local issues=() recs=()
  if [[ -n "${z_rec}" && ! "${z_rec}" =~ ^[0-9]+M$ ]]; then
    issues+=("recordsize=${z_rec}")
    recs+=("recordsize=1M")
  fi
  if [[ -n "${z_comp}" && "${z_comp}" != "off" && "${z_comp}" != "-" ]]; then
    issues+=("compression=${z_comp}")
    recs+=("compression=off")
  fi
  if [[ -n "${z_pcache}" && "${z_pcache}" == "all" ]]; then
    issues+=("primarycache=${z_pcache}")
    recs+=("primarycache=metadata")
  fi
  if [[ -n "${z_direct}" && "${z_direct}" != "disabled" && "${z_direct}" != "-" ]]; then
    issues+=("direct=${z_direct}")
    recs+=("direct=disabled")
  fi
  if [[ -n "${z_sync}" && "${z_sync}" != "disabled" && "${z_sync}" != "-" ]]; then
    issues+=("sync=${z_sync}")
    recs+=("sync=disabled")
  fi

  if (( ${#recs[@]} > 0 )); then
    local issues_str="${issues[0]}" idx
    for (( idx = 1; idx < ${#issues[@]}; idx++ )); do
      issues_str+=", ${issues[idx]}"
    done
    echo "TIP (ZFS)  : Staging dataset '${z_ds}' has suboptimal properties (${issues_str})"
    echo "             Recommend: sudo zfs set ${recs[*]} ${z_ds}"
  fi
  return 0
}

# Detect if physical devices in VAULT_DISKS collide with another standalone vault or pool.
pelago_check_device_collisions() {
  local owner_type="$1"   # "vault" or "pool"
  local owner_name="$2"
  pelago_init_paths
  (( ${#VAULT_DISKS[@]} > 0 )) || return 0

  declare -A my_devs=()
  local entry dev
  for entry in "${VAULT_DISKS[@]}"; do
    dev="${entry#*:}"
    [[ -n "${dev}" ]] && my_devs["${dev}"]=1
  done

  local f other_name other_pool
  shopt -s nullglob
  if [[ "${owner_type}" == "vault" ]]; then
    for f in "${PELAGO_POOL_DIR}"/*.conf "${PELAGO_CONF_DIR}"/*.conf; do
      [[ -f "${f}" ]] || continue
      other_name="$(basename "${f}" .conf)"
      [[ "${f}" == "${CONF_FILE}" ]] && continue
      other_pool="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${DISK_POOL:-}"' _ "${f}")"
      [[ -n "${other_pool}" ]] && continue
      while IFS= read -r dev; do
        [[ -n "${dev}" ]] || continue
        if [[ -n "${my_devs[${dev}]:-}" ]]; then
          echo "ERROR: Physical device '${dev}' in vault '${owner_name}' is already claimed by '${f}'." >&2
          echo "Guidance: Use a shared DISK_POOL (/etc/pelago/pools.d/<pool>.conf) instead of duplicating devices across configs." >&2
          shopt -u nullglob
          return 1
        fi
      done < <(bash -c 'source "$1" 2>/dev/null; for e in "${VAULT_DISKS[@]}"; do printf "%s\n" "${e#*:}"; done' _ "${f}")
    done
  fi
  shopt -u nullglob
  return 0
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
    .mergerfs|.rebalance.*|.pelago-*|.vault-verify*|.degraded-verify*|.scratch|.temp|lost+found)
      return 0
      ;;
  esac
  return 1
}

pelago_effective_parallel_limit() {
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    echo 1
    return 0
  fi
  if [[ "${RECONCILE_PARALLEL:-auto}" =~ ^[0-9]+$ ]]; then
    echo "${RECONCILE_PARALLEL}"
    return 0
  fi
  local n="${#RW_BRANCHES[@]}"
  (( n < 1 )) && n=1
  (( n > 8 )) && n=8
  echo "${n}"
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
  find "${dir_path}" -type f -not -name '.pelago-meta' -printf '%s\n' 2>/dev/null | awk '
    BEGIN { c = 0; s = 0 }
    { c += 1; s += $1 }
    END { printf "%d %0.f\n", c, s }
  '
}

# Compute "<file_count> <total_file_bytes>" for vault files inside branch $1,
# excluding internal Pelago metadata and staging/scratch directories.
pelago_branch_file_stats() {
  local br_path="$1"
  [[ -d "${br_path}" ]] || { echo "0 0"; return 0; }
  find "${br_path}" -mindepth 1 \( -name '.pelago-*' -o -name '.rebalance.*' -o -name '.scratch' -o -name '.temp' \) -prune -o \
    -type f -printf '%s\n' 2>/dev/null | awk '
    BEGIN { c = 0; s = 0 }
    { c += 1; s += $1 }
    END { printf "%d %0.f\n", c, s }
  '
}

# Deterministic content/structure digest of a directory subtree (regular file paths+sizes,
# symlink paths+targets, and subdirectory paths, immune to ext4 directory block-size differences)
pelago_dir_tree_digest() {
  local dir_path="$1"
  local ignore_symlinks="${2:-0}"
  [[ -d "${dir_path}" ]] || { echo "missing"; return 0; }
  if (( ignore_symlinks == 1 )); then
    find "${dir_path}" -mindepth 1 -not -name '.pelago-meta' \( \
      -type f -printf 'f\t%s\t%P\0' -o \
      -type d -printf 'd\t%P\0' \
    \) 2>/dev/null | LC_ALL=C sort -z | sha256sum | awk '{print $1}'
  else
    find "${dir_path}" -mindepth 1 -not -name '.pelago-meta' \( \
      -type f -printf 'f\t%s\t%P\0' -o \
      -type l -printf 'l\t%l\t%P\0' -o \
      -type d -printf 'd\t%P\0' \
    \) 2>/dev/null | LC_ALL=C sort -z | sha256sum | awk '{print $1}'
  fi
}

# Source-mutation digest including mtimes so concurrent writes during rsync are caught
pelago_dir_source_state_digest() {
  local dir_path="$1"
  [[ -d "${dir_path}" ]] || { echo "missing"; return 0; }
  find "${dir_path}" -mindepth 1 -not -name '.pelago-meta' \( \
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

# Resolve colon-delimited mergerfs branch spec (or configured pool branches in test auto mode).
pelago_resolve_raw_branches() {
  local raw=""
  if [[ "${PELAGO_TEST_MODE:-0}" == "1" && -n "${PELAGO_TEST_BRANCHES:-}" ]]; then
    raw="${PELAGO_TEST_BRANCHES}"
  elif [[ "${PELAGO_TEST_MODE:-0}" == "1" && "${PELAGO_TEST_AUTO_BRANCHES:-0}" == "1" ]] && (( ${#VAULT_DISKS[@]} > 0 )); then
    local _sp _entry _slot _st _mode _bpath _ro_p
    for _sp in "${STAGING_DIRS[@]}"; do
      [[ -n "${_sp}" ]] || continue
      raw="${raw:+${raw}:}${_sp}=RW"
    done
    for _entry in "${VAULT_DISKS[@]}"; do
      _slot="${_entry%%:*}"
      _st="$(pelago_disk_slot_state "${_slot}")"
      case "${_st}" in
        drained) _mode="RO" ;;
        cordoned) _mode="NC" ;;
        *) _mode="RW" ;;
      esac
      _bpath="${DISK_MOUNT_BASE}/disk${_slot}/${BRANCH_SUBDIR}=${_mode}"
      raw="${raw:+${raw}:}${_bpath}"
    done
    for _ro_p in "${EXTRA_RO_BRANCHES[@]}"; do
      [[ -n "${_ro_p}" ]] || continue
      raw="${raw:+${raw}:}${_ro_p}=RO"
    done
  else
    raw="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    if [[ -z "${raw}" ]]; then
      raw="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    fi
  fi
  printf '%s' "${raw}"
}

# Scan active RW branches into globals:
#   RW_BRANCHES=()
#   BRANCH_AVAIL=()
#   BRANCH_TOTAL=()
pelago_scan_rw_branches() {
  RW_BRANCHES=()
  BRANCH_AVAIL=()
  BRANCH_TOTAL=()
  STAGING_BRANCHES=()

  local raw=""
  raw="$(pelago_resolve_raw_branches)"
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

    local _is_stage=0 _sd
    for _sd in "${STAGING_DIRS[@]}"; do
      if [[ "${path}" == "${_sd}" ]]; then
        _is_stage=1
        break
      fi
    done
    if (( _is_stage == 1 )); then
      STAGING_BRANCHES+=("${path}")
      continue
    fi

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
    if [[ "${PELAGO_SIMULATE:-0}" == "1" && -n "${SIM_BRANCH_AVAIL_DELTA[${path}]:-}" ]]; then
      avail_b=$(( avail_b + SIM_BRANCH_AVAIL_DELTA["${path}"] ))
      (( avail_b >= 0 )) || avail_b=0
    fi

    RW_BRANCHES+=("${path}")
    BRANCH_TOTAL+=("${total_b}")
    BRANCH_AVAIL+=("${avail_b}")
  done

  (( ${#RW_BRANCHES[@]} >= 1 ))
}

# Return "drained", "cordoned", or "normal" for a disk slot ID (e.g. "01").
pelago_disk_slot_state() {
  local slot="$1" s
  for s in "${DRAINED_DISKS[@]}"; do
    if [[ "${s}" == "${slot}" ]]; then
      echo "drained"
      return 0
    fi
  done
  for s in "${CORDONED_DISKS[@]}"; do
    if [[ "${s}" == "${slot}" ]]; then
      echo "cordoned"
      return 0
    fi
  done
  echo "normal"
}

# Scan active =RO (external), =NC (cordoned), and drained =RO pool branches.
pelago_scan_ro_branches() {
  RO_BRANCHES=()
  NC_BRANCHES=()
  DRAINED_BRANCHES=()
  RO_BRANCH_MISSING=0

  local raw=""
  raw="$(pelago_resolve_raw_branches)"

  local raw_items=()
  if [[ -n "${raw}" ]]; then
    IFS=':' read -r -a raw_items <<< "${raw}"
  fi

  local item mode path d_slot is_drained
  for item in "${raw_items[@]}"; do
    [[ -n "${item}" ]] || continue
    mode="RW"
    path="${item}"
    if [[ "${item}" == *=* ]]; then
      path="${item%=*}"
      mode="${item##*=}"
    fi
    if [[ "${mode}" == "NC" ]]; then
      local _is_nc_stage=0 _sd
      for _sd in "${STAGING_DIRS[@]}"; do
        [[ "${path}" == "${_sd}" ]] && { _is_nc_stage=1; break; }
      done
      if (( _is_nc_stage == 0 )) && [[ -d "${path}" ]]; then
        NC_BRANCHES+=("${path}")
      fi
      continue
    fi
    [[ "${mode}" == "RO" ]] || continue

    is_drained=0
    for d_slot in "${DRAINED_DISKS[@]}"; do
      if [[ "${path}" == "${DISK_MOUNT_BASE}/disk${d_slot}/${BRANCH_SUBDIR}" ]]; then
        is_drained=1
        break
      fi
    done
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      if [[ -n "${PELAGO_SIM_DRAINED_SLOT:-}" && "${path}" == "${DISK_MOUNT_BASE}/disk${PELAGO_SIM_DRAINED_SLOT}/${BRANCH_SUBDIR}" ]]; then
        is_drained=1
      elif [[ -n "${PELAGO_SIM_UNCORDON_SLOT:-}" && "${path}" == "${DISK_MOUNT_BASE}/disk${PELAGO_SIM_UNCORDON_SLOT}/${BRANCH_SUBDIR}" ]]; then
        is_drained=0
      fi
    fi

    if (( is_drained == 1 )); then
      if [[ -d "${path}" ]]; then
        DRAINED_BRANCHES+=("${path}")
      fi
    else
      if [[ -d "${path}" ]]; then
        RO_BRANCHES+=("${path}")
      else
        RO_BRANCH_MISSING=1
      fi
    fi
  done

  local cfg_ro found_ro
  for cfg_ro in "${EXTRA_RO_BRANCHES[@]}"; do
    if [[ ! -d "${cfg_ro}" ]]; then
      RO_BRANCH_MISSING=1
      continue
    fi
    found_ro=0
    for path in "${RO_BRANCHES[@]}"; do
      if [[ "${path}" == "${cfg_ro}" ]]; then
        found_ro=1
        break
      fi
    done
    if (( found_ro == 0 )) && [[ "${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" == "1" ]]; then
      RO_BRANCHES+=("${cfg_ro}")
    fi
  done
  return 0
}

# Render /etc/systemd/system/<vault>.mount from vault.mount.in including disk states & EXTRA_RO_BRANCHES.
pelago_render_vault_mount() {
  local template_dir="$1" vault_unit="$2" disk_units_joined="$3"
  local what_spec=""
  if (( ${#CORDONED_DISKS[@]} > 0 || ${#DRAINED_DISKS[@]} > 0 )) && (( ${#VAULT_DISKS[@]} > 0 )); then
    local entry slot st mode bpath
    for entry in "${VAULT_DISKS[@]}"; do
      slot="${entry%%:*}"
      st="$(pelago_disk_slot_state "${slot}")"
      case "${st}" in
        drained) mode="RO" ;;
        cordoned) mode="NC" ;;
        *) mode="RW" ;;
      esac
      bpath="${DISK_MOUNT_BASE}/disk${slot}/${BRANCH_SUBDIR}=${mode}"
      if [[ -z "${what_spec}" ]]; then
        what_spec="${bpath}"
      else
        what_spec+=":${bpath}"
      fi
    done
  else
    what_spec="${DISK_MOUNT_BASE}/disk*/${BRANCH_SUBDIR}"
  fi

  local req_mounts="" ro_p st_p st_prefix=""
  for st_p in "${STAGING_DIRS[@]}"; do
    st_prefix+="${st_p}=RW:"
    req_mounts+="${st_p} "
  done
  if [[ -n "${st_prefix}" ]]; then
    what_spec="${st_prefix}${what_spec}"
  fi
  for ro_p in "${EXTRA_RO_BRANCHES[@]}"; do
    what_spec+=":${ro_p}=RO"
    req_mounts+="${ro_p} "
  done

  local extra_req_line=""
  if [[ -n "${req_mounts}" ]]; then
    extra_req_line="RequiresMountsFor=${req_mounts% }"
  fi

  local vault_tpl
  vault_tpl="$(<"${template_dir}/vault.mount.in")"
  vault_tpl="${vault_tpl//@VAULT_NAME@/${VAULT_NAME}}"
  vault_tpl="${vault_tpl//@DISK_UNITS@/${disk_units_joined}}"
  vault_tpl="${vault_tpl//@EXTRA_REQUIRES_MOUNTS@/${extra_req_line}}"
  vault_tpl="${vault_tpl//@MERGERFS_WHAT@/${what_spec}}"
  vault_tpl="${vault_tpl//@VAULT_MOUNT@/${VAULT_MOUNT}}"
  vault_tpl="${vault_tpl//@MERGERFS_OPTIONS@/${MERGERFS_OPTIONS}}"
  printf '%s\n' "${vault_tpl}" > "/etc/systemd/system/${vault_unit}"
  chmod 0644 "/etc/systemd/system/${vault_unit}"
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
  [[ "${PELAGO_SIMULATE:-0}" == "1" ]] && return 0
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
      done < <(find "${root_dir}" -mindepth 1 \( -name '.rebalance.*' -o -name '.pelago-*' -o -name '.scratch' -o -name '.temp' -o -name 'lost+found' \) -prune -o -type f -printf '%s\t%P\0' 2>/dev/null)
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
          done < <(find "${entry}" -mindepth 1 \( -name '.rebalance.*' -o -name '.pelago-*' -o -name '.scratch' -o -name '.temp' \) -prune -o -type f -printf '%s\t%P\0' 2>/dev/null)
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

# Classify a regular file relpath ($1) into its colocate unit (sets PELAGO_UNIT_TYPE=file|dir, PELAGO_UNIT_REL).
pelago_unit_root_for_relpath() {
  local rel_file="$1"
  if [[ "${rel_file}" != */* ]] || (( COLOCATE_DEPTH == 0 && ${#NORM_RULE_PREFIXES[@]} == 0 )); then
    PELAGO_UNIT_TYPE="file"
    PELAGO_UNIT_REL="${rel_file}"
    return 0
  fi

  local rel_dir="${rel_file%/*}"
  local _old_ifs="${IFS}" parts part cur=""
  IFS='/' read -r -a parts <<< "${rel_dir}"
  IFS="${_old_ifs}"
  for part in "${parts[@]}"; do
    cur="${cur:+${cur}/}${part}"
    pelago_classify_dir "${cur}"
    case "${PELAGO_DIR_CLASS}" in
      unit)
        PELAGO_UNIT_TYPE="dir"
        PELAGO_UNIT_REL="${cur}"
        return 0
        ;;
      file_level)
        PELAGO_UNIT_TYPE="file"
        PELAGO_UNIT_REL="${rel_file}"
        return 0
        ;;
    esac
  done
  PELAGO_UNIT_TYPE="file"
  PELAGO_UNIT_REL="${rel_file}"
}

# Scan individual vault files in root ($1), honoring filters and pruning Pelago internal dirs.
# Emits NUL-delimited records: "<size_bytes>\t<mtime_epoch>\t<rel_file>\0"
pelago_scan_files_in_root() {
  local root_dir="$1"
  [[ -d "${root_dir}" ]] || return 0
  local fsize mtime rel_f bn
  while IFS=$'\t' read -r -d '' fsize mtime rel_f; do
    bn="$(basename "${rel_f}")"
    pelago_file_matches_filters "${bn}" || continue
    [[ "${fsize}" =~ ^[0-9]+$ ]] && (( fsize > 0 )) || continue
    mtime="${mtime%%.*}"
    [[ "${mtime}" =~ ^[0-9]+$ ]] || mtime=0
    printf '%s\t%s\t%s\0' "${fsize}" "${mtime}" "${rel_f}"
  done < <(find "${root_dir}" -mindepth 1 \( -name '.mergerfs' -o -name '.rebalance.*' -o -name '.pelago-*' -o -name '.scratch' -o -name '.temp' -o -name 'lost+found' \) -prune -o -type f -printf '%s\t%Ts\t%P\0' 2>/dev/null)
}
