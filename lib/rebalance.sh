# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/rebalance.sh — Split-level aware free-space equalizer
# ==============================================================================

pelago_rebalance_usage() {
  cat <<EOF
Usage: pelago rebalance [<vault>] [--plan | --status | --once | --sync-dirs | --mirrors-only [--force-prune] | --incoming-size <size> | --help]

Equalizes free space across active RW mergerfs branches while preserving
configured folder split-level granularity (COLOCATE_DEPTH & COLOCATE_RULES).

Options:
  (no args)              Run consolidation, spanning-dir sync, and rebalance loop until balanced
  --once                 Perform spanning-dir sync, consolidation, and at most 1 unit rebalance move
  --sync-dirs            Mirror spanning directories across all active RW branches, then exit
  --mirrors-only         Sync configured outbound mirrors immediately without acquiring pool locks
  --force-prune          Override max-delete-pct fuse for one pass (never overrides offline-disk guard)
  --plan                 Calculate and display current free-space spread and water-filling target
  --status               Show balance plan, systemd timer/service status, in-flight transfer, and logs
  --incoming-size <size> With --simulate, project impact/reaps for a simulated incoming write (e.g. 500G)
  --help, -h             Show this help text
EOF
}

pelago_rebalance_main() {
  local vault_arg=""
  local mode="loop"
  local incoming_bytes=0
  local force_prune=0

  while (( $# > 0 )); do
    case "$1" in
      --help|-h)
        pelago_rebalance_usage
        return 0
        ;;
      --plan|--dry-run)
        mode="plan"
        ;;
      --status)
        mode="status"
        ;;
      --once)
        mode="once"
        ;;
      --sync-dirs)
        mode="sync-dirs"
        ;;
      --mirrors-only)
        mode="mirrors-only"
        ;;
      --force-prune)
        force_prune=1
        ;;
      --incoming-size)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a size (e.g. 500G, 2T)." >&2
          return 1
        fi
        shift
        incoming_bytes="$(pelago_parse_size_bytes "$1")" || {
          echo "ERROR: Invalid --incoming-size '$1' (expected e.g. 500G, 2T, 1024M)." >&2
          return 1
        }
        ;;
      --incoming-size=*)
        incoming_bytes="$(pelago_parse_size_bytes "${1#*=}")" || {
          echo "ERROR: Invalid --incoming-size '${1#*=}' (expected e.g. 500G, 2T, 1024M)." >&2
          return 1
        }
        ;;
      -v|--vault)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a vault name." >&2
          return 1
        fi
        shift
        vault_arg="$1"
        ;;
      -*)
        echo "Unknown option for rebalance: $1" >&2
        pelago_rebalance_usage >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_arg}" ]]; then
          vault_arg="$1"
        else
          echo "Unexpected argument: $1" >&2
          pelago_rebalance_usage >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_load_vault "${vault_arg}" || return 1
  pelago_check_pool_strategy_compatibility || return 1

  # Drop privileges from root to VAULT_USER for active mutations so branch ownership
  # and state/lock files always belong to VAULT_USER.
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -eq 0 && "${VAULT_USER}" != "root" && "${PELAGO_PRIV_DROPPED:-0}" != "1" ]]; then
    if [[ "${mode}" == "loop" || "${mode}" == "once" || "${mode}" == "sync-dirs" || "${mode}" == "mirrors-only" ]]; then
      if id "${VAULT_USER}" >/dev/null 2>&1 && command -v runuser >/dev/null 2>&1; then
        local cli_bin="${PELAGO_BIN:-/usr/bin/pelago}"
        local fwd_args=("rebalance" "${VAULT_NAME}")
        if [[ "${mode}" == "once" ]]; then
          fwd_args+=("--once")
        elif [[ "${mode}" == "sync-dirs" ]]; then
          fwd_args+=("--sync-dirs")
        elif [[ "${mode}" == "mirrors-only" ]]; then
          fwd_args+=("--mirrors-only")
        fi
        if (( force_prune == 1 )); then
          fwd_args+=("--force-prune")
        fi
        local env_args=(
          "PELAGO_PRIV_DROPPED=1"
          "PELAGO_CONF=${CONF_FILE}"
          "PELAGO_CONF_DIR=${PELAGO_CONF_DIR}"
          "PELAGO_POOL_DIR=${PELAGO_POOL_DIR:-}"
          "PELAGO_LIB_DIR=${PELAGO_LIB_DIR}"
          "PELAGO_SHARE_DIR=${PELAGO_SHARE_DIR}"
          "PELAGO_STATE_DIR=${PELAGO_STATE_DIR:-}"
          "PELAGO_CHAINED_PASS=${PELAGO_CHAINED_PASS:-0}"
          "PELAGO_HOLD_POOL_LOCK=${PELAGO_HOLD_POOL_LOCK:-0}"
          "PELAGO_TEST_MODE=${PELAGO_TEST_MODE:-0}"
          "PELAGO_TEST_BRANCHES=${PELAGO_TEST_BRANCHES:-}"
          "PELAGO_TEST_AUTO_BRANCHES=${PELAGO_TEST_AUTO_BRANCHES:-0}"
          "PELAGO_TEST_PREEMPT=${PELAGO_TEST_PREEMPT:-0}"
          "PELAGO_TEST_NOW=${PELAGO_TEST_NOW:-}"
          "PELAGO_TEST_MIRROR_FSTYPE=${PELAGO_TEST_MIRROR_FSTYPE:-}"
          "PELAGO_ALLOW_UNMOUNTED_TEST=${PELAGO_ALLOW_UNMOUNTED_TEST:-0}"
          "PELAGO_FORCE_FLUSH_STAGE=${PELAGO_FORCE_FLUSH_STAGE:-}"
        )
        if [[ -n "${PELAGO_TEST_MIRROR_MOUNT+x}" ]]; then
          env_args+=("PELAGO_TEST_MIRROR_MOUNT=${PELAGO_TEST_MIRROR_MOUNT}")
        fi
        exec env "${env_args[@]}" runuser -u "${VAULT_USER}" -g "${VAULT_GROUP}" -- "${cli_bin}" "${fwd_args[@]}"
      fi
    fi
  fi

  local threshold_bytes min_avail_bytes hysteresis_bytes
  if [[ -n "${REBALANCE_THRESHOLD_BYTES:-}" ]]; then
    threshold_bytes="${REBALANCE_THRESHOLD_BYTES}"
  else
    threshold_bytes=$(( REBALANCE_THRESHOLD_GIB * 1024 * 1024 * 1024 ))
  fi

  if [[ -n "${MIN_FREE_BYTES:-}" ]]; then
    min_avail_bytes="${MIN_FREE_BYTES}"
  else
    min_avail_bytes=$(( MIN_FREE_GIB * 1024 * 1024 * 1024 ))
  fi

  if [[ -n "${REBALANCE_HYSTERESIS_BYTES:-}" ]]; then
    hysteresis_bytes="${REBALANCE_HYSTERESIS_BYTES}"
  else
    local ten_gib=$(( 10 * 1024 * 1024 * 1024 ))
    local tenth_thresh=$(( threshold_bytes / 10 ))
    if (( tenth_thresh < ten_gib )); then
      hysteresis_bytes="${tenth_thresh}"
    else
      hysteresis_bytes="${ten_gib}"
    fi
  fi

  if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    mkdir -p "${STATE_DIR}" 2>/dev/null || true
  fi
  local log_file="${STATE_DIR}/rebalance.log"
  local lock_file="${STATE_DIR}/rebalance.lock"
  local log_state_file="${STATE_DIR}/reconcile-log.state"
  local busy_state_file="${STATE_DIR}/reconcile-busy.state"
  local quiet_after_sec=900
  case "${RECONCILE_LOG_QUIET_AFTER,,}" in
    off|never) quiet_after_sec=-1 ;;
    *) quiet_after_sec="$(pelago_parse_duration_seconds "${RECONCILE_LOG_QUIET_AFTER}" 2>/dev/null || echo 900)" ;;
  esac

  declare -A SIM_BRANCH_AVAIL_DELTA=()
  declare -A SIM_UNIT_COUNT_DELTA=()
  declare -A SIM_OWN_BYTES_DELTA=()
  declare -A SIM_SIMULATED_PRESENT=()
  declare -A SIM_SIMULATED_DELETED=()
  declare -A SIM_REAPED_UNITS=()
  local sim_copy_count=0 sim_copy_bytes=0 sim_delete_count=0 sim_delete_bytes=0 sim_reap_count=0 sim_reap_bytes=0
  local sim_mirror_copy_count=0 sim_mirror_copy_bytes=0 sim_mirror_delete_count=0 sim_mirror_delete_bytes=0
  local sim_mirror_archive_count=0 sim_mirror_archive_bytes=0
  local sim_stage_flush_count=0 sim_stage_flush_bytes=0
  local sim_stage_sync_count=0 sim_stage_sync_bytes=0
  local sim_stage_evict_count=0 sim_stage_evict_bytes=0
  local sim_stage_backfill_count=0 sim_stage_backfill_bytes=0
  local _REB_LAST_RSYNC_RC=0 _REB_LAST_COPY_ARCHIVED=0

  local REB_PASS_HAD_CHANGE=0
  local REB_PASS_RESUME_CHECKED=0
  local REB_PASS_PASSIVE_LINES=()
  local REB_PASS_PASSIVE_TAGS=()
  local REB_PASS_PASSIVE_KEYS=()
  local LOG_ST_SIG="" LOG_ST_TAG="" LOG_ST_FIRST_TS=0 LOG_ST_SILENCED=0 LOG_ST_SUPPRESSED=0

  _reb_now_epoch() {
    if [[ "${PELAGO_TEST_MODE:-0}" == "1" && "${PELAGO_TEST_NOW:-}" =~ ^[0-9]+$ ]]; then
      printf '%s' "${PELAGO_TEST_NOW}"
    else
      date +%s
    fi
  }

  _reb_nonwarm_staging_dirs() {
    REB_NONWARM_STAGE_DIRS=()
    local _nwi
    for (( _nwi = 0; _nwi < ${#STAGING_DIRS[@]}; _nwi++ )); do
      if (( STAGING_WARM_ACTIVE == 0 || ${STAGING_TTLS[_nwi]:-0} <= 0 )); then
        REB_NONWARM_STAGE_DIRS+=("${STAGING_DIRS[_nwi]}")
      fi
    done
  }

  _reb_read_log_state() {
    local _f="$1"
    LOG_ST_SIG=""
    LOG_ST_TAG=""
    LOG_ST_FIRST_TS=0
    LOG_ST_SILENCED=0
    LOG_ST_SUPPRESSED=0
    if [[ -f "${_f}" ]]; then
      IFS=$'\t' read -r LOG_ST_SIG LOG_ST_TAG LOG_ST_FIRST_TS LOG_ST_SILENCED LOG_ST_SUPPRESSED < "${_f}" 2>/dev/null || true
    fi
    [[ "${LOG_ST_FIRST_TS:-}" =~ ^[0-9]+$ ]] || LOG_ST_FIRST_TS=0
    [[ "${LOG_ST_SILENCED:-}" =~ ^[0-9]+$ ]] || LOG_ST_SILENCED=0
    [[ "${LOG_ST_SUPPRESSED:-}" =~ ^[0-9]+$ ]] || LOG_ST_SUPPRESSED=0
  }

  _reb_write_log_state() {
    [[ "${PELAGO_SIMULATE:-0}" == "1" ]] && return 0
    local _f="$1" _sig="$2" _tag="$3" _fts="$4" _sil="$5" _sup="$6"
    local _tmp
    _tmp="$(mktemp "${_f}.XXXXXX" 2>/dev/null)" || return 0
    printf '%s\t%s\t%s\t%s\t%s\n' "${_sig}" "${_tag}" "${_fts}" "${_sil}" "${_sup}" > "${_tmp}" 2>/dev/null || {
      rm -f "${_tmp}" 2>/dev/null || true
      return 0
    }
    mv -f "${_tmp}" "${_f}" 2>/dev/null || rm -f "${_tmp}" 2>/dev/null || true
  }

  _reb_log_raw() {
    local msg="[$(date '+%Y-%m-%d %H:%M:%S')] $*"
    echo "${msg}" | tee -a "${log_file}" 2>/dev/null || echo "${msg}"
  }

  _reb_mark_pass_active() {
    [[ "${PELAGO_SIMULATE:-0}" == "1" ]] && return 0
    REB_PASS_HAD_CHANGE=1
    if (( REB_PASS_RESUME_CHECKED == 0 )); then
      REB_PASS_RESUME_CHECKED=1
      local _now
      _now="$(_reb_now_epoch)"
      _reb_read_log_state "${log_state_file}"
      if (( LOG_ST_SILENCED == 1 && LOG_ST_SUPPRESSED > 0 )); then
        local _el=$(( _now - LOG_ST_FIRST_TS ))
        (( _el < 0 )) && _el=0
        _reb_log_raw "[RESUME] Vault '${VAULT_NAME}' active again after ${LOG_ST_SUPPRESSED} silenced no-change check(s) ($(pelago_format_duration "${_el}")) in state ${LOG_ST_TAG}."
      fi
      _reb_write_log_state "${log_state_file}" "ACTIVE" "ACTIVE" "${_now}" 0 0
    fi
    if (( ${#REB_PASS_PASSIVE_LINES[@]} > 0 )); then
      local _pline
      for _pline in "${REB_PASS_PASSIVE_LINES[@]}"; do
        _reb_log_raw "${_pline}"
      done
      REB_PASS_PASSIVE_LINES=()
      REB_PASS_PASSIVE_TAGS=()
      REB_PASS_PASSIVE_KEYS=()
    fi
  }

  _reb_log() {
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      echo "[SIMULATE] $*"
      return 0
    fi
    _reb_mark_pass_active
    _reb_log_raw "$*"
  }

  _reb_log_passive() {
    local _ptag="$1" _pmsg="$2" _pkey="${3:-$2}"
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      echo "[SIMULATE] ${_pmsg}"
      return 0
    fi
    if (( REB_PASS_HAD_CHANGE == 1 )); then
      _reb_log_raw "${_pmsg}"
      return 0
    fi
    REB_PASS_PASSIVE_LINES+=("${_pmsg}")
    REB_PASS_PASSIVE_TAGS+=("${_ptag}")
    REB_PASS_PASSIVE_KEYS+=("${_ptag}:${_pkey}")
  }

  _reb_finalize_pass_logs() {
    [[ "${PELAGO_SIMULATE:-0}" == "1" ]] && return 0
    local _now
    _now="$(_reb_now_epoch)"
    if (( REB_PASS_HAD_CHANGE == 1 )); then
      if (( REB_PASS_RESUME_CHECKED == 0 )); then
        _reb_write_log_state "${log_state_file}" "ACTIVE" "ACTIVE" "${_now}" 0 0
      fi
      return 0
    fi
    if (( ${#REB_PASS_PASSIVE_LINES[@]} == 0 )); then
      _reb_read_log_state "${log_state_file}"
      if [[ "${LOG_ST_SIG}" != "IDLE" ]]; then
        _reb_write_log_state "${log_state_file}" "IDLE" "IDLE" "${_now}" 0 0
      fi
      return 0
    fi

    local primary_tag="${REB_PASS_PASSIVE_TAGS[0]:-UNCHANGED}"
    local sig_hash cur_sig pline
    sig_hash="$(printf '%s\n' "${REB_PASS_PASSIVE_KEYS[@]}" | sort -u | cksum | awk '{print $1"-"$2}')"
    cur_sig="${primary_tag}:${sig_hash}"
    _reb_read_log_state "${log_state_file}"

    if (( quiet_after_sec < 0 )) || [[ "${cur_sig}" != "${LOG_ST_SIG}" ]]; then
      for pline in "${REB_PASS_PASSIVE_LINES[@]}"; do
        _reb_log_raw "${pline}"
      done
      _reb_write_log_state "${log_state_file}" "${cur_sig}" "${primary_tag}" "${_now}" 0 0
    else
      local elapsed=$(( _now - LOG_ST_FIRST_TS ))
      (( elapsed < 0 )) && elapsed=0
      if (( LOG_ST_SILENCED == 1 )); then
        LOG_ST_SUPPRESSED=$(( LOG_ST_SUPPRESSED + 1 ))
        _reb_write_log_state "${log_state_file}" "${cur_sig}" "${primary_tag}" "${LOG_ST_FIRST_TS}" 1 "${LOG_ST_SUPPRESSED}"
        if [[ -t 1 ]]; then
          for pline in "${REB_PASS_PASSIVE_LINES[@]}"; do
            echo "[$(date '+%Y-%m-%d %H:%M:%S')] ${pline}"
          done
        fi
      elif (( elapsed >= quiet_after_sec )); then
        _reb_log_raw "[NO-CHANGE] Vault '${VAULT_NAME}' unchanged for $(pelago_format_duration "${elapsed}") (state: ${primary_tag}); silencing reconciler logs until state changes."
        _reb_write_log_state "${log_state_file}" "${cur_sig}" "${primary_tag}" "${LOG_ST_FIRST_TS}" 1 1
      else
        for pline in "${REB_PASS_PASSIVE_LINES[@]}"; do
          _reb_log_raw "${pline}"
        done
      fi
    fi

    REB_PASS_PASSIVE_LINES=()
    REB_PASS_PASSIVE_TAGS=()
    REB_PASS_PASSIVE_KEYS=()
  }

  _reb_log_lock_busy() {
    local bmsg="$1"
    if [[ -t 1 ]] || (( quiet_after_sec < 0 )); then
      echo "${bmsg}"
      return 0
    fi
    local _now
    _now="$(_reb_now_epoch)"
    _reb_read_log_state "${busy_state_file}"
    if [[ "${LOG_ST_SIG}" != "BUSY" ]]; then
      echo "${bmsg}"
      _reb_write_log_state "${busy_state_file}" "BUSY" "BUSY" "${_now}" 0 0
    elif (( LOG_ST_SILENCED == 1 )); then
      LOG_ST_SUPPRESSED=$(( LOG_ST_SUPPRESSED + 1 ))
      _reb_write_log_state "${busy_state_file}" "BUSY" "BUSY" "${LOG_ST_FIRST_TS}" 1 "${LOG_ST_SUPPRESSED}"
    elif (( _now - LOG_ST_FIRST_TS >= quiet_after_sec )); then
      echo "[$(date '+%Y-%m-%d %H:%M:%S')] [NO-CHANGE] Vault '${VAULT_NAME}' reconciler still running after $(pelago_format_duration "$(( _now - LOG_ST_FIRST_TS ))"); silencing further busy notices until pass finishes."
      _reb_write_log_state "${busy_state_file}" "BUSY" "BUSY" "${LOG_ST_FIRST_TS}" 1 1
    else
      echo "${bmsg}"
    fi
  }

  _reb_sim_record_copy() {
    local dst_br="$1" urel="$2" bytes="$3"
    SIM_BRANCH_AVAIL_DELTA["${dst_br}"]=$(( ${SIM_BRANCH_AVAIL_DELTA["${dst_br}"]:-0} - bytes ))
    SIM_UNIT_COUNT_DELTA["${dst_br}"]=$(( ${SIM_UNIT_COUNT_DELTA["${dst_br}"]:-0} + 1 ))
    SIM_OWN_BYTES_DELTA["${dst_br}"]=$(( ${SIM_OWN_BYTES_DELTA["${dst_br}"]:-0} + bytes ))
    SIM_SIMULATED_PRESENT["${dst_br}:${urel}"]=1
    unset "SIM_SIMULATED_DELETED[${dst_br}:${urel}]"
    sim_copy_count=$(( sim_copy_count + 1 ))
    sim_copy_bytes=$(( sim_copy_bytes + bytes ))
  }

  _reb_sim_record_delete() {
    local br="$1" urel="$2" bytes="$3"
    SIM_BRANCH_AVAIL_DELTA["${br}"]=$(( ${SIM_BRANCH_AVAIL_DELTA["${br}"]:-0} + bytes ))
    SIM_UNIT_COUNT_DELTA["${br}"]=$(( ${SIM_UNIT_COUNT_DELTA["${br}"]:-0} - 1 ))
    SIM_OWN_BYTES_DELTA["${br}"]=$(( ${SIM_OWN_BYTES_DELTA["${br}"]:-0} - bytes ))
    SIM_SIMULATED_DELETED["${br}:${urel}"]=1
    unset "SIM_SIMULATED_PRESENT[${br}:${urel}]"
    sim_delete_count=$(( sim_delete_count + 1 ))
    sim_delete_bytes=$(( sim_delete_bytes + bytes ))
  }

  _reb_print_sim_summary() {
    [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || return 0
    echo ""
    echo "=== Simulation Summary (${VAULT_NAME}) ==="
    echo "  Effective scope        : ${EFFECTIVE_REBALANCE_SCOPE:-pool}${POOL_CONFLICT_REASON:+ (${POOL_CONFLICT_REASON})}"
    echo "  Projected copies/moves : ${sim_copy_count} unit(s) ($(pelago_format_bytes "${sim_copy_bytes}"))"
    echo "  Projected removals     : ${sim_delete_count} unit(s) ($(pelago_format_bytes "${sim_delete_bytes}"))"
    if (( sim_reap_count > 0 || incoming_bytes > 0 )); then
      echo "  Projected reaps (-1)   : ${sim_reap_count} unit(s) ($(pelago_format_bytes "${sim_reap_bytes}"))"
    fi
    if (( ${#MIRROR_DESTS[@]} > 0 || sim_mirror_copy_count > 0 || sim_mirror_delete_count > 0 || sim_mirror_archive_count > 0 )); then
      echo "  Projected mirror syncs : ${sim_mirror_copy_count} unit(s) ($(pelago_format_bytes "${sim_mirror_copy_bytes}"))"
      echo "  Projected mirror prunes: ${sim_mirror_delete_count} unit(s) ($(pelago_format_bytes "${sim_mirror_delete_bytes}"))"
      if (( sim_mirror_archive_count > 0 )); then
        echo "  Projected archives     : ${sim_mirror_archive_count} unit(s) ($(pelago_format_bytes "${sim_mirror_archive_bytes}"))"
      fi
    fi
    if (( ${#STAGING_DIRS[@]} > 0 || sim_stage_flush_count > 0 || sim_stage_sync_count > 0 || sim_stage_evict_count > 0 || sim_stage_backfill_count > 0 )); then
      echo "  Projected stage flushes: ${sim_stage_flush_count} unit(s) ($(pelago_format_bytes "${sim_stage_flush_bytes}"))"
      if (( sim_stage_sync_count > 0 || STAGING_WARM_ACTIVE == 1 )); then
        echo "  Projected stage syncs  : ${sim_stage_sync_count} file(s) ($(pelago_format_bytes "${sim_stage_sync_bytes}"))"
        echo "  Projected stage evicts : ${sim_stage_evict_count} file(s) ($(pelago_format_bytes "${sim_stage_evict_bytes}"))"
      fi
      if (( sim_stage_backfill_count > 0 || STAGING_WARM_MAX_AGE_SEC > 0 )); then
        echo "  Projected stage bf     : ${sim_stage_backfill_count} file(s) ($(pelago_format_bytes "${sim_stage_backfill_bytes}"))"
      fi
    fi
    if (( ${#RW_BRANCHES[@]} > 0 )); then
      echo "  Projected RW drive free space:"
      local idx dname d_avail d_total d_pct
      for (( idx = 0; idx < ${#RW_BRANCHES[@]}; idx++ )); do
        dname="$(pelago_branch_disk_name "${RW_BRANCHES[idx]}")"
        d_avail="${BRANCH_AVAIL[idx]}"
        d_total="${BRANCH_TOTAL[idx]}"
        d_pct=0
        if (( d_total > 0 )); then
          d_pct=$(( (d_total - d_avail) * 100 / d_total ))
        fi
        printf '    %-10s %s free of %s (%d%% used)\n' \
          "${dname}" "$(pelago_format_bytes "${d_avail}")" "$(pelago_format_bytes "${d_total}")" "${d_pct}"
      done
    fi
  }

  # Scan per-branch unit/file counts & total unit bytes for plan/extremes
  BRANCH_UNIT_COUNTS=()
  BRANCH_FILE_COUNTS=()
  BRANCH_OWN_BYTES=()
  TOTAL_VAULT_UNITS=0
  TOTAL_VAULT_UNIT_BYTES=0

  _reb_scan_branch_summaries() {
    BRANCH_UNIT_COUNTS=()
    BRANCH_FILE_COUNTS=()
    BRANCH_OWN_BYTES=()
    TOTAL_VAULT_UNITS=0
    TOTAL_VAULT_UNIT_BYTES=0
    local i utype usize urel dstats
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      local cnt=0 fcnt=0 own_b=0
      while IFS=$'\t' read -r -d '' utype usize urel; do
        cnt=$(( cnt + 1 ))
        own_b=$(( own_b + usize ))
        if [[ "${utype}" == "file" ]]; then
          fcnt=$(( fcnt + 1 ))
        else
          dstats="$(pelago_dir_file_stats "${RW_BRANCHES[i]}/${urel}")"
          fcnt=$(( fcnt + ${dstats%% *} ))
        fi
        TOTAL_VAULT_UNITS=$(( TOTAL_VAULT_UNITS + 1 ))
        TOTAL_VAULT_UNIT_BYTES=$(( TOTAL_VAULT_UNIT_BYTES + usize ))
      done < <(pelago_scan_units_in_root "${RW_BRANCHES[i]}")
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        cnt=$(( cnt + ${SIM_UNIT_COUNT_DELTA["${RW_BRANCHES[i]}"]:-0} ))
        (( cnt < 0 )) && cnt=0
        own_b=$(( own_b + ${SIM_OWN_BYTES_DELTA["${RW_BRANCHES[i]}"]:-0} ))
        (( own_b < 0 )) && own_b=0
      fi
      BRANCH_UNIT_COUNTS+=("${cnt}")
      BRANCH_FILE_COUNTS+=("${fcnt}")
      BRANCH_OWN_BYTES+=("${own_b}")
    done
  }

  _reb_compute_extremes() {
    BRANCH_TARGET_AVAIL=()
    BRANCH_SURPLUS=()
    MIN_IDX=-1
    MAX_IDX=-1
    SPREAD_BYTES=0

    local n="${#RW_BRANCHES[@]}"
    (( n >= 1 )) || return 0

    local i
    if [[ "${BALANCE_STRATEGY}" == "pack" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "yield" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "disabled" ]]; then
      for (( i = 0; i < n; i++ )); do
        BRANCH_TARGET_AVAIL+=("${BRANCH_AVAIL[i]}")
        BRANCH_SURPLUS+=(0)
      done
      return 0
    fi

    if [[ "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "vault" ]]; then
      local sum_own=0 sum_total=0
      for (( i = 0; i < n; i++ )); do
        sum_own=$(( sum_own + BRANCH_OWN_BYTES[i] ))
        sum_total=$(( sum_total + BRANCH_TOTAL[i] ))
      done
      for (( i = 0; i < n; i++ )); do
        local t_own=0 surplus_i=0
        if [[ "${BALANCE_STRATEGY}" == "equal-used-pct" ]] && (( sum_total > 0 )); then
          t_own="$(awk -v bt="${BRANCH_TOTAL[i]}" -v so="${sum_own}" -v st="${sum_total}" 'BEGIN { printf "%.0f", (bt * so) / st }')"
        else
          t_own=$(( sum_own / n ))
        fi
        surplus_i=$(( t_own - BRANCH_OWN_BYTES[i] ))
        BRANCH_SURPLUS+=("${surplus_i}")
        BRANCH_TARGET_AVAIL+=("$(( BRANCH_AVAIL[i] - surplus_i ))")
      done
    elif [[ "${BALANCE_STRATEGY}" == "equal-used-pct" ]]; then
      local sum_free=0 sum_total=0
      for (( i = 0; i < n; i++ )); do
        sum_free=$(( sum_free + BRANCH_AVAIL[i] ))
        sum_total=$(( sum_total + BRANCH_TOTAL[i] ))
      done
      for (( i = 0; i < n; i++ )); do
        local t_avail
        if (( sum_total > 0 )); then
          t_avail="$(awk -v bt="${BRANCH_TOTAL[i]}" -v sf="${sum_free}" -v st="${sum_total}" 'BEGIN { printf "%.0f", (bt * sf) / st }')"
        else
          t_avail="${BRANCH_AVAIL[i]}"
        fi
        BRANCH_TARGET_AVAIL+=("${t_avail}")
        BRANCH_SURPLUS+=("$(( BRANCH_AVAIL[i] - t_avail ))")
      done
    elif [[ "${BALANCE_STRATEGY}" == "equal-used" ]]; then
      local sum_used=0 active_mask=() active_count="${n}"
      for (( i = 0; i < n; i++ )); do
        local u_i=$(( BRANCH_TOTAL[i] - BRANCH_AVAIL[i] ))
        (( u_i >= 0 )) || u_i=0
        sum_used=$(( sum_used + u_i ))
        active_mask+=("1")
      done
      local remaining_used="${sum_used}" target_used=0
      while (( active_count > 0 )); do
        target_used=$(( remaining_used / active_count ))
        local capped_any=0
        for (( i = 0; i < n; i++ )); do
          local max_usable=$(( BRANCH_TOTAL[i] - min_avail_bytes ))
          (( max_usable >= 0 )) || max_usable=0
          if (( active_mask[i] == 1 && max_usable < target_used )); then
            active_mask[i]=0
            remaining_used=$(( remaining_used - max_usable ))
            active_count=$(( active_count - 1 ))
            capped_any=1
          fi
        done
        (( capped_any == 0 )) && break
      done
      for (( i = 0; i < n; i++ )); do
        local max_usable=$(( BRANCH_TOTAL[i] - min_avail_bytes ))
        (( max_usable >= 0 )) || max_usable=0
        local t_used="${target_used}"
        (( max_usable < t_used )) && t_used="${max_usable}"
        local t_avail=$(( BRANCH_TOTAL[i] - t_used ))
        BRANCH_TARGET_AVAIL+=("${t_avail}")
        BRANCH_SURPLUS+=("$(( BRANCH_AVAIL[i] - t_avail ))")
      done
    else
      # Default: equal-free (water-filling on available bytes)
      local sum_free=0 active_mask=() active_count="${n}"
      for (( i = 0; i < n; i++ )); do
        sum_free=$(( sum_free + BRANCH_AVAIL[i] ))
        active_mask+=("1")
      done
      local remaining_free="${sum_free}" target_free=0
      while (( active_count > 0 )); do
        target_free=$(( remaining_free / active_count ))
        local capped_any=0
        for (( i = 0; i < n; i++ )); do
          if (( active_mask[i] == 1 && BRANCH_TOTAL[i] < target_free )); then
            active_mask[i]=0
            remaining_free=$(( remaining_free - BRANCH_TOTAL[i] ))
            active_count=$(( active_count - 1 ))
            capped_any=1
          fi
        done
        (( capped_any == 0 )) && break
      done
      for (( i = 0; i < n; i++ )); do
        local t_avail="${target_free}"
        (( BRANCH_TOTAL[i] < t_avail )) && t_avail="${BRANCH_TOTAL[i]}"
        BRANCH_TARGET_AVAIL+=("${t_avail}")
        BRANCH_SURPLUS+=("$(( BRANCH_AVAIL[i] - t_avail ))")
      done
    fi

    for (( i = 0; i < n; i++ )); do
      if (( MAX_IDX == -1 || BRANCH_SURPLUS[i] > BRANCH_SURPLUS[MAX_IDX] )); then
        MAX_IDX="${i}"
      fi
      if (( BRANCH_UNIT_COUNTS[i] > 0 )); then
        if (( MIN_IDX == -1 || BRANCH_SURPLUS[i] < BRANCH_SURPLUS[MIN_IDX] )); then
          MIN_IDX="${i}"
        fi
      fi
    done

    if (( MIN_IDX != -1 && MAX_IDX != -1 )); then
      SPREAD_BYTES=$(( BRANCH_SURPLUS[MAX_IDX] - BRANCH_SURPLUS[MIN_IDX] ))
      (( SPREAD_BYTES >= 0 )) || SPREAD_BYTES=0
    fi
  }

  # Count split atomic directory units (same rel_unit present on >=2 RW branches)
  _reb_find_split_units() {
    SPLIT_UNITS=()
    if (( REPLICATION > 1 )); then
      return 0
    fi
    if (( COLOCATE_DEPTH == 0 && ${#NORM_RULE_PREFIXES[@]} == 0 )); then
      return 0
    fi
    declare -A unit_seen_count=()
    local i utype usize urel
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      while IFS=$'\t' read -r -d '' utype usize urel; do
        [[ "${utype}" == "dir" ]] || continue
        unit_seen_count["${urel}"]=$(( ${unit_seen_count["${urel}"]:-0} + 1 ))
      done < <(pelago_scan_units_in_root "${RW_BRANCHES[i]}")
    done

    for urel in "${!unit_seen_count[@]}"; do
      if (( unit_seen_count["${urel}"] >= 2 )); then
        SPLIT_UNITS+=("${urel}")
      fi
    done
    if (( ${#SPLIT_UNITS[@]} > 1 )); then
      IFS=$'\n' read -r -d '' -a SPLIT_UNITS < <(printf '%s\n' "${SPLIT_UNITS[@]}" | sort && printf '\0') || true
    fi
  }

  # Scan replica counts and staleness across RW and RO branches when REPLICATION > 1
  _reb_scan_replica_state() {
    pelago_scan_ro_branches
    local total_avail_branches=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
    TARGET_REPLICAS="${REPLICATION}"
    if (( TARGET_REPLICAS > total_avail_branches )); then
      TARGET_REPLICAS="${total_avail_branches}"
    fi
    UNDER_REPLICATED_UNITS=()
    OVER_REPLICATED_UNITS=()
    STALE_REPLICA_UNITS=()

    declare -gA REPL_UNIT_TYPE=()
    declare -gA REPL_UNIT_BRANCHES=()
    declare -gA REPL_UNIT_SIZE=()
    declare -A unit_sigs=()

    local i br utype usize urel sig mtime
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      br="${RW_BRANCHES[i]}"
      while IFS=$'\t' read -r -d '' utype usize urel; do
        REPL_UNIT_TYPE["${urel}"]="${utype}"
        if [[ -z "${REPL_UNIT_BRANCHES[${urel}]:-}" ]]; then
          REPL_UNIT_BRANCHES["${urel}"]="rw:${i}"
        else
          REPL_UNIT_BRANCHES["${urel}"]+=" rw:${i}"
        fi
        if (( usize > ${REPL_UNIT_SIZE[${urel}]:-0} )); then
          REPL_UNIT_SIZE["${urel}"]="${usize}"
        fi
        if [[ "${utype}" == "file" ]]; then
          mtime="$(stat -c '%Y' "${br}/${urel}" 2>/dev/null || echo 0)"
          sig="${usize}:${mtime}"
        else
          sig="$(pelago_dir_tree_digest "${br}/${urel}")"
        fi
        if [[ -z "${unit_sigs[${urel}]:-}" ]]; then
          unit_sigs["${urel}"]="${sig}"
        elif [[ "${unit_sigs[${urel}]}" != "${sig}" ]]; then
          unit_sigs["${urel}"]="__STALE__"
        fi
      done < <(pelago_scan_units_in_root "${br}")
    done

    for (( i = 0; i < ${#RO_BRANCHES[@]}; i++ )); do
      br="${RO_BRANCHES[i]}"
      while IFS=$'\t' read -r -d '' utype usize urel; do
        REPL_UNIT_TYPE["${urel}"]="${utype}"
        if [[ -z "${REPL_UNIT_BRANCHES[${urel}]:-}" ]]; then
          REPL_UNIT_BRANCHES["${urel}"]="ro:${i}"
        else
          REPL_UNIT_BRANCHES["${urel}"]+=" ro:${i}"
        fi
        if (( usize > ${REPL_UNIT_SIZE[${urel}]:-0} )); then
          REPL_UNIT_SIZE["${urel}"]="${usize}"
        fi
        if [[ "${utype}" == "file" ]]; then
          mtime="$(stat -c '%Y' "${br}/${urel}" 2>/dev/null || echo 0)"
          sig="${usize}:${mtime}"
        else
          sig="$(pelago_dir_tree_digest "${br}/${urel}")"
        fi
        if [[ -z "${unit_sigs[${urel}]:-}" ]]; then
          unit_sigs["${urel}"]="${sig}"
        elif [[ "${unit_sigs[${urel}]}" != "${sig}" ]]; then
          unit_sigs["${urel}"]="__STALE__"
        fi
      done < <(pelago_scan_units_in_root "${br}")
    done

    # Cordoned (=NC), drained (=RO), and non-warm staging branches do NOT count toward healthy pool replicas,
    # but we scan them so REPLICATION > 1 can copy/sync newly staged or updated units to pool drives.
    _reb_nonwarm_staging_dirs
    for br in "${NC_BRANCHES[@]}" "${DRAINED_BRANCHES[@]}" "${REB_NONWARM_STAGE_DIRS[@]}"; do
      [[ -d "${br}" ]] || continue
      while IFS=$'\t' read -r -d '' utype usize urel; do
        REPL_UNIT_TYPE["${urel}"]="${utype}"
        if [[ -z "${REPL_UNIT_BRANCHES[${urel}]:-}" ]]; then
          REPL_UNIT_BRANCHES["${urel}"]=""
        fi
        if (( usize > ${REPL_UNIT_SIZE[${urel}]:-0} )); then
          REPL_UNIT_SIZE["${urel}"]="${usize}"
        fi
        if [[ "${utype}" == "file" ]]; then
          mtime="$(stat -c '%Y' "${br}/${urel}" 2>/dev/null || echo 0)"
          sig="${usize}:${mtime}"
        else
          sig="$(pelago_dir_tree_digest "${br}/${urel}")"
        fi
        if [[ -z "${unit_sigs[${urel}]:-}" ]]; then
          unit_sigs["${urel}"]="${sig}"
        elif [[ "${unit_sigs[${urel}]}" != "${sig}" ]]; then
          unit_sigs["${urel}"]="__STALE__"
        fi
      done < <(pelago_scan_units_in_root "${br}")
    done

    local urel_list=()
    for urel in "${!REPL_UNIT_BRANCHES[@]}"; do
      urel_list+=("${urel}")
    done
    if (( ${#urel_list[@]} > 1 )); then
      IFS=$'\n' read -r -d '' -a urel_list < <(printf '%s\n' "${urel_list[@]}" | sort && printf '\0') || true
    fi

    local b_arr
    for urel in "${urel_list[@]}"; do
      read -r -a b_arr <<< "${REPL_UNIT_BRANCHES[${urel}]}"
      if (( ${#b_arr[@]} < TARGET_REPLICAS )); then
        UNDER_REPLICATED_UNITS+=("${urel}")
      elif (( ${#b_arr[@]} > TARGET_REPLICAS )); then
        OVER_REPLICATED_UNITS+=("${urel}")
      fi
      if [[ "${unit_sigs[${urel}]:-}" == "__STALE__" ]]; then
        STALE_REPLICA_UNITS+=("${urel}")
      fi
    done
  }

  declare -A _REB_PREEMPT_DEFERRED=()

  _reb_calc_eff_priority() {
    local _r="${1:-1}" _p="${2:-50}" _tier=1
    [[ "${_r}" =~ ^-?[0-9]+$ ]] || _r=1
    [[ "${_p}" =~ ^[0-9]+$ ]] || _p=50
    if (( _r > 1 )); then
      _tier=2
    elif (( _r < 1 )); then
      _tier=0
    fi
    printf '%d' "$(( _tier * 100000 + _p ))"
  }

  _reb_can_preempt() {
    [[ "${mode}" == "loop" && "${PELAGO_SIMULATE:-0}" != "1" && -n "${DISK_POOL:-}" ]] || return 1
    if [[ "${PELAGO_TEST_MODE:-0}" == "1" && "${PELAGO_TEST_PREEMPT:-0}" != "1" ]]; then
      return 1
    fi
    return 0
  }

  _reb_sorted_pool_siblings() {
    local _min_excl="${1:-}" _sv _sc _sr _sp _eff_p _sibs=()
    while IFS= read -r _sv; do
      [[ -n "${_sv}" && "${_sv}" != "${VAULT_NAME}" ]] || continue
      _sc="${PELAGO_CONF_DIR}/${_sv}.conf"
      [[ -f "${_sc}" ]] || continue
      IFS=$'\t' read -r _sr _sp <<< "$(bash -c 'source "$1" 2>/dev/null; printf "%s\t%s" "${REPLICATION:-1}" "${REBALANCE_PRIORITY:-50}"' _ "${_sc}")"
      _eff_p="$(_reb_calc_eff_priority "${_sr:-1}" "${_sp:-50}")"
      if [[ -n "${_min_excl}" ]] && (( _eff_p <= _min_excl )); then
        continue
      fi
      _sibs+=("${_eff_p}"$'\t'"${_sv}")
    done < <(pelago_vaults_in_pool "${DISK_POOL}")
    (( ${#_sibs[@]} > 0 )) || return 0
    printf '%s\n' "${_sibs[@]}" | sort -rn -k1,1
  }

  _reb_sibling_has_urgent_work() {
    local _sv="$1"
    (
      unset PELAGO_CONF
      if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
        unset PELAGO_TEST_BRANCHES
        export PELAGO_TEST_AUTO_BRANCHES=1
      fi
      pelago_load_vault "${_sv}" >/dev/null 2>&1 || exit 0
      [[ "${REBALANCE_ENABLED:-1}" == "1" ]] || exit 0

      local _sfstype
      _sfstype="$(findmnt -rn -o FSTYPE "${VAULT_MOUNT}" 2>/dev/null || true)"
      if [[ "${_sfstype}" != "fuse.mergerfs" && "${PELAGO_TEST_MODE:-0}" != "1" && "${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" != "1" ]]; then
        exit 0
      fi

      pelago_scan_rw_branches >/dev/null 2>&1 || exit 0
      pelago_scan_ro_branches >/dev/null 2>&1 || true

      if (( REPLICATION > 1 )); then
        _reb_scan_replica_state >/dev/null 2>&1 || true
        if (( ${#UNDER_REPLICATED_UNITS[@]} > 0 || ${#STALE_REPLICA_UNITS[@]} > 0 || ${#OVER_REPLICATED_UNITS[@]} > 0 )); then
          printf '%s' "replica-sync"
          exit 0
        fi
      fi

      if (( REPLICATION >= 1 && ${#DRAINED_BRANCHES[@]} > 0 )); then
        local _dbr _dut _dus _dur
        for _dbr in "${DRAINED_BRANCHES[@]}"; do
          [[ -d "${_dbr}" ]] || continue
          while IFS=$'\t' read -r -d '' _dut _dus _dur; do
            [[ -n "${_dur}" ]] || continue
            if [[ "${_dut}" == "dir" ]] && pelago_dir_has_excluded_files "${_dbr}/${_dur}"; then
              continue
            fi
            printf '%s' "branch-drain"
            exit 0
          done < <(pelago_scan_units_in_root "${_dbr}")
        done
      fi

      if (( ${#STAGING_DIRS[@]} > 0 )); then
        local _min_av _now_ep _si _sd _sroot _sttl _st_mf _st_hw _st_tot _st_av _st_pct _hw _m_val _id_s _sut _sus _sur _dfs
        _min_av="${PELAGO_VAULT_STAGE_MINFREE_BYTES:-$(( ${MIN_FREE_GIB:-20} * 1024 * 1024 * 1024 ))}"
        _now_ep="$(_reb_now_epoch)"
        for (( _si = 0; _si < ${#STAGING_DIRS[@]}; _si++ )); do
          _sd="${STAGING_DIRS[_si]}"
          _sroot="${STAGING_ROOTS[_si]:-${_sd}}"
          _sttl="${STAGING_TTLS[_si]:-0}"
          _st_mf="${STAGING_MINFREE_B[_si]:-${_min_av}}"
          _st_hw="${STAGING_HW_PCT[_si]:-${STAGING_HIGH_WATER_PCT:-75}}"
          [[ -d "${_sd}" ]] || continue
          _dfs="$(pelago_staging_df_bytes "${_sd}" "${_sroot}")"
          _st_tot="${_dfs%% *}"
          _st_av="${_dfs##* }"
          [[ "${_st_tot:-}" =~ ^[0-9]+$ ]] || _st_tot=0
          [[ "${_st_av:-}" =~ ^[0-9]+$ ]] || _st_av=0
          _st_pct=0
          if (( _st_tot > 0 )); then
            _st_pct=$(( (_st_tot - _st_av) * 100 / _st_tot ))
          fi
          _hw=0
          if (( _st_tot > 0 && ( _st_pct >= _st_hw || _st_av < _st_mf ) )); then
            _hw=1
          fi
          if (( STAGING_WARM_ACTIVE == 1 && _sttl > 0 )); then
            pelago_stage_catalog_load "${_sd}"
            local _sf_sz _sf_mt _sf_rel _sf_cat_ok _sf_dks _sf_dcnt _eff_r=1 _max_r=1
            (( REPLICATION > 1 )) && _eff_r="${REPLICATION}"
            _max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
            (( _max_r > 0 && _eff_r > _max_r )) && _eff_r="${_max_r}"
            while IFS=$'\t' read -r -d '' _sf_sz _sf_mt _sf_rel; do
              [[ -n "${_sf_rel}" ]] || continue
              if (( _hw == 1 )); then
                printf '%s' "stage-flush"
                exit 0
              fi
              _id_s=$(( _now_ep - _sf_mt ))
              (( _id_s < 0 )) && _id_s=0
              if (( _id_s >= _sttl )); then
                printf '%s' "stage-flush"
                exit 0
              fi
              _sf_cat_ok=0
              if [[ "${STAGE_CAT_ALIVE[${_sf_rel}]:-0}" == "1" && "${STAGE_CAT_SIZE[${_sf_rel}]:-}" == "${_sf_sz}" && "${STAGE_CAT_MTIME[${_sf_rel}]:-}" == "${_sf_mt}" ]]; then
                _sf_dks="${STAGE_CAT_DISKS[${_sf_rel}]:-}"
                if [[ -n "${_sf_dks}" ]]; then
                  local -a _darr=()
                  IFS=',' read -r -a _darr <<< "${_sf_dks}"
                  _sf_dcnt="${#_darr[@]}"
                  (( _sf_dcnt >= _eff_r )) && _sf_cat_ok=1
                fi
              fi
              if (( _sf_cat_ok == 0 && _id_s >= ${STAGING_SYNC_DELAY_SEC:-0} )); then
                printf '%s' "stage-flush"
                exit 0
              fi
            done < <(pelago_scan_files_in_root "${_sd}")
          else
            while IFS=$'\t' read -r -d '' _sut _sus _sur; do
              [[ -n "${_sur}" ]] || continue
              if [[ "${_sut}" == "dir" ]] && pelago_dir_has_excluded_files "${_sd}/${_sur}"; then
                continue
              fi
              if (( _hw == 1 )); then
                printf '%s' "stage-flush"
                exit 0
              fi
              if [[ "${_sut}" == "file" ]]; then
                _m_val="$(stat -c '%Y' "${_sd}/${_sur}" 2>/dev/null || echo "${_now_ep}")"
              else
                _m_val="$(find "${_sd}/${_sur}" -type f -printf '%T@\n' 2>/dev/null | awk 'BEGIN{m=0} {t=int($1); if (t > m) m=t} END{print m}')"
                if (( ${_m_val:-0} <= 0 )); then
                  _m_val="$(stat -c '%Y' "${_sd}/${_sur}" 2>/dev/null || echo "${_now_ep}")"
                fi
              fi
              _id_s=$(( _now_ep - _m_val ))
              (( _id_s < 0 )) && _id_s=0
              if (( _id_s >= _sttl )); then
                printf '%s' "stage-flush"
                exit 0
              fi
            done < <(pelago_scan_units_in_root "${_sd}")
          fi
        done
      fi
    ) 2>/dev/null || true
  }

  _reb_check_higher_priority_urgent() {
    _reb_can_preempt || return 1
    local _cur_eff _sline _sv _reason
    _cur_eff="$(_reb_calc_eff_priority "${REPLICATION:-1}" "${REBALANCE_PRIORITY:-50}")"
    while IFS= read -r _sline; do
      [[ -n "${_sline}" ]] || continue
      _sv="${_sline#*$'\t'}"
      [[ -z "${_REB_PREEMPT_DEFERRED[${_sv}]:-}" ]] || continue
      _reason="$(_reb_sibling_has_urgent_work "${_sv}")"
      if [[ -n "${_reason}" ]]; then
        printf '%s\t%s' "${_sv}" "${_reason}"
        return 0
      fi
    done < <(_reb_sorted_pool_siblings "${_cur_eff}")
    return 1
  }

  _reb_yield_to_higher_priority_siblings() {
    local _phase="${1:-preempt}" _cur_eff _sline _sv _reason _ran=0 _rem_reason
    _reb_can_preempt || return 1
    _cur_eff="$(_reb_calc_eff_priority "${REPLICATION:-1}" "${REBALANCE_PRIORITY:-50}")"
    while IFS= read -r _sline; do
      [[ -n "${_sline}" ]] || continue
      _sv="${_sline#*$'\t'}"
      [[ -z "${_REB_PREEMPT_DEFERRED[${_sv}]:-}" ]] || continue
      _reason="$(_reb_sibling_has_urgent_work "${_sv}")"
      if [[ -n "${_reason}" ]]; then
        _reb_log "[PREEMPT] Yielding pool '${DISK_POOL}' (${_phase}) to higher-priority vault '${_sv}' (${_reason})."
        (
          unset PELAGO_CONF
          export PELAGO_CHAINED_PASS=1 PELAGO_HOLD_POOL_LOCK=1
          if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
            unset PELAGO_TEST_BRANCHES
            export PELAGO_TEST_AUTO_BRANCHES=1
          fi
          exec 9>&-
          pelago_rebalance_main "${_sv}"
        ) || true
        _ran=1
        _rem_reason="$(_reb_sibling_has_urgent_work "${_sv}")"
        if [[ -n "${_rem_reason}" ]]; then
          _REB_PREEMPT_DEFERRED["${_sv}"]=1
        fi
      fi
    done < <(_reb_sorted_pool_siblings "${_cur_eff}")
    (( _ran == 1 ))
  }

  _reb_print_plan() {
    local fstype
    fstype="$(findmnt -rn -o FSTYPE "${VAULT_MOUNT}" 2>/dev/null || true)"
    if [[ "${fstype}" != "fuse.mergerfs" && "${PELAGO_TEST_MODE:-0}" != "1" && "${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" != "1" ]]; then
      echo "ERROR: ${VAULT_MOUNT} is not mounted as fuse.mergerfs." >&2
      return 1
    fi

    if ! pelago_scan_rw_branches || (( ${#RW_BRANCHES[@]} < 2 )); then
      echo "Fewer than 2 active RW branches in ${VAULT_MOUNT}; nothing to balance."
      return 0
    fi
    _reb_scan_branch_summaries
    _reb_compute_extremes
    _reb_find_split_units
    pelago_scan_ro_branches
    if (( REPLICATION > 1 )); then
      _reb_scan_replica_state
    fi

    local rules_desc="none"
    if (( ${#COLOCATE_RULES[@]} > 0 )); then
      rules_desc="${COLOCATE_RULES[*]}"
    fi

    echo "=== Pelago Balance Plan: ${VAULT_NAME} (${VAULT_MOUNT}) ==="
    printf "Balance strategy     : %s (cache: %s, policy: %s)\n" "${BALANCE_STRATEGY}" "${CACHE_MODE}" "${PELAGO_CREATE_POLICY}"
    printf "Priority / Scope     : priority=%s, scope=%s -> %s (pool primary: %s [%s])\n" \
      "${REBALANCE_PRIORITY:-50}" "${REBALANCE_SCOPE:-auto}" "${EFFECTIVE_REBALANCE_SCOPE:-pool}" "${POOL_PRIMARY_VAULT:-${VAULT_NAME}}" "${POOL_PRIMARY_STRATEGY:-${BALANCE_STRATEGY}}"
    printf "Split-level policy   : depth=%s (rules: %s)\n" "${COLOCATE_DEPTH}" "${rules_desc}"
    if (( REPLICATION > 1 )); then
      printf "Replication          : %s (effective: %s across %d RW + %d RO branch(es))\n" "${REPLICATION}" "${TARGET_REPLICAS}" "${#RW_BRANCHES[@]}" "${#RO_BRANCHES[@]}"
    elif (( REPLICATION == 0 )); then
      printf "Replication          : 0 (ephemeral; drain skipped)\n"
    elif (( REPLICATION < 0 )); then
      printf "Replication          : %s (ephemeral & reapable for REPLICATION>=1 vaults)\n" "${REPLICATION}"
    else
      printf "Replication          : 1 (disabled)\n"
    fi
    if (( ${#NC_BRANCHES[@]} > 0 )); then
      printf "Cordoned (=NC)       : %s (no new writes; excluded from replica count)\n" "${NC_BRANCHES[*]}"
    fi
    if (( ${#DRAINED_BRANCHES[@]} > 0 )); then
      printf "Draining (=RO)       : %s (evacuating units to healthy RW branches)\n" "${DRAINED_BRANCHES[*]}"
    fi
    if (( ${#RO_BRANCHES[@]} > 0 )); then
      printf "RO members           : %s (read-only; protected from writes/deletes)\n" "${RO_BRANCHES[*]}"
      if (( REPLICATION == 1 )); then
        printf "RO replication note  : REPLICATION=1; RO member units stay on RO only unless REPLICATION > 1\n"
      fi
    fi
    if (( RO_BRANCH_MISSING == 1 )); then
      printf "WARNING              : One or more configured SEED_PATHS paths are missing/unmounted!\n"
    fi
    if (( ${#MIRROR_DESTS[@]} > 0 )); then
      local _pm_i _pm_d _pm_st _pm_tags
      for (( _pm_i = 0; _pm_i < ${#MIRROR_DESTS[@]}; _pm_i++ )); do
        _pm_d="${MIRROR_DESTS[_pm_i]}"
        _pm_st="$(pelago_verify_mirror_target "${MIRROR_ROOTS[_pm_i]}" "${_pm_d}" "${MIRROR_IDS[_pm_i]}" "${MIRROR_REQ_MOUNT[_pm_i]}")"
        _pm_tags="${MIRROR_SCOPES[_pm_i]}, mode=${MIRROR_MODES[_pm_i]}"
        (( MIRROR_TRANSIENT[_pm_i] == 1 )) && _pm_tags+=", transient"
        [[ -n "${MIRROR_INCLUDES[_pm_i]}" ]] && _pm_tags+=", include=${MIRROR_INCLUDES[_pm_i]}"
        printf "Mirror path          : %s [%s; %s]\n" "${_pm_d}" "${_pm_st}" "${_pm_tags}"
      done
    fi
    if (( ${#STAGING_DIRS[@]} > 0 )); then
      printf "Staging tier         : %s (high-water=%s%%, create=%s)\n" "${STAGING_DIRS[*]}" "${STAGING_HIGH_WATER_PCT}" "${PELAGO_CREATE_POLICY}"
    fi
    printf "Configured threshold : %s\n" "$(pelago_format_bytes "${threshold_bytes}")"
    if [[ "${BALANCE_STRATEGY}" == "pack" ]]; then
      printf "Current spread       : n/a (fill-first pack mode)\n\n"
    else
      printf "Current spread       : %s\n\n" "$(pelago_format_bytes "${SPREAD_BYTES}")"
    fi

    local i
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      local bname tgt_b delta_b action used_pct
      bname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
      tgt_b="${BRANCH_TARGET_AVAIL[i]}"
      delta_b=$(( tgt_b - BRANCH_AVAIL[i] ))
      used_pct="$(awk -v bt="${BRANCH_TOTAL[i]}" -v ba="${BRANCH_AVAIL[i]}" 'BEGIN { if (bt > 0) printf "%.1f%%", ((bt - ba) * 100.0) / bt; else printf "0.0%%" }')"
      if [[ "${BALANCE_STRATEGY}" == "pack" ]]; then
        action="pack (fill-first)"
      elif (( delta_b > threshold_bytes / 2 )); then
        action="shed +$(pelago_format_bytes "${delta_b}")"
      elif (( -delta_b > threshold_bytes / 2 )); then
        action="receive -$(pelago_format_bytes "$(( -delta_b ))")"
      else
        action="at equilibrium"
      fi
      printf "  %-8s | %10s (%5d files) | %12s free / %12s total (%5s used) | %s\n" \
        "${bname}" "$(pelago_format_human_bytes "${BRANCH_OWN_BYTES[i]}")" "${BRANCH_FILE_COUNTS[i]}" \
        "$(pelago_format_bytes "${BRANCH_AVAIL[i]}")" \
        "$(pelago_format_bytes "${BRANCH_TOTAL[i]}")" \
        "${used_pct}" \
        "${action}"
    done

    if (( ${#SPLIT_UNITS[@]} > 0 )); then
      echo ""
      echo "Split co-located units needing consolidation (${#SPLIT_UNITS[@]}):"
      local su
      for su in "${SPLIT_UNITS[@]}"; do
        echo "  - ${su}"
      done
    fi

    if (( REPLICATION > 1 )) && (( ${#UNDER_REPLICATED_UNITS[@]} > 0 || ${#OVER_REPLICATED_UNITS[@]} > 0 || ${#STALE_REPLICA_UNITS[@]} > 0 )); then
      echo ""
      echo "Replication status (target=${TARGET_REPLICAS}): under=${#UNDER_REPLICATED_UNITS[@]}, over=${#OVER_REPLICATED_UNITS[@]}, stale=${#STALE_REPLICA_UNITS[@]}"
    fi

    echo ""
    if (( REPLICATION > 1 )) && (( ${#UNDER_REPLICATED_UNITS[@]} > 0 || ${#OVER_REPLICATED_UNITS[@]} > 0 || ${#STALE_REPLICA_UNITS[@]} > 0 )); then
      echo "State: REPLICATION SYNC NEEDED — ${#UNDER_REPLICATED_UNITS[@]} under-replicated, ${#OVER_REPLICATED_UNITS[@]} over-replicated, ${#STALE_REPLICA_UNITS[@]} stale unit(s)."
    elif [[ "${BALANCE_STRATEGY}" == "pack" ]]; then
      if (( ${#SPLIT_UNITS[@]} > 0 )); then
        echo "State: CONSOLIDATION NEEDED — ${#SPLIT_UNITS[@]} split unit(s) can be unified onto single drives."
      else
        echo "State: PACKING — fill-first strategy active (equalization disabled)."
      fi
    elif (( SPREAD_BYTES > threshold_bytes )); then
      echo "State: IMBALANCED — spread=$(pelago_format_bytes "${SPREAD_BYTES}") (> $(pelago_format_bytes "${threshold_bytes}")) to reach ${BALANCE_STRATEGY} equilibrium."
    elif (( ${#SPLIT_UNITS[@]} > 0 )); then
      echo "State: CONSOLIDATION NEEDED — ${#SPLIT_UNITS[@]} split unit(s) can be unified onto single drives."
    else
      echo "State: BALANCED — incoming writes to ${VAULT_MOUNT} follow ${BALANCE_STRATEGY} distribution."
    fi
  }

  _reb_print_status() {
    _reb_print_plan || return 1
    echo ""
    echo "=== Systemd Automation Status (${VAULT_NAME}) ==="
    local unit_timer="pelago-reconcile@${VAULT_NAME}.timer"
    local unit_svc="pelago-reconcile@${VAULT_NAME}.service"
    local timer_enabled timer_active svc_active
    timer_enabled="$(systemctl is-enabled "${unit_timer}" 2>/dev/null || true)"
    timer_active="$(systemctl is-active "${unit_timer}" 2>/dev/null || true)"
    svc_active="$(systemctl is-active "${unit_svc}" 2>/dev/null || true)"
    echo "  ${unit_timer}   : ${timer_active:-inactive} (${timer_enabled:-unknown})"
    echo "  ${unit_svc} : ${svc_active:-inactive}"

    if pelago_scan_rw_branches; then
      local br orphan sz
      for br in "${RW_BRANCHES[@]}"; do
        while IFS= read -r -d '' orphan; do
          sz="$(du -sh "${orphan}" 2>/dev/null | awk '{print $1}')"
          echo "  In-flight rebalance staging : ${orphan} (${sz:-0})"
        done < <(find "${br}" -maxdepth 1 -name '.rebalance.*' -print0 2>/dev/null)
      done
    fi

    if [[ -f "${log_file}" ]]; then
      echo ""
      echo "=== Recent Rebalance Log (${log_file}) ==="
      tail -n 12 "${log_file}"
    fi
  }

  if [[ "${mode}" == "plan" ]]; then
    _reb_print_plan
    return $?
  elif [[ "${mode}" == "status" ]]; then
    _reb_print_status
    return $?
  fi

  if [[ "${mode}" == "loop" && "${REBALANCE_ENABLED}" != "1" ]]; then
    return 0
  fi

  if [[ "${mode}" == "loop" || "${mode}" == "once" ]]; then
    pelago_check_pool_strategy_compatibility || return 1
  fi

  local fstype
  fstype="$(findmnt -rn -o FSTYPE "${VAULT_MOUNT}" 2>/dev/null || true)"
  if [[ "${fstype}" != "fuse.mergerfs" && "${PELAGO_TEST_MODE:-0}" != "1" && "${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" != "1" ]]; then
    return 0
  fi

  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${mode}" != "mirrors-only" ]]; then
    exec 9>"${lock_file}"
    if [[ "${PELAGO_HOLD_POOL_LOCK:-0}" == "1" ]]; then
      if ! flock -w 5 9; then
        _reb_log_lock_busy "pelago rebalance (${VAULT_NAME}) lock busy during preemption."
        return 0
      fi
    elif ! flock -n 9; then
      _reb_log_lock_busy "pelago rebalance (${VAULT_NAME}) is already running."
      return 0
    fi
    rm -f "${busy_state_file}" 2>/dev/null || true

    if [[ -n "${DISK_POOL:-}" && ( "${mode}" == "loop" || "${mode}" == "once" ) && "${PELAGO_HOLD_POOL_LOCK:-0}" != "1" ]]; then
      local pool_lock_dir="/run/lock"
      if [[ -n "${PELAGO_STATE_DIR:-}" ]]; then
        pool_lock_dir="${PELAGO_STATE_DIR}"
      elif [[ ! -w "${pool_lock_dir}" ]]; then
        pool_lock_dir="/tmp"
      fi
      local pool_lock_file="${pool_lock_dir}/pelago-pool-${DISK_POOL}.lock"
      if [[ ! -e "${pool_lock_file}" ]]; then
        ( umask 000; : > "${pool_lock_file}" ) 2>/dev/null || true
      fi
      exec 8>"${pool_lock_file}" 2>/dev/null || {
        pool_lock_file="/tmp/pelago-pool-${DISK_POOL}.lock"
        ( umask 000; : > "${pool_lock_file}" ) 2>/dev/null || true
        exec 8>"${pool_lock_file}"
      }
      if ! flock -n 8; then
        _reb_log_passive "DEFER" "[DEFER] Pool '${DISK_POOL}' is currently being rebalanced by another vault; deferring '${VAULT_NAME}' to next pass." "DEFER:${DISK_POOL}"
        _reb_finalize_pass_logs
        return 0
      fi
    fi
  fi

  if [[ "${mode}" == "mirrors-only" ]]; then
    pelago_scan_rw_branches || true
    pelago_scan_ro_branches
  else
    _reb_yield_to_higher_priority_siblings "preflight" || true

    if ! pelago_scan_rw_branches; then
      _reb_print_sim_summary
      _reb_finalize_pass_logs
      return 0
    fi

    # 1. Crash recovery cleanup: remove interrupted .rebalance.* files/dirs & deduplicate file units
    local br orphan
    for br in "${RW_BRANCHES[@]}"; do
      while IFS= read -r -d '' orphan; do
        _reb_log "[RECOVERY] Removing interrupted rebalance staging path: ${orphan}"
        [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || rm -rf "${orphan}"
      done < <(find "${br}" -maxdepth 1 -name '.rebalance.*' -print0 2>/dev/null)
    done

    if (( REPLICATION == 1 && ${#RW_BRANCHES[@]} >= 2 )); then
      declare -A seen_file_br=()
      declare -A seen_file_av=()
      local i utype usize urel
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        br="${RW_BRANCHES[i]}"
        while IFS=$'\t' read -r -d '' utype usize urel; do
          [[ "${utype}" == "file" ]] || continue
          if [[ -n "${seen_file_br[${urel}]:-}" ]]; then
            local prev_br="${seen_file_br[${urel}]}"
            local prev_av="${seen_file_av[${urel}]}"
            local s1 s2 m1 m2 keep_cur=0
            s1="$(stat -c '%s' "${prev_br}/${urel}" 2>/dev/null || echo 0)"
            s2="$(stat -c '%s' "${br}/${urel}" 2>/dev/null || echo 0)"
            m1="$(stat -c '%Y' "${prev_br}/${urel}" 2>/dev/null || echo 0)"
            m2="$(stat -c '%Y' "${br}/${urel}" 2>/dev/null || echo 0)"
            if (( m2 > m1 )); then
              keep_cur=1
            elif (( m2 == m1 && s1 > 0 && s1 == s2 && BRANCH_AVAIL[i] >= prev_av )); then
              keep_cur=1
            fi
            if (( keep_cur == 1 )); then
              _reb_log "[RECOVERY] Removing duplicate file ${prev_br}/${urel} (keeping copy on ${br})"
              if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
                _reb_sim_record_delete "${prev_br}" "${urel}" "${s1}"
              else
                rm -f "${prev_br}/${urel}"
              fi
              seen_file_br["${urel}"]="${br}"
              seen_file_av["${urel}"]="${BRANCH_AVAIL[i]}"
            else
              _reb_log "[RECOVERY] Removing duplicate file ${br}/${urel} (keeping copy on ${prev_br})"
              if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
                _reb_sim_record_delete "${br}" "${urel}" "${s2}"
              else
                rm -f "${br}/${urel}"
              fi
            fi
          else
            seen_file_br["${urel}"]="${br}"
            seen_file_av["${urel}"]="${BRANCH_AVAIL[i]}"
          fi
        done < <(pelago_scan_units_in_root "${br}")
      done
    fi

    # 2. Mirror spanning parent directories across all active RW branches
    pelago_sync_spanning_dirs
    if [[ "${mode}" == "sync-dirs" ]]; then
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        _reb_log "Would mirror spanning parent directories across ${#RW_BRANCHES[@]} active RW branch(es)."
        _reb_print_sim_summary
      fi
      _reb_finalize_pass_logs
      return 0
    fi

    pelago_scan_ro_branches
    if (( (${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} + ${#NC_BRANCHES[@]} + ${#DRAINED_BRANCHES[@]} + ${#MIRROR_DESTS[@]} + ${#STAGING_DIRS[@]}) < 2 )); then
      _reb_print_sim_summary
      _reb_finalize_pass_logs
      return 0
    fi
  fi

  # Prune empty shadow unit directories on sibling branches so category.create=mspmfs
  # keeps future writes inside existing atomic units co-located on a single drive.
  _reb_prune_empty_unit_shadows() {
    if (( COLOCATE_DEPTH == 0 && ${#NORM_RULE_PREFIXES[@]} == 0 )); then
      return 0
    fi
    declare -A populated_units=()
    local i utype usize urel
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      while IFS=$'\t' read -r -d '' utype usize urel; do
        [[ "${utype}" == "dir" ]] || continue
        populated_units["${urel}"]=1
      done < <(pelago_scan_units_in_root "${RW_BRANCHES[i]}")
    done

    local shadow_dir has_entries
    for urel in "${!populated_units[@]}"; do
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        shadow_dir="${RW_BRANCHES[i]}/${urel}"
        [[ -d "${shadow_dir}" ]] || continue
        has_entries="$(find "${shadow_dir}" \( -type f -o -type l \) -print -quit 2>/dev/null || true)"
        if [[ -z "${has_entries}" ]]; then
          [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || find "${shadow_dir}" -depth -type d -empty -delete 2>/dev/null || true
        fi
      done
    done
  }

  # 3. Self-healing consolidation for any atomic directory unit split across >=2 branches
  _reb_consolidate_split_units() {
    _reb_prune_empty_unit_shadows
    _reb_find_split_units
    (( ${#SPLIT_UNITS[@]} > 0 )) || return 0

    local su
    for su in "${SPLIT_UNITS[@]}"; do
      pelago_scan_rw_branches || return 0

      local frag_indices=()
      local frag_sizes=()
      local frag_pre_states=()
      local total_frag_bytes=0
      local skip_su=0
      local idx
      for (( idx = 0; idx < ${#RW_BRANCHES[@]}; idx++ )); do
        local fdir="${RW_BRANCHES[idx]}/${su}"
        if [[ -d "${fdir}" ]]; then
          if pelago_dir_has_excluded_files "${fdir}"; then
            skip_su=1
            break
          fi
          local st fcnt fsz
          st="$(pelago_dir_file_stats "${fdir}")"
          fcnt="${st%% *}"
          fsz="${st##* }"
          if (( fcnt > 0 )); then
            frag_indices+=("${idx}")
            frag_sizes+=("${fsz}")
            frag_pre_states+=("$(pelago_dir_source_state_digest "${fdir}")")
            total_frag_bytes=$(( total_frag_bytes + fsz ))
          fi
        fi
      done

      (( skip_su == 0 && ${#frag_indices[@]} >= 2 )) || continue

      # Pick active RW branch that can hold all fragments while leaving maximum free space
      local best_dst=-1 best_post_avail=-1
      for (( idx = 0; idx < ${#RW_BRANCHES[@]}; idx++ )); do
        local existing_on_idx=0 k
        for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
          if (( frag_indices[k] == idx )); then
            existing_on_idx="${frag_sizes[k]}"
            break
          fi
        done
        local needed=$(( total_frag_bytes - existing_on_idx ))
        if (( BRANCH_AVAIL[idx] >= needed + min_avail_bytes )); then
          local post_avail=$(( BRANCH_AVAIL[idx] - needed ))
          if (( best_dst == -1 || post_avail > best_post_avail )); then
            best_dst="${idx}"
            best_post_avail="${post_avail}"
          fi
        fi
      done

      if (( best_dst == -1 )); then
        _reb_log_passive "WARN" "[CONSOLIDATE] Skipping split unit '${su}': no single branch has $(pelago_format_bytes "${total_frag_bytes}") + safety floor available." "CONSOLIDATE-SKIP:${su}"
        continue
      fi

      local dst_br="${RW_BRANCHES[best_dst]}"
      local dst_disk
      dst_disk="$(pelago_branch_disk_name "${dst_br}")"
      _reb_log "[CONSOLIDATE] Unifying split unit '${su}' (${#frag_indices[@]} fragments) onto ${dst_disk}"

      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        local k fbr
        for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
          if (( frag_indices[k] == best_dst )); then
            continue
          fi
          fbr="${RW_BRANCHES[frag_indices[k]]}"
          _reb_sim_record_copy "${dst_br}" "${su}" "${frag_sizes[k]}"
          _reb_sim_record_delete "${fbr}" "${su}" "${frag_sizes[k]}"
        done
        continue
      fi

      local token stage_dir
      token="consolidate-$(date +%s)-${BASHPID}-${RANDOM}"
      stage_dir="${dst_br}/.rebalance.${token}"
      mkdir -p "${stage_dir}"

      if [[ -d "${dst_br}/${su}" ]]; then
        cp -al "${dst_br}/${su}/." "${stage_dir}/" 2>/dev/null || rsync -a "${dst_br}/${su}/" "${stage_dir}/"
      fi

      local k fbr rsync_rc=0 abort_su=0
      for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
        if (( frag_indices[k] == best_dst )); then
          continue
        fi
        fbr="${RW_BRANCHES[frag_indices[k]]}"
        rsync_rc=0
        # Omit --inplace so hardlinks from dst_br/su are replaced cleanly; -u preserves newer duplicate metadata
        rsync -aW -u --fsync "${fbr}/${su}/" "${stage_dir}/" || rsync_rc=$?
        if (( rsync_rc != 0 )); then
          rm -rf "${stage_dir}"
          if (( rsync_rc == 23 || rsync_rc == 24 )); then
            _reb_log "[CONSOLIDATE] Source '${su}' changed during transfer (rsync rc=${rsync_rc}); deferring to next pass."
            abort_su=1
            break
          fi
          _reb_log "[ERROR] rsync failed (rc=${rsync_rc}) while consolidating '${su}' onto ${dst_disk}."
          return 1
        fi
      done
      (( abort_su == 0 )) || continue

      # Ensure no fragment was modified concurrently during merge
      local changed_mid_copy=0
      for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
        fbr="${RW_BRANCHES[frag_indices[k]]}"
        if [[ "$(pelago_dir_source_state_digest "${fbr}/${su}")" != "${frag_pre_states[k]}" ]]; then
          changed_mid_copy=1
          break
        fi
      done
      if (( changed_mid_copy == 1 )); then
        rm -rf "${stage_dir}"
        _reb_log "[CONSOLIDATE] Source '${su}' modified during consolidation; deferring to next pass."
        continue
      fi

      # Verify every source file & symlink exists in stage_dir before swapping into place
      local verify_ok=1 rel_f dst_sz matched_frag m fcand cand_sz
      for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
        fbr="${RW_BRANCHES[frag_indices[k]]}"
        while IFS= read -r -d '' rel_f; do
          dst_sz="$(stat -c '%s' "${stage_dir}/${rel_f}" 2>/dev/null || echo -1)"
          if (( dst_sz < 0 )); then
            verify_ok=0
            break 2
          fi
          matched_frag=0
          for (( m = 0; m < ${#frag_indices[@]}; m++ )); do
            fcand="${RW_BRANCHES[frag_indices[m]]}/${su}/${rel_f}"
            if [[ -f "${fcand}" && ! -L "${fcand}" ]]; then
              cand_sz="$(stat -c '%s' "${fcand}" 2>/dev/null || echo -2)"
              if (( dst_sz == cand_sz )); then
                matched_frag=1
                break
              fi
            fi
          done
          if (( matched_frag == 0 )); then
            verify_ok=0
            break 2
          fi
        done < <(find "${fbr}/${su}" -mindepth 1 -type f -printf '%P\0' 2>/dev/null)

        while IFS= read -r -d '' rel_f; do
          if [[ ! -L "${stage_dir}/${rel_f}" ]]; then
            verify_ok=0
            break 2
          fi
        done < <(find "${fbr}/${su}" -mindepth 1 -type l -printf '%P\0' 2>/dev/null)
      done

      if (( verify_ok != 1 )); then
        rm -rf "${stage_dir}"
        _reb_log "[ERROR] Verification failed while consolidating '${su}' onto ${dst_disk}; leaving source fragments intact."
        return 1
      fi

      local rel_parent
      rel_parent="$(dirname "${su}")"
      if [[ "${rel_parent}" != "." ]]; then
        mkdir -p "${dst_br}/${rel_parent}"
      fi

      if [[ -d "${dst_br}/${su}" ]]; then
        find "${dst_br}/${su}" -depth -type d -empty -delete 2>/dev/null || true
      fi
      if [[ ! -d "${dst_br}/${su}" ]]; then
        mv -T "${stage_dir}" "${dst_br}/${su}"
      else
        local old_dir="${dst_br}/.rebalance.old-${token}"
        mv -T "${dst_br}/${su}" "${old_dir}"
        mv -T "${stage_dir}" "${dst_br}/${su}"
        rm -rf "${old_dir}"
      fi

      # Safely unlink non-destination fragments (re-checking state so concurrent writes are never lost)
      for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
        if (( frag_indices[k] == best_dst )); then
          continue
        fi
        fbr="${RW_BRANCHES[frag_indices[k]]}"
        if [[ "$(pelago_dir_source_state_digest "${fbr}/${su}")" == "${frag_pre_states[k]}" ]]; then
          rm -rf "${fbr}/${su}"
        else
          pelago_safe_remove_copied_tree "${fbr}/${su}" "${dst_br}/${su}"
        fi
      done
      _reb_log "[CONSOLIDATE] Unified '${su}' onto ${dst_disk}."
    done
    _reb_prune_empty_unit_shadows
  }

  if [[ "${mode}" != "mirrors-only" ]] && (( REPLICATION == 1 )); then
    _reb_consolidate_split_units || return 1
  fi

  _reb_is_pool_disk_branch() {
    local br_p="$1"
    [[ -n "${DISK_MOUNT_BASE:-}" && "${br_p}" == "${DISK_MOUNT_BASE}/disk"* ]]
  }

  _reb_copy_unit_to_branch() {
    local utype="$1" src_br="$2" dst_br="$3" urel="$4"
    local op_tag="${5:-COPY}" expected_size="${6:-0}" non_posix="${7:-0}" archive_root="${8:-}"
    _REB_LAST_RSYNC_RC=0
    _REB_LAST_COPY_ARCHIVED=0
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      return 0
    fi
    local token stage_dir rel_parent rsync_rc=0 total_sz="${expected_size}"
    token="$(date +%s)-${BASHPID}-${RANDOM}"
    stage_dir="${dst_br}/.rebalance.${token}"
    rel_parent="$(dirname "${urel}")"
    mkdir -p "${stage_dir}" || {
      if [[ "${op_tag}" != "MIRROR-SYNC" ]]; then
        _reb_log "[ERROR] Failed to create staging dir '${stage_dir}'."
      fi
      return 1
    }

    if (( ${total_sz:-0} <= 0 )); then
      if [[ "${utype}" == "file" ]]; then
        total_sz="$(stat -c '%s' "${src_br}/${urel}" 2>/dev/null || echo 0)"
      else
        local _st_l
        _st_l="$(pelago_dir_file_stats "${src_br}/${urel}")"
        total_sz="${_st_l##* }"
      fi
    fi
    local src_lbl dst_lbl _sd_chk
    src_lbl="$(pelago_branch_disk_name "${src_br}")"
    for _sd_chk in "${STAGING_DIRS[@]}"; do
      if [[ "${src_br}" == "${_sd_chk}" && "${src_br}" != *"/${BRANCH_SUBDIR}" ]]; then
        src_lbl="$(basename "${src_br}")"
      fi
    done
    if [[ "${op_tag}" == "MIRROR-SYNC" ]]; then
      dst_lbl="mirror:$(basename "${dst_br}")"
    else
      dst_lbl="$(pelago_branch_disk_name "${dst_br}")"
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
      "${op_tag}" "${VAULT_NAME}" "${src_lbl}" "${dst_lbl}" "${utype}" "${total_sz:-0}" "$(date +%s)" "${urel}" \
      > "${stage_dir}/.pelago-meta" 2>/dev/null || true

    local rsync_opts=(-aW --inplace --fsync)
    if (( non_posix == 1 )); then
      rsync_opts=(-rtW --no-perms --no-owner --no-group --omit-dir-times --modify-window=2 --inplace --fsync)
    fi

    if [[ "${utype}" == "dir" ]]; then
      local src_tree dst_tree
      rsync "${rsync_opts[@]}" "${src_br}/${urel}/" "${stage_dir}/" || rsync_rc=$?
      if (( rsync_rc != 0 )); then
        _REB_LAST_RSYNC_RC="${rsync_rc}"
        rm -rf "${stage_dir}" 2>/dev/null || true
        if [[ "${op_tag}" != "MIRROR-SYNC" ]]; then
          _reb_log "[ERROR] rsync failed (rc=${rsync_rc}) replicating dir '${urel}'."
        fi
        return 1
      fi
      src_tree="$(pelago_dir_tree_digest "${src_br}/${urel}" "${non_posix}")"
      dst_tree="$(pelago_dir_tree_digest "${stage_dir}" "${non_posix}")"
      if [[ "${src_tree}" == "missing" || "${src_tree}" != "${dst_tree}" ]]; then
        rm -rf "${stage_dir}" 2>/dev/null || true
        _reb_log "[ERROR] Directory integrity mismatch replicating '${urel}' (src=${src_tree} vs dst=${dst_tree})."
        return 1
      fi
      rm -f "${stage_dir}/.pelago-meta" 2>/dev/null || true
      if [[ "${rel_parent}" != "." ]]; then
        mkdir -p "${dst_br}/${rel_parent}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
      fi
      if [[ -d "${dst_br}/${urel}" ]]; then
        if [[ -n "${archive_root}" ]]; then
          mkdir -p "$(dirname "${archive_root}/${urel}")" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
          if [[ -e "${archive_root}/${urel}" ]]; then
            rm -rf "${archive_root}/${urel}" 2>/dev/null || true
          fi
          mv -T "${dst_br}/${urel}" "${archive_root}/${urel}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
          _REB_LAST_COPY_ARCHIVED=1
          mv -T "${stage_dir}" "${dst_br}/${urel}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
        else
          local old_dir="${dst_br}/.rebalance.old-${token}"
          mv -T "${dst_br}/${urel}" "${old_dir}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
          mv -T "${stage_dir}" "${dst_br}/${urel}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
          rm -rf "${old_dir}" 2>/dev/null || true
        fi
      else
        mv -T "${stage_dir}" "${dst_br}/${urel}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
      fi
    else
      local src_sz dst_sz
      src_sz="$(stat -c '%s' "${src_br}/${urel}" 2>/dev/null || echo 0)"
      rsync "${rsync_opts[@]}" "${src_br}/${urel}" "${stage_dir}/payload" || rsync_rc=$?
      if (( rsync_rc != 0 )); then
        _REB_LAST_RSYNC_RC="${rsync_rc}"
        rm -rf "${stage_dir}" 2>/dev/null || true
        if [[ "${op_tag}" != "MIRROR-SYNC" ]]; then
          _reb_log "[ERROR] rsync failed (rc=${rsync_rc}) replicating file '${urel}'."
        fi
        return 1
      fi
      dst_sz="$(stat -c '%s' "${stage_dir}/payload" 2>/dev/null || echo 0)"
      if (( src_sz <= 0 || dst_sz != src_sz )); then
        rm -rf "${stage_dir}" 2>/dev/null || true
        _reb_log "[ERROR] File size mismatch replicating '${urel}' (${dst_sz} != ${src_sz})."
        return 1
      fi
      rm -f "${stage_dir}/.pelago-meta" 2>/dev/null || true
      if [[ "${rel_parent}" != "." ]]; then
        mkdir -p "${dst_br}/${rel_parent}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
      fi
      if [[ -n "${archive_root}" && -f "${dst_br}/${urel}" ]]; then
        mkdir -p "$(dirname "${archive_root}/${urel}")" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
        mv -f "${dst_br}/${urel}" "${archive_root}/${urel}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
        _REB_LAST_COPY_ARCHIVED=1
      fi
      mv -f "${stage_dir}/payload" "${dst_br}/${urel}" || { rm -rf "${stage_dir}" 2>/dev/null || true; return 1; }
      rmdir "${stage_dir}" 2>/dev/null || rm -rf "${stage_dir}" 2>/dev/null || true
    fi
  }

  _reb_reap_space_on_disk() {
    local slot="$1" target_avail="$2" cur_avail="$3" reason="$4"
    [[ -n "${DISK_POOL:-}" ]] || return 1
    (( REPLICATION >= 1 )) || return 1
    local deficit=$(( target_avail - cur_avail ))
    (( deficit > 0 )) || return 0

    local vault_branch="${DISK_MOUNT_BASE}/disk${slot}/${BRANCH_SUBDIR}"
    local reap_vaults=() rv rv_conf rv_info rv_repl rv_prio
    while IFS= read -r rv; do
      [[ -n "${rv}" && "${rv}" != "${VAULT_NAME}" ]] || continue
      rv_conf="${PELAGO_CONF_DIR}/${rv}.conf"
      [[ -f "${rv_conf}" ]] || continue
      rv_info="$(bash -c 'source "$1" 2>/dev/null; printf "%s\t%s" "${REPLICATION:-1}" "${REBALANCE_PRIORITY:-50}"' _ "${rv_conf}")"
      IFS=$'\t' read -r rv_repl rv_prio <<< "${rv_info}"
      [[ "${rv_repl}" =~ ^-?[0-9]+$ ]] || rv_repl=1
      (( rv_repl < 0 )) || continue
      [[ "${rv_prio}" =~ ^[0-9]+$ ]] || rv_prio=50
      reap_vaults+=("${rv_prio} ${rv}")
    done < <(pelago_vaults_in_pool "${DISK_POOL}")

    (( ${#reap_vaults[@]} > 0 )) || return 1
    local sorted_rvs=()
    mapfile -t sorted_rvs < <(printf '%s\n' "${reap_vaults[@]}" | sort -n -k1,1 -k2,2 | awk '{print $2}')

    local freed=0 rv_entry mt utype usize urel r_dir
    for rv in "${sorted_rvs[@]}"; do
      r_dir="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${BRANCH_SUBDIR:-}"' _ "${PELAGO_CONF_DIR}/${rv}.conf")"
      r_dir="${DISK_MOUNT_BASE}/disk${slot}/${r_dir}"
      [[ -d "${r_dir}" ]] || continue

      while IFS=$'\t' read -r mt utype usize urel; do
        [[ -n "${urel}" ]] || continue
        [[ -z "${SIM_REAPED_UNITS[${r_dir}:${urel}]:-}" ]] || continue
        _reb_log "[WARN] [REAP] Reaping ${utype} disk${slot}:${urel} ($(pelago_format_bytes "${usize}")) from REPLICATION=-1 vault '${rv}' for '${VAULT_NAME}' (${reason})"
        if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
          SIM_REAPED_UNITS["${r_dir}:${urel}"]=1
          SIM_BRANCH_AVAIL_DELTA["${vault_branch}"]=$(( ${SIM_BRANCH_AVAIL_DELTA["${vault_branch}"]:-0} + usize ))
          sim_reap_count=$(( sim_reap_count + 1 ))
          sim_reap_bytes=$(( sim_reap_bytes + usize ))
        else
          if [[ "${utype}" == "dir" ]]; then
            rm -rf "${r_dir}/${urel}"
          else
            rm -f "${r_dir}/${urel}"
          fi
          if [[ "${PELAGO_TEST_MODE:-0}" == "1" && -f "${vault_branch}/.pelago-test-df" ]]; then
            local _t_tot _t_used
            read -r _t_tot _t_used < "${vault_branch}/.pelago-test-df"
            _t_used=$(( _t_used - usize ))
            (( _t_used < 0 )) && _t_used=0
            printf '%s %s\n' "${_t_tot}" "${_t_used}" > "${vault_branch}/.pelago-test-df"
          fi
          pelago_record_reap_event "${DISK_POOL}" "${rv}" "${VAULT_NAME}" "disk${slot}" "${utype}" "${urel}" "${usize}"
        fi
        freed=$(( freed + usize ))
        (( freed >= deficit )) && break 2
      done < <(
        (
          pelago_load_vault "${rv}" >/dev/null 2>&1 || exit 0
          while IFS=$'\t' read -r -d '' utype usize urel; do
            if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${r_dir}/${urel}"; then
              continue
            fi
            mt="$(stat -c '%Y' "${r_dir}/${urel}" 2>/dev/null || echo 0)"
            printf '%s\t%s\t%s\t%s\n' "${mt}" "${utype}" "${usize}" "${urel}"
          done < <(pelago_scan_units_in_root "${r_dir}")
        ) | sort -n -k1,1
      )
    done

    (( freed >= deficit ))
  }

  _reb_enforce_min_free_headroom() {
    (( REPLICATION >= 1 )) || return 0
    [[ -n "${DISK_POOL:-}" ]] || return 0
    pelago_scan_rw_branches || return 0
    local i dname slot reaped_any=0
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      if (( BRANCH_AVAIL[i] < min_avail_bytes )); then
        dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
        slot="${dname#disk}"
        if _reb_reap_space_on_disk "${slot}" "${min_avail_bytes}" "${BRANCH_AVAIL[i]}" "min-free headroom"; then
          reaped_any=1
        fi
      fi
    done
    if (( reaped_any == 1 )); then
      pelago_scan_rw_branches || true
    fi
  }

  _reb_sim_incoming_write() {
    [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || return 0
    (( incoming_bytes > 0 )) || return 0
    _reb_log "Simulating incoming write of $(pelago_format_bytes "${incoming_bytes}") into '${VAULT_NAME}'..."
    local rem="${incoming_bytes}"
    while (( rem > 0 )); do
      pelago_scan_rw_branches || break
      local best_i=-1 best_avail=-1 i
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        if (( BRANCH_AVAIL[i] > best_avail )); then
          best_avail="${BRANCH_AVAIL[i]}"
          best_i="${i}"
        fi
      done
      (( best_i != -1 )) || break
      local headroom=$(( BRANCH_AVAIL[best_i] - min_avail_bytes ))
      if (( headroom > 0 )); then
        local take="${rem}"
        (( headroom < take )) && take="${headroom}"
        SIM_BRANCH_AVAIL_DELTA["${RW_BRANCHES[best_i]}"]=$(( ${SIM_BRANCH_AVAIL_DELTA["${RW_BRANCHES[best_i]}"]:-0} - take ))
        rem=$(( rem - take ))
        continue
      fi
      # No drive has headroom above min_avail_bytes; try reaping REPLICATION=-1 units
      local reaped_ok=0 dname slot
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
        slot="${dname#disk}"
        if _reb_reap_space_on_disk "${slot}" "$(( min_avail_bytes + rem ))" "${BRANCH_AVAIL[i]}" "incoming write"; then
          reaped_ok=1
          break
        fi
        # Even partial reap may have freed some bytes; check if avail increased
        pelago_scan_rw_branches || break
        if (( BRANCH_AVAIL[i] > min_avail_bytes )); then
          reaped_ok=1
          break
        fi
      done
      if (( reaped_ok == 0 )); then
        _reb_log "[WARN] Insufficient reclaimable space: $(pelago_format_bytes "${rem}") of simulated incoming write could not fit."
        break
      fi
    done
    pelago_scan_rw_branches || true
  }

  if [[ "${mode}" != "mirrors-only" ]]; then
    _reb_enforce_min_free_headroom
    _reb_sim_incoming_write
  fi

  # 3b. Per-vault replication reconciliation (REPLICATION > 1)
  _reb_sync_replicas() {
    pelago_scan_ro_branches
    if (( RO_BRANCH_MISSING == 1 )); then
      _reb_log_passive "WARN" "[WARN] One or more configured SEED_PATHS paths are missing/unmounted; skipping replication reconciliation." "SEED-MISSING"
      return 0
    fi
    (( REPLICATION > 1 && (${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]}) >= 2 )) || return 0
    _reb_scan_replica_state
    if (( ${#UNDER_REPLICATED_UNITS[@]} == 0 && ${#OVER_REPLICATED_UNITS[@]} == 0 && ${#STALE_REPLICA_UNITS[@]} == 0 )); then
      return 0
    fi

    local urel_list=() urel
    for urel in "${!REPL_UNIT_BRANCHES[@]}"; do
      urel_list+=("${urel}")
    done
    if (( ${#urel_list[@]} > 1 )); then
      IFS=$'\n' read -r -d '' -a urel_list < <(printf '%s\n' "${urel_list[@]}" | sort && printf '\0') || true
    fi

    local max_par
    max_par="$(pelago_effective_parallel_limit)"

    local changes=0
    local urel
    # Helper to populate cur_rw_branches, cur_ro_branches, auth_br, utype, usize for a unit
    _reb_load_unit_replica_ctx() {
      local _u="$1"
      utype="${REPL_UNIT_TYPE[${_u}]}"
      usize="${REPL_UNIT_SIZE[${_u}]}"
      cur_rw_branches=()
      cur_ro_branches=()
      local b_idx skip_u=0
      for (( b_idx = 0; b_idx < ${#RW_BRANCHES[@]}; b_idx++ )); do
        if [[ "${utype}" == "dir" && -d "${RW_BRANCHES[b_idx]}/${_u}" ]]; then
          if pelago_dir_has_excluded_files "${RW_BRANCHES[b_idx]}/${_u}"; then
            skip_u=1
            break
          fi
          cur_rw_branches+=("${RW_BRANCHES[b_idx]}")
        elif [[ "${utype}" == "file" && -f "${RW_BRANCHES[b_idx]}/${_u}" ]]; then
          cur_rw_branches+=("${RW_BRANCHES[b_idx]}")
        fi
      done
      for (( b_idx = 0; b_idx < ${#RO_BRANCHES[@]}; b_idx++ )); do
        if [[ "${utype}" == "dir" && -d "${RO_BRANCHES[b_idx]}/${_u}" ]]; then
          if pelago_dir_has_excluded_files "${RO_BRANCHES[b_idx]}/${_u}"; then
            skip_u=1
            break
          fi
          cur_ro_branches+=("${RO_BRANCHES[b_idx]}")
        elif [[ "${utype}" == "file" && -f "${RO_BRANCHES[b_idx]}/${_u}" ]]; then
          cur_ro_branches+=("${RO_BRANCHES[b_idx]}")
        fi
      done
      local cur_src_branches=("${cur_rw_branches[@]}" "${cur_ro_branches[@]}")
      local xbr
      _reb_nonwarm_staging_dirs
      for xbr in "${NC_BRANCHES[@]}" "${DRAINED_BRANCHES[@]}" "${REB_NONWARM_STAGE_DIRS[@]}"; do
        if [[ "${utype}" == "dir" && -d "${xbr}/${_u}" ]]; then
          if pelago_dir_has_excluded_files "${xbr}/${_u}"; then
            skip_u=1
            break
          fi
          cur_src_branches+=("${xbr}")
        elif [[ "${utype}" == "file" && -f "${xbr}/${_u}" ]]; then
          cur_src_branches+=("${xbr}")
        fi
      done
      (( skip_u == 0 && ${#cur_src_branches[@]} > 0 )) || return 1

      auth_br="${cur_src_branches[0]}"
      local best_m=-1 best_s=-1 br m_val s_val
      for br in "${cur_src_branches[@]}"; do
        if [[ "${utype}" == "file" ]]; then
          m_val="$(stat -c '%Y' "${br}/${_u}" 2>/dev/null || echo 0)"
          s_val="$(stat -c '%s' "${br}/${_u}" 2>/dev/null || echo 0)"
          if (( m_val > best_m || (m_val == best_m && s_val > best_s) )); then
            best_m="${m_val}"
            best_s="${s_val}"
            auth_br="${br}"
          fi
        else
          m_val="$(find "${br}/${_u}" -type f -printf '%T@\n' 2>/dev/null | awk 'BEGIN{m=0} {if ($1+0 > m) m=$1+0} END{printf "%.0f", m * 1000}')"
          if (( m_val > best_m )); then
            best_m="${m_val}"
            auth_br="${br}"
          fi
        fi
      done
      return 0
    }

    # Phase A: Reconcile any stale replicas on RW branches only
    for urel in "${urel_list[@]}"; do
      pelago_scan_rw_branches || return 0
      pelago_scan_ro_branches
      local utype usize cur_rw_branches cur_ro_branches auth_br
      _reb_load_unit_replica_ctx "${urel}" || continue

      local auth_sig b_sig br
      if [[ "${utype}" == "file" ]]; then
        auth_sig="$(stat -c '%s:%Y' "${auth_br}/${urel}" 2>/dev/null || echo 0:0)"
      else
        auth_sig="$(pelago_dir_tree_digest "${auth_br}/${urel}")"
      fi
      for br in "${cur_rw_branches[@]}"; do
        [[ "${br}" == "${auth_br}" ]] && continue
        if [[ "${utype}" == "file" ]]; then
          b_sig="$(stat -c '%s:%Y' "${br}/${urel}" 2>/dev/null || echo 0:0)"
        else
          b_sig="$(pelago_dir_tree_digest "${br}/${urel}")"
        fi
        if [[ "${b_sig}" != "${auth_sig}" ]]; then
          _reb_log "[REPLICATE-SYNC] Updating stale ${utype} replica $(pelago_branch_disk_name "${br}"):${urel} from $(pelago_branch_disk_name "${auth_br}")"
          _reb_copy_unit_to_branch "${utype}" "${auth_br}" "${br}" "${urel}" "REPLICATE-SYNC" "${usize}" || return 1
          if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
            sim_copy_count=$(( sim_copy_count + 1 ))
            sim_copy_bytes=$(( sim_copy_bytes + usize ))
          fi
          changes=$(( changes + 1 ))
        fi
      done
    done

    # Phase B: Replicate to additional RW branches up to TARGET_REPLICAS (parallel across disjoint spindles)
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || (( max_par <= 1 )); then
      for urel in "${urel_list[@]}"; do
        pelago_scan_rw_branches || return 0
        pelago_scan_ro_branches
        local utype usize cur_rw_branches cur_ro_branches auth_br
        _reb_load_unit_replica_ctx "${urel}" || continue
        while (( (${#cur_rw_branches[@]} + ${#cur_ro_branches[@]}) < TARGET_REPLICAS )); do
          pelago_scan_rw_branches || return 0
          _reb_scan_branch_summaries
          _reb_compute_extremes

          local dst_idx=-1 best_surplus=0 i br
          for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
            local already=0
            for br in "${cur_rw_branches[@]}"; do
              if [[ "${br}" == "${RW_BRANCHES[i]}" ]]; then
                already=1
                break
              fi
            done
            (( already == 0 )) || continue
            (( BRANCH_AVAIL[i] >= usize + min_avail_bytes )) || continue
            if (( dst_idx == -1 || BRANCH_SURPLUS[i] > best_surplus )); then
              dst_idx="${i}"
              best_surplus="${BRANCH_SURPLUS[i]}"
            fi
          done

          if (( dst_idx == -1 && REPLICATION >= 1 )) && [[ -n "${DISK_POOL:-}" ]]; then
            local cand_i=-1 cand_avail=-1 already
            for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
              already=0
              for br in "${cur_rw_branches[@]}"; do
                [[ "${br}" == "${RW_BRANCHES[i]}" ]] && { already=1; break; }
              done
              (( already == 0 )) || continue
              if (( BRANCH_AVAIL[i] > cand_avail )); then
                cand_avail="${BRANCH_AVAIL[i]}"
                cand_i="${i}"
              fi
            done
            if (( cand_i != -1 )); then
              local c_slot
              c_slot="$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")"
              c_slot="${c_slot#disk}"
              if _reb_reap_space_on_disk "${c_slot}" "$(( usize + min_avail_bytes ))" "${BRANCH_AVAIL[cand_i]}" "replication target=${TARGET_REPLICAS}"; then
                pelago_scan_rw_branches || return 0
                dst_idx="${cand_i}"
              fi
            fi
          fi

          if (( dst_idx == -1 )); then
            _reb_log_passive "WARN" "[WARN] Insufficient free space to replicate '${urel}' to ${TARGET_REPLICAS} copies." "REPL-NOSPC:${urel}"
            break
          fi

          local dst_br="${RW_BRANCHES[dst_idx]}"
          _reb_log "[REPLICATE] Copying ${utype} $(pelago_branch_disk_name "${auth_br}"):${urel} ($(pelago_format_bytes "${usize}")) -> $(pelago_branch_disk_name "${dst_br}")"
          _reb_copy_unit_to_branch "${utype}" "${auth_br}" "${dst_br}" "${urel}" "REPLICATE" "${usize}" || return 1
          if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
            _reb_sim_record_copy "${dst_br}" "${urel}" "${usize}"
          fi
          cur_rw_branches+=("${dst_br}")
          changes=$(( changes + 1 ))
        done
      done
    else
      declare -A repl_busy_disk=()
      declare -A repl_active_pids=()
      declare -A repl_pid_src_disk=()
      declare -A repl_pid_dst_disk=()
      declare -A repl_pid_urel=()
      declare -A repl_pid_dst_br=()
      declare -A repl_unit_inflight=()
      declare -A repl_unit_dst_inflight=()

      while true; do
        pelago_scan_rw_branches || break
        pelago_scan_ro_branches
        _reb_scan_branch_summaries
        _reb_compute_extremes

        local cap_hit=0
        for urel in "${urel_list[@]}"; do
          (( ${#repl_active_pids[@]} >= max_par )) && { cap_hit=1; break; }
          local utype usize cur_rw_branches cur_ro_branches auth_br
          _reb_load_unit_replica_ctx "${urel}" || continue
          local inf_u="${repl_unit_inflight[${urel}]:-0}"
          while (( (${#cur_rw_branches[@]} + ${#cur_ro_branches[@]} + inf_u) < TARGET_REPLICAS )); do
            (( ${#repl_active_pids[@]} >= max_par )) && { cap_hit=1; break 2; }
            local src_disk=""
            if _reb_is_pool_disk_branch "${auth_br}"; then
              src_disk="$(pelago_branch_disk_name "${auth_br}")"
              [[ -n "${repl_busy_disk[${src_disk}]:-}" ]] && break
            fi

            local dst_idx=-1 best_surplus=0 i br dname
            for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
              dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
              [[ -z "${repl_busy_disk[${dname}]:-}" ]] || continue
              [[ -z "${repl_unit_dst_inflight[${urel}:${RW_BRANCHES[i]}]:-}" ]] || continue
              local already=0
              for br in "${cur_rw_branches[@]}"; do
                if [[ "${br}" == "${RW_BRANCHES[i]}" ]]; then
                  already=1
                  break
                fi
              done
              (( already == 0 )) || continue
              (( BRANCH_AVAIL[i] >= usize + min_avail_bytes )) || continue
              if (( dst_idx == -1 || BRANCH_SURPLUS[i] > best_surplus )); then
                dst_idx="${i}"
                best_surplus="${BRANCH_SURPLUS[i]}"
              fi
            done

            if (( dst_idx == -1 && REPLICATION >= 1 )) && [[ -n "${DISK_POOL:-}" ]]; then
              local cand_i=-1 cand_avail=-1 already
              for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
                dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
                [[ -z "${repl_busy_disk[${dname}]:-}" ]] || continue
                [[ -z "${repl_unit_dst_inflight[${urel}:${RW_BRANCHES[i]}]:-}" ]] || continue
                already=0
                for br in "${cur_rw_branches[@]}"; do
                  [[ "${br}" == "${RW_BRANCHES[i]}" ]] && { already=1; break; }
                done
                (( already == 0 )) || continue
                if (( BRANCH_AVAIL[i] > cand_avail )); then
                  cand_avail="${BRANCH_AVAIL[i]}"
                  cand_i="${i}"
                fi
              done
              if (( cand_i != -1 )); then
                local c_slot
                c_slot="$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")"
                c_slot="${c_slot#disk}"
                if _reb_reap_space_on_disk "${c_slot}" "$(( usize + min_avail_bytes ))" "${BRANCH_AVAIL[cand_i]}" "replication target=${TARGET_REPLICAS}"; then
                  pelago_scan_rw_branches || break 2
                  _reb_scan_branch_summaries
                  _reb_compute_extremes
                  (( BRANCH_AVAIL[cand_i] >= usize + min_avail_bytes )) && dst_idx="${cand_i}"
                fi
              fi
            fi

            if (( dst_idx == -1 )); then
              (( ${#repl_active_pids[@]} == 0 )) && _reb_log_passive "WARN" "[WARN] Insufficient free space to replicate '${urel}' to ${TARGET_REPLICAS} copies." "REPL-NOSPC:${urel}"
              break
            fi

            local dst_br="${RW_BRANCHES[dst_idx]}"
            local dst_disk
            dst_disk="$(pelago_branch_disk_name "${dst_br}")"
            _reb_log "[REPLICATE] Copying ${utype} $(pelago_branch_disk_name "${auth_br}"):${urel} ($(pelago_format_bytes "${usize}")) -> ${dst_disk}"

            repl_busy_disk["${dst_disk}"]=1
            [[ -n "${src_disk}" ]] && repl_busy_disk["${src_disk}"]=1
            BRANCH_AVAIL[dst_idx]=$(( BRANCH_AVAIL[dst_idx] - usize ))
            (( BRANCH_AVAIL[dst_idx] < 0 )) && BRANCH_AVAIL[dst_idx]=0
            BRANCH_SURPLUS[dst_idx]=$(( BRANCH_SURPLUS[dst_idx] - usize ))
            repl_unit_inflight["${urel}"]=$(( ${repl_unit_inflight[${urel}]:-0} + 1 ))
            inf_u=$(( inf_u + 1 ))
            repl_unit_dst_inflight["${urel}:${dst_br}"]=1
            cur_rw_branches+=("${dst_br}")

            (
              _reb_copy_unit_to_branch "${utype}" "${auth_br}" "${dst_br}" "${urel}" "REPLICATE" "${usize}"
            ) &
            local wpid=$!
            repl_active_pids["${wpid}"]=1
            repl_pid_src_disk["${wpid}"]="${src_disk}"
            repl_pid_dst_disk["${wpid}"]="${dst_disk}"
            repl_pid_urel["${wpid}"]="${urel}"
            repl_pid_dst_br["${wpid}"]="${dst_br}"
            changes=$(( changes + 1 ))
          done
        done

        (( ${#repl_active_pids[@]} > 0 )) || break
        local done_pid="" w_rc=0
        wait -n -p done_pid "${!repl_active_pids[@]}" || w_rc=$?
        local rel_sd="${repl_pid_src_disk[${done_pid}]}"
        local rel_dd="${repl_pid_dst_disk[${done_pid}]}"
        local rel_u="${repl_pid_urel[${done_pid}]}"
        local rel_dbr="${repl_pid_dst_br[${done_pid}]}"
        [[ -n "${rel_sd}" ]] && unset "repl_busy_disk[${rel_sd}]"
        [[ -n "${rel_dd}" ]] && unset "repl_busy_disk[${rel_dd}]"
        repl_unit_inflight["${rel_u}"]=$(( ${repl_unit_inflight[${rel_u}]:-1} - 1 ))
        unset "repl_unit_dst_inflight[${rel_u}:${rel_dbr}]"
        unset "repl_active_pids[${done_pid}]" "repl_pid_src_disk[${done_pid}]" "repl_pid_dst_disk[${done_pid}]" "repl_pid_urel[${done_pid}]" "repl_pid_dst_br[${done_pid}]"
        if (( w_rc != 0 )); then
          wait "${!repl_active_pids[@]}" 2>/dev/null || true
          return 1
        fi
        (( cap_hit == 0 || cap_hit == 1 )) || true
      done
    fi

    # Phase C: Prune excess RW replicas only (RO branches are never deleted from)
    for urel in "${urel_list[@]}"; do
      pelago_scan_rw_branches || return 0
      pelago_scan_ro_branches
      local utype usize cur_rw_branches cur_ro_branches auth_br
      _reb_load_unit_replica_ctx "${urel}" || continue
      while (( (${#cur_rw_branches[@]} + ${#cur_ro_branches[@]}) > TARGET_REPLICAS && ${#cur_rw_branches[@]} > 0 )); do
        pelago_scan_rw_branches || return 0
        _reb_scan_branch_summaries
        _reb_compute_extremes

        local victim_pos=-1 lowest_surplus=0 p i
        for (( p = 0; p < ${#cur_rw_branches[@]}; p++ )); do
          [[ "${cur_rw_branches[p]}" == "${auth_br}" ]] && continue
          local p_surplus=0
          for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
            if [[ "${RW_BRANCHES[i]}" == "${cur_rw_branches[p]}" ]]; then
              p_surplus="${BRANCH_SURPLUS[i]}"
              break
            fi
          done
          if (( victim_pos == -1 || p_surplus < lowest_surplus )); then
            victim_pos="${p}"
            lowest_surplus="${p_surplus}"
          fi
        done

        (( victim_pos != -1 )) || break
        local victim_br="${cur_rw_branches[victim_pos]}"
        _reb_log "[REPLICATE-PRUNE] Removing excess ${utype} replica $(pelago_branch_disk_name "${victim_br}"):${urel} (target=${TARGET_REPLICAS})"
        if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
          _reb_sim_record_delete "${victim_br}" "${urel}" "${usize}"
        elif [[ "${utype}" == "dir" ]]; then
          rm -rf "${victim_br}/${urel}"
        else
          rm -f "${victim_br}/${urel}"
        fi
        unset 'cur_rw_branches[victim_pos]'
        cur_rw_branches=("${cur_rw_branches[@]}")
        changes=$(( changes + 1 ))
      done
    done

    if (( changes > 0 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      _reb_prune_empty_unit_shadows
      pelago_sync_spanning_dirs
    fi
  }

  if [[ "${mode}" != "mirrors-only" ]] && (( REPLICATION > 1 )); then
    _reb_sync_replicas || return 1
  fi

  # 3c. Drain evacuated units off DRAINED_BRANCHES (=RO pool disks)
  _reb_drain_branches() {
    pelago_scan_ro_branches
    (( ${#DRAINED_BRANCHES[@]} > 0 )) || return 0
    if (( REPLICATION <= 0 )); then
      _reb_log_passive "DRAIN-SKIP" "[DRAIN-SKIP] Vault '${VAULT_NAME}' has REPLICATION=${REPLICATION} (ephemeral); skipping drain." "DRAIN-SKIP:${REPLICATION}"
      return 0
    fi

    local max_par
    max_par="$(pelago_effective_parallel_limit)"

    local drain_changes=0 dbr utype usize urel
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || (( max_par <= 1 || ${#DRAINED_BRANCHES[@]} < 2 || REPLICATION > 1 )); then
      for dbr in "${DRAINED_BRANCHES[@]}"; do
        while IFS=$'\t' read -r -d '' utype usize urel; do
          if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${dbr}/${urel}"; then
            continue
          fi
          pelago_scan_rw_branches || return 0
          pelago_scan_ro_branches
          local healthy_cnt=0 br
          if (( REPLICATION > 1 )); then
            local tgt_r="${REPLICATION}"
            local max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
            (( tgt_r <= max_r )) || tgt_r="${max_r}"
            for br in "${RW_BRANCHES[@]}" "${RO_BRANCHES[@]}"; do
              [[ -n "${SIM_SIMULATED_DELETED[${br}:${urel}]:-}" ]] && continue
              if [[ -n "${SIM_SIMULATED_PRESENT[${br}:${urel}]:-}" ]] || [[ "${utype}" == "dir" && -d "${br}/${urel}" ]] || [[ "${utype}" == "file" && -f "${br}/${urel}" ]]; then
                healthy_cnt=$(( healthy_cnt + 1 ))
              fi
            done
            if (( healthy_cnt >= tgt_r && tgt_r >= 1 )); then
              _reb_log "[DRAIN] Removing drained ${utype} $(pelago_branch_disk_name "${dbr}"):${urel} (${healthy_cnt} healthy replica(s) verified)"
              if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
                _reb_sim_record_delete "${dbr}" "${urel}" "${usize}"
              elif [[ "${utype}" == "dir" ]]; then
                rm -rf "${dbr}/${urel}"
              else
                rm -f "${dbr}/${urel}"
              fi
              drain_changes=$(( drain_changes + 1 ))
            else
              _reb_log_passive "WARN" "[WARN] Deferring drain removal of $(pelago_branch_disk_name "${dbr}"):${urel} (healthy=${healthy_cnt} < target=${tgt_r})." "DRAIN-DEFER:${urel}"
            fi
          else
            # REPLICATION == 1: move unit to highest-surplus healthy RW branch
            _reb_scan_branch_summaries
            _reb_compute_extremes
            local dst_idx=-1 best_surplus=0 i
            for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
              (( BRANCH_AVAIL[i] >= usize + min_avail_bytes )) || continue
              if (( dst_idx == -1 || BRANCH_SURPLUS[i] > best_surplus )); then
                dst_idx="${i}"
                best_surplus="${BRANCH_SURPLUS[i]}"
              fi
            done
            if (( dst_idx == -1 )) && [[ -n "${DISK_POOL:-}" ]]; then
              local cand_i=-1 cand_avail=-1
              for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
                if (( BRANCH_AVAIL[i] > cand_avail )); then
                  cand_avail="${BRANCH_AVAIL[i]}"
                  cand_i="${i}"
                fi
              done
              if (( cand_i != -1 )); then
                local c_slot
                c_slot="$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")"
                c_slot="${c_slot#disk}"
                if _reb_reap_space_on_disk "${c_slot}" "$(( usize + min_avail_bytes ))" "${BRANCH_AVAIL[cand_i]}" "drain"; then
                  pelago_scan_rw_branches || return 0
                  dst_idx="${cand_i}"
                fi
              fi
            fi
            if (( dst_idx == -1 )); then
              _reb_log_passive "WARN" "[WARN] Insufficient free space on healthy RW branches to drain '${urel}'." "DRAIN-NOSPC:${urel}"
              continue
            fi
            local dst_br="${RW_BRANCHES[dst_idx]}"
            _reb_log "[DRAIN] Moving ${utype} $(pelago_branch_disk_name "${dbr}"):${urel} ($(pelago_format_bytes "${usize}")) -> $(pelago_branch_disk_name "${dst_br}")"
            _reb_copy_unit_to_branch "${utype}" "${dbr}" "${dst_br}" "${urel}" "DRAIN" "${usize}" || return 1
            if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
              _reb_sim_record_copy "${dst_br}" "${urel}" "${usize}"
              _reb_sim_record_delete "${dbr}" "${urel}" "${usize}"
            elif [[ "${utype}" == "dir" ]]; then
              pelago_safe_remove_copied_tree "${dbr}/${urel}" "${dst_br}/${urel}"
            else
              rm -f "${dbr}/${urel}"
            fi
            drain_changes=$(( drain_changes + 1 ))
          fi
        done < <(pelago_scan_units_in_root "${dbr}")
      done
    else
      # Rolling parallel drain across multiple drained branches onto distinct healthy RW spindles
      declare -A dr_busy_disk=() dr_active_pids=() dr_pid_sd=() dr_pid_dd=() dr_pid_unit=() dr_inflight=()
      while true; do
        pelago_scan_rw_branches || break
        pelago_scan_ro_branches
        _reb_scan_branch_summaries
        _reb_compute_extremes

        local dispatched=0
        for dbr in "${DRAINED_BRANCHES[@]}"; do
          (( ${#dr_active_pids[@]} >= max_par )) && break
          local s_disk
          s_disk="$(pelago_branch_disk_name "${dbr}")"
          [[ -z "${dr_busy_disk[${s_disk}]:-}" ]] || continue
          while IFS=$'\t' read -r -d '' utype usize urel; do
            (( ${#dr_active_pids[@]} >= max_par )) && break 2
            [[ -z "${dr_inflight[${dbr}:${urel}]:-}" ]] || continue
            if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${dbr}/${urel}"; then
              continue
            fi
            local dst_idx=-1 best_surplus=0 i dname
            for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
              dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
              [[ -z "${dr_busy_disk[${dname}]:-}" ]] || continue
              (( BRANCH_AVAIL[i] >= usize + min_avail_bytes )) || continue
              if (( dst_idx == -1 || BRANCH_SURPLUS[i] > best_surplus )); then
                dst_idx="${i}"
                best_surplus="${BRANCH_SURPLUS[i]}"
              fi
            done
            if (( dst_idx == -1 )) && [[ -n "${DISK_POOL:-}" ]]; then
              local cand_i=-1 cand_avail=-1
              for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
                dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
                [[ -z "${dr_busy_disk[${dname}]:-}" ]] || continue
                if (( BRANCH_AVAIL[i] > cand_avail )); then
                  cand_avail="${BRANCH_AVAIL[i]}"
                  cand_i="${i}"
                fi
              done
              if (( cand_i != -1 )); then
                local c_slot
                c_slot="$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")"
                c_slot="${c_slot#disk}"
                if _reb_reap_space_on_disk "${c_slot}" "$(( usize + min_avail_bytes ))" "${BRANCH_AVAIL[cand_i]}" "drain"; then
                  pelago_scan_rw_branches || break 2
                  _reb_scan_branch_summaries
                  _reb_compute_extremes
                  (( BRANCH_AVAIL[cand_i] >= usize + min_avail_bytes )) && dst_idx="${cand_i}"
                fi
              fi
            fi
            if (( dst_idx == -1 )); then
              (( ${#dr_active_pids[@]} == 0 )) && _reb_log_passive "WARN" "[WARN] Insufficient free space on healthy RW branches to drain '${urel}'." "DRAIN-NOSPC:${urel}"
              continue
            fi
            local dst_br="${RW_BRANCHES[dst_idx]}" dst_disk
            dst_disk="$(pelago_branch_disk_name "${dst_br}")"
            _reb_log "[DRAIN] Moving ${utype} ${s_disk}:${urel} ($(pelago_format_bytes "${usize}")) -> ${dst_disk}"
            dr_busy_disk["${s_disk}"]=1
            dr_busy_disk["${dst_disk}"]=1
            dr_inflight["${dbr}:${urel}"]=1
            BRANCH_AVAIL[dst_idx]=$(( BRANCH_AVAIL[dst_idx] - usize ))
            (( BRANCH_AVAIL[dst_idx] < 0 )) && BRANCH_AVAIL[dst_idx]=0
            BRANCH_SURPLUS[dst_idx]=$(( BRANCH_SURPLUS[dst_idx] - usize ))
            (
              _reb_copy_unit_to_branch "${utype}" "${dbr}" "${dst_br}" "${urel}" "DRAIN" "${usize}" || exit 1
              if [[ "${utype}" == "dir" ]]; then
                pelago_safe_remove_copied_tree "${dbr}/${urel}" "${dst_br}/${urel}"
              else
                rm -f "${dbr}/${urel}"
              fi
            ) &
            local wpid=$!
            dr_active_pids["${wpid}"]=1
            dr_pid_sd["${wpid}"]="${s_disk}"
            dr_pid_dd["${wpid}"]="${dst_disk}"
            dr_pid_unit["${wpid}"]="${dbr}:${urel}"
            drain_changes=$(( drain_changes + 1 ))
            dispatched=1
            break
          done < <(pelago_scan_units_in_root "${dbr}")
        done

        (( ${#dr_active_pids[@]} > 0 )) || break
        local done_pid="" w_rc=0
        wait -n -p done_pid "${!dr_active_pids[@]}" || w_rc=$?
        unset "dr_busy_disk[${dr_pid_sd[${done_pid}]}]" "dr_busy_disk[${dr_pid_dd[${done_pid}]}]" "dr_inflight[${dr_pid_unit[${done_pid}]}]"
        unset "dr_active_pids[${done_pid}]" "dr_pid_sd[${done_pid}]" "dr_pid_dd[${done_pid}]" "dr_pid_unit[${done_pid}]"
        if (( w_rc != 0 )); then
          wait "${!dr_active_pids[@]}" 2>/dev/null || true
          return 1
        fi
        (( dispatched == 0 || dispatched == 1 )) || true
      done
    fi

    if (( drain_changes > 0 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      _reb_prune_empty_unit_shadows
      pelago_sync_spanning_dirs
    fi
  }

  if [[ "${mode}" != "mirrors-only" ]]; then
    _reb_drain_branches || return 1
  fi

  _reb_escape_find_pat() {
    pelago_escape_find_pat "$@"
  }

  _reb_fd_is_writable() {
    pelago_fd_is_writable "$@"
  }

  _reb_scan_open_writers_under() {
    local s_dir="$1"
    declare -gA REB_STAGE_OPEN_WRITERS=()
    local canon esc_s esc_c find_args=() fd_link target pid fd rel
    esc_s="$(pelago_escape_find_pat "${s_dir}")"
    find_args=(-lname "${esc_s}/*")
    canon="$(readlink -f -- "${s_dir}" 2>/dev/null || printf '%s' "${s_dir}")"
    if [[ "${canon}" != "${s_dir}" ]]; then
      esc_c="$(pelago_escape_find_pat "${canon}")"
      find_args+=(-o -lname "${esc_c}/*")
    fi
    while IFS=$'\t' read -r -d '' fd_link target; do
      [[ -n "${fd_link}" && -n "${target}" ]] || continue
      pid="${fd_link#/proc/}"
      fd="${pid#*/fd/}"
      pid="${pid%%/fd/*}"
      pelago_fd_is_writable "${pid}" "${fd}" || continue
      if [[ "${target}" == "${s_dir}/"* ]]; then
        rel="${target#"${s_dir}/"}"
        REB_STAGE_OPEN_WRITERS["${rel}"]=1
      elif [[ "${target}" == "${canon}/"* ]]; then
        rel="${target#"${canon}/"}"
        REB_STAGE_OPEN_WRITERS["${rel}"]=1
      fi
    done < <(find /proc/[0-9]*/fd \( "${find_args[@]}" \) -printf '%p\t%l\0' 2>/dev/null || true)
  }

  _reb_staging_file_has_open_writer() {
    pelago_staging_file_has_open_writer "$@"
  }

  _reb_sync_stage_parent_dir_mtime() {
    local src_file="$1" stage_file="$2"
    local src_dir stage_dir
    src_dir="$(dirname "${src_file}")"
    stage_dir="$(dirname "${stage_file}")"
    if [[ -d "${src_dir}" && -d "${stage_dir}" ]]; then
      touch -r "${src_dir}" "${stage_dir}" 2>/dev/null || true
    fi
  }

  _reb_join_csv() {
    local _old_ifs="${IFS}"
    IFS=','
    printf '%s' "$*"
    IFS="${_old_ifs}"
  }

  _reb_count_csv() {
    local csv="${1:-}"
    if [[ -z "${csv}" ]]; then
      echo 0
      return 0
    fi
    local -a arr=()
    IFS=',' read -r -a arr <<< "${csv}"
    echo "${#arr[@]}"
  }

  _reb_find_file_hdd_branches() {
    local rel_file="$1" exp_sz="$2" exp_mt="$3"
    REB_FOUND_CLEAN_BRANCHES=()
    REB_FOUND_CLEAN_DISKS=()
    local br hsz hmt
    for br in "${RW_BRANCHES[@]}" "${RO_BRANCHES[@]}"; do
      [[ "${SIM_SIMULATED_DELETED[${br}:${rel_file}]:-0}" == "1" ]] && continue
      if [[ "${SIM_SIMULATED_PRESENT[${br}:${rel_file}]:-0}" == "1" ]]; then
        REB_FOUND_CLEAN_BRANCHES+=("${br}")
        REB_FOUND_CLEAN_DISKS+=("$(pelago_branch_disk_name "${br}")")
      elif [[ -f "${br}/${rel_file}" ]]; then
        hsz="$(stat -c '%s' "${br}/${rel_file}" 2>/dev/null || echo -1)"
        hmt="$(stat -c '%Y' "${br}/${rel_file}" 2>/dev/null || echo -1)"
        if (( hsz == exp_sz && hmt >= exp_mt )); then
          REB_FOUND_CLEAN_BRANCHES+=("${br}")
          REB_FOUND_CLEAN_DISKS+=("$(pelago_branch_disk_name "${br}")")
        fi
      fi
    done
  }

  _reb_pick_rw_branch_for_file() {
    local rel_file="$1" fsize="$2"
    shift 2
    declare -A _used_br=()
    local u
    for u in "$@"; do
      [[ -n "${u}" ]] && _used_br["${u}"]=1
    done

    _reb_scan_branch_summaries
    _reb_compute_extremes

    local dst_idx=-1 best_score=0 i score br
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      br="${RW_BRANCHES[i]}"
      [[ -z "${_used_br[${br}]:-}" ]] || continue
      (( BRANCH_AVAIL[i] >= fsize + min_avail_bytes )) || continue
      if [[ "${BALANCE_STRATEGY}" == "pack" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "yield" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "disabled" ]]; then
        score="${BRANCH_AVAIL[i]}"
      else
        score="${BRANCH_SURPLUS[i]}"
      fi
      if (( dst_idx == -1 || score > best_score )); then
        dst_idx="${i}"
        best_score="${score}"
      fi
    done

    if (( dst_idx == -1 && REPLICATION >= 1 )) && [[ -n "${DISK_POOL:-}" ]]; then
      local cand_i=-1 cand_avail=-1
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        br="${RW_BRANCHES[i]}"
        [[ -z "${_used_br[${br}]:-}" ]] || continue
        if (( BRANCH_AVAIL[i] > cand_avail )); then
          cand_avail="${BRANCH_AVAIL[i]}"
          cand_i="${i}"
        fi
      done
      if (( cand_i != -1 )); then
        local c_slot
        c_slot="$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")"
        c_slot="${c_slot#disk}"
        if _reb_reap_space_on_disk "${c_slot}" "$(( fsize + min_avail_bytes ))" "${BRANCH_AVAIL[cand_i]}" "stage-sync"; then
          pelago_scan_rw_branches || return 1
          _reb_scan_branch_summaries
          _reb_compute_extremes
          if (( BRANCH_AVAIL[cand_i] >= fsize + min_avail_bytes )); then
            dst_idx="${cand_i}"
          fi
        fi
      fi
    fi

    (( dst_idx != -1 )) || return 1
    REB_PICKED_RW_BRANCH="${RW_BRANCHES[dst_idx]}"
    return 0
  }

  _reb_sync_stage_file_to_hdd() {
    local s_dir="$1" rel_file="$2" fsize="$3" fmtime="$4" eff_r="$5"
    REB_SYNC_CLEAN_CNT=0
    REB_SYNC_DISKS_CSV=""
    REB_SYNC_COPIED=0

    pelago_unit_root_for_relpath "${rel_file}"
    local utype="${PELAGO_UNIT_TYPE}" urel="${PELAGO_UNIT_REL}"

    _reb_find_file_hdd_branches "${rel_file}" "${fsize}" "${fmtime}"
    declare -A _clean_set=()
    local br
    for br in "${REB_FOUND_CLEAN_BRANCHES[@]}"; do
      _clean_set["${br}"]=1
    done
    local clean_cnt="${#REB_FOUND_CLEAN_BRANCHES[@]}"
    local clean_disks=("${REB_FOUND_CLEAN_DISKS[@]}")

    if (( clean_cnt >= eff_r )); then
      REB_SYNC_CLEAN_CNT="${clean_cnt}"
      REB_SYNC_DISKS_CSV="$(_reb_join_csv "${clean_disks[@]}")"
      return 0
    fi

    local needed=$(( eff_r - clean_cnt ))
    local target_branches=() skipped_owner_cnt=0 br_i have_summary=0
    for (( br_i = 0; br_i < ${#RW_BRANCHES[@]}; br_i++ )); do
      br="${RW_BRANCHES[br_i]}"
      [[ -z "${_clean_set[${br}]:-}" ]] || continue
      local owns_unit=0
      if [[ "${utype}" == "dir" ]]; then
        if [[ "${SIM_SIMULATED_PRESENT[${br}:${urel}]:-0}" == "1" || -d "${br}/${urel}" ]]; then
          owns_unit=1
        fi
      elif [[ -f "${br}/${rel_file}" ]]; then
        owns_unit=1
      fi
      (( owns_unit == 1 )) || continue

      (( have_summary == 0 )) && { _reb_scan_branch_summaries; have_summary=1; }
      local owner_ok=0
      if (( BRANCH_AVAIL[br_i] >= fsize + min_avail_bytes )); then
        owner_ok=1
      elif (( REPLICATION >= 1 )) && [[ -n "${DISK_POOL:-}" ]]; then
        local c_slot
        c_slot="$(pelago_branch_disk_name "${br}")"
        c_slot="${c_slot#disk}"
        if _reb_reap_space_on_disk "${c_slot}" "$(( fsize + min_avail_bytes ))" "${BRANCH_AVAIL[br_i]}" "stage-sync"; then
          pelago_scan_rw_branches || break
          _reb_scan_branch_summaries
          if (( br_i < ${#RW_BRANCHES[@]} )) && [[ "${RW_BRANCHES[br_i]}" == "${br}" ]] && (( BRANCH_AVAIL[br_i] >= fsize + min_avail_bytes )); then
            owner_ok=1
          fi
        fi
      fi
      _clean_set["${br}"]=1
      if (( owner_ok == 1 )); then
        target_branches+=("${br}")
        (( ${#target_branches[@]} >= needed )) && break
      else
        skipped_owner_cnt=$(( skipped_owner_cnt + 1 ))
      fi
    done

    local exclude_list=("${!_clean_set[@]}")
    while (( ${#target_branches[@]} < needed && (clean_cnt + ${#target_branches[@]} + skipped_owner_cnt) < eff_r )); do
      if ! _reb_pick_rw_branch_for_file "${rel_file}" "${fsize}" "${exclude_list[@]}"; then
        break
      fi
      target_branches+=("${REB_PICKED_RW_BRANCH}")
      _clean_set["${REB_PICKED_RW_BRANCH}"]=1
      exclude_list+=("${REB_PICKED_RW_BRANCH}")
    done

    if (( ${#target_branches[@]} == 0 )); then
      REB_SYNC_CLEAN_CNT="${clean_cnt}"
      REB_SYNC_DISKS_CSV="$(_reb_join_csv "${clean_disks[@]}")"
      return 1
    fi

    local dst_br dst_disk copied_any=0
    for dst_br in "${target_branches[@]}"; do
      dst_disk="$(pelago_branch_disk_name "${dst_br}")"
      _reb_copy_unit_to_branch "file" "${s_dir}" "${dst_br}" "${rel_file}" "STAGE-SYNC" "${fsize}" || return 1
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        _reb_sim_record_copy "${dst_br}" "${rel_file}" "${fsize}"
        SIM_SIMULATED_PRESENT["${dst_br}:${urel}"]=1
        SIM_SIMULATED_PRESENT["${dst_br}:${rel_file}"]=1
        sim_stage_sync_count=$(( sim_stage_sync_count + 1 ))
        sim_stage_sync_bytes=$(( sim_stage_sync_bytes + fsize ))
      fi
      clean_disks+=("${dst_disk}")
      clean_cnt=$(( clean_cnt + 1 ))
      copied_any=1
    done

    REB_SYNC_COPIED="${copied_any}"
    REB_SYNC_CLEAN_CNT="${clean_cnt}"
    REB_SYNC_DISKS_CSV="$(_reb_join_csv "${clean_disks[@]}")"
    (( clean_cnt >= eff_r ))
  }

  _reb_verify_and_evict_stage_file() {
    local s_dir="$1" rel_file="$2" reason="$3" age_sec="$4" eff_r="$5" log_tag="${6:-STAGE-EVICT}"
    REB_LAST_EVICT_BYTES=0

    [[ "${SIM_SIMULATED_DELETED[${s_dir}:${rel_file}]:-0}" != "1" ]] || return 2
    [[ -f "${s_dir}/${rel_file}" ]] || return 2

    local cur_sz cur_mt
    cur_sz="$(stat -c '%s' "${s_dir}/${rel_file}" 2>/dev/null || echo 0)"
    cur_mt="$(stat -c '%Y' "${s_dir}/${rel_file}" 2>/dev/null || echo 0)"
    if [[ "${STAGE_CAT_ALIVE[${rel_file}]:-0}" != "1" || "${cur_sz}" != "${STAGE_CAT_SIZE[${rel_file}]:-}" || "${cur_mt}" != "${STAGE_CAT_MTIME[${rel_file}]:-}" ]]; then
      return 2
    fi

    if [[ "${PELAGO_SIMULATE:-0}" != "1" ]] && _reb_staging_file_has_open_writer "${s_dir}/${rel_file}"; then
      _reb_log "[STAGE-DEFER] Skipping eviction of ${s_dir}:${rel_file} (active open writer FD)"
      return 3
    fi

    _reb_find_file_hdd_branches "${rel_file}" "${cur_sz}" "${cur_mt}"
    local live_cnt="${#REB_FOUND_CLEAN_BRANCHES[@]}"
    if (( live_cnt < eff_r || live_cnt < 1 )); then
      _reb_log_passive "WARN" "[WARN] [${log_tag}] Deferring eviction of ${s_dir}:${rel_file} (live HDD copies=${live_cnt} < required=${eff_r})." "STAGE-DEFER:${s_dir}:${rel_file}"
      return 4
    fi

    local orig="${STAGE_CAT_ORIGIN[${rel_file}]:-write}"
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      _reb_sim_record_delete "${s_dir}" "${rel_file}" "${cur_sz}"
      if [[ "${log_tag}" == "STAGE-FLUSH" ]]; then
        sim_stage_flush_count=$(( sim_stage_flush_count + 1 ))
        sim_stage_flush_bytes=$(( sim_stage_flush_bytes + cur_sz ))
      else
        sim_stage_evict_count=$(( sim_stage_evict_count + 1 ))
        sim_stage_evict_bytes=$(( sim_stage_evict_bytes + cur_sz ))
      fi
    else
      rm -f "${s_dir}/${rel_file}" || return 1
    fi

    STAGE_CAT_ALIVE["${rel_file}"]=0
    REB_LAST_EVICT_BYTES="${cur_sz}"
    _reb_log "[${log_tag}] Evicted (${reason}, age=${age_sec}s, origin=${orig}) ${s_dir}:${rel_file} ($(pelago_format_bytes "${cur_sz}")) (verified ${live_cnt} live HDD replica(s))"
    return 0
  }

  _reb_reclaim_pool_staging_space() {
    local s_root="$1" s_dir="$2" eff_hw_pct="$3" eff_lw_pct="$4" eff_minfree_b="$5"
    REB_RECLAIMED_POOL_BYTES=0
    [[ -n "${DISK_POOL:-}" ]] || return 0

    local dfs s_total=0 s_avail=0 s_used_pct=0
    _reb_refresh_stage_df() {
      dfs="$(pelago_staging_df_bytes "${s_dir}" "${s_root}")"
      s_total="${dfs%% *}"
      s_avail="${dfs##* }"
      [[ "${s_total:-}" =~ ^[0-9]+$ ]] || s_total=0
      [[ "${s_avail:-}" =~ ^[0-9]+$ ]] || s_avail=0
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_dir}"]:-0} ))
        if [[ "${s_root}" != "${s_dir}" ]]; then
          s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_root}"]:-0} ))
        fi
        (( s_avail < 0 )) && s_avail=0
      fi
      s_used_pct=0
      (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
    }
    _reb_refresh_stage_df
    (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_minfree_b ) )) || return 0

    local lw_target_avail=$(( (s_total * (100 - eff_lw_pct) + 99) / 100 ))
    (( eff_lw_pct == eff_hw_pct )) && lw_target_avail=$(( lw_target_avail + 1 ))
    local target_avail="${eff_minfree_b}"
    (( lw_target_avail > target_avail )) && target_avail="${lw_target_avail}"

    local sib_v cands_raw=()
    while IFS= read -r sib_v; do
      [[ -n "${sib_v}" && "${sib_v}" != "${VAULT_NAME}" ]] || continue
      while IFS= read -r -d '' _cline; do
        [[ -n "${_cline}" ]] && cands_raw+=("${_cline}")
      done < <(
        (
          unset PELAGO_CONF
          if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
            unset PELAGO_TEST_BRANCHES
            export PELAGO_TEST_AUTO_BRANCHES=1
          fi
          pelago_load_vault "${sib_v}" >/dev/null 2>&1 || exit 0
          (( STAGING_WARM_ACTIVE == 1 && REPLICATION >= 1 )) || exit 0
          local _si _sib_sdir=""
          for (( _si = 0; _si < ${#STAGING_DIRS[@]}; _si++ )); do
            if [[ "${STAGING_SCOPES[_si]:-}" == "pool" && "${STAGING_ROOTS[_si]:-}" == "${s_root}" ]]; then
              _sib_sdir="${STAGING_DIRS[_si]}"
              break
            fi
          done
          [[ -n "${_sib_sdir}" && -d "${_sib_sdir}" ]] || exit 0
          pelago_stage_catalog_load "${_sib_sdir}"
          local k mt sz
          for k in "${STAGE_CAT_KEYS[@]}"; do
            [[ "${STAGE_CAT_ALIVE[${k}]:-0}" == "1" ]] || continue
            [[ -f "${_sib_sdir}/${k}" ]] || continue
            sz="$(stat -c '%s' "${_sib_sdir}/${k}" 2>/dev/null || echo 0)"
            mt="$(stat -c '%Y' "${_sib_sdir}/${k}" 2>/dev/null || echo 0)"
            [[ "${sz}" == "${STAGE_CAT_SIZE[${k}]:-}" && "${mt}" == "${STAGE_CAT_MTIME[${k}]:-}" ]] || continue
            printf '%s\t%s\t%s\t%s\t%s\0' "${mt}" "${sib_v}" "${_sib_sdir}" "${sz}" "${k}"
          done
        ) 2>/dev/null || true
      )
    done < <(pelago_vaults_in_pool "${DISK_POOL}")

    (( ${#cands_raw[@]} > 0 )) || return 0
    local sorted_cands=()
    while IFS= read -r -d '' _cline; do
      [[ -n "${_cline}" ]] && sorted_cands+=("${_cline}")
    done < <(printf '%s\0' "${cands_raw[@]}" | sort -z -n -k1,1)

    local now_ep idx=0
    now_ep="$(_reb_now_epoch)"
    declare -A attempted_cands=()
    while (( s_used_pct >= eff_hw_pct || s_used_pct > eff_lw_pct || s_avail < eff_minfree_b )); do
      local deficit=$(( target_avail - s_avail ))
      (( deficit > 0 )) || deficit=1
      local batch_bytes=0 batch_sibs=()
      declare -A batch_by_sib=()
      while (( idx < ${#sorted_cands[@]} )); do
        local line="${sorted_cands[idx]}"
        idx=$(( idx + 1 ))
        local mt sv ss sz rel
        IFS=$'\t' read -r mt sv ss sz rel <<< "${line}"
        local ck="${sv}:${rel}"
        [[ -z "${attempted_cands[${ck}]:-}" ]] || continue
        attempted_cands["${ck}"]=1
        if [[ -z "${batch_by_sib[${sv}]:-}" ]]; then
          batch_sibs+=("${sv}")
          batch_by_sib["${sv}"]="${rel}"
        else
          batch_by_sib["${sv}"]+=$'\t'"${rel}"
        fi
        batch_bytes=$(( batch_bytes + sz ))
        (( batch_bytes >= deficit )) && break
      done
      (( ${#batch_sibs[@]} > 0 )) || break

      local sv req_rels evicted_line rc_sib=0
      for sv in "${batch_sibs[@]}"; do
        req_rels="${batch_by_sib[${sv}]}"
        while IFS= read -r evicted_line; do
          [[ -n "${evicted_line}" ]] || continue
          if [[ "${evicted_line}" == SIMDEL$'\t'* ]]; then
            local _tag _sd_p _rk _rsz
            IFS=$'\t' read -r _tag _sd_p _rk _rsz <<< "${evicted_line}"
            _reb_sim_record_delete "${_sd_p}" "${_rk}" "${_rsz}"
            if [[ "${s_root}" != "${_sd_p}" ]]; then
              SIM_BRANCH_AVAIL_DELTA["${s_root}"]=$(( ${SIM_BRANCH_AVAIL_DELTA["${s_root}"]:-0} + _rsz ))
            fi
            sim_stage_evict_count=$(( sim_stage_evict_count + 1 ))
            sim_stage_evict_bytes=$(( sim_stage_evict_bytes + _rsz ))
            REB_RECLAIMED_POOL_BYTES=$(( REB_RECLAIMED_POOL_BYTES + _rsz ))
          elif [[ "${evicted_line}" == FREED$'\t'* ]]; then
            local _ft _fsz="${evicted_line#FREED$'\t'}"
            [[ "${_fsz}" =~ ^[0-9]+$ ]] && REB_RECLAIMED_POOL_BYTES=$(( REB_RECLAIMED_POOL_BYTES + _fsz ))
          else
            _reb_log "${evicted_line}"
          fi
        done < <(
          (
            unset PELAGO_CONF
            if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
              unset PELAGO_TEST_BRANCHES
              export PELAGO_TEST_AUTO_BRANCHES=1
            fi
            pelago_load_vault "${sv}" >/dev/null 2>&1 || exit 0
            pelago_scan_rw_branches >/dev/null 2>&1 || exit 0
            pelago_scan_ro_branches >/dev/null 2>&1 || true
            local _si _sib_sdir="" _eff_r=1 _max_r=1
            for (( _si = 0; _si < ${#STAGING_DIRS[@]}; _si++ )); do
              if [[ "${STAGING_SCOPES[_si]:-}" == "pool" && "${STAGING_ROOTS[_si]:-}" == "${s_root}" ]]; then
                _sib_sdir="${STAGING_DIRS[_si]}"
                break
              fi
            done
            [[ -n "${_sib_sdir}" && -d "${_sib_sdir}" ]] || exit 0
            (( REPLICATION > 1 )) && _eff_r="${REPLICATION}"
            _max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
            (( _max_r > 0 && _eff_r > _max_r )) && _eff_r="${_max_r}"

            pelago_stage_catalog_load "${_sib_sdir}"
            local -a _req_arr=()
            IFS=$'\t' read -r -a _req_arr <<< "${req_rels}"
            local _rk _age _fmt _sib_changed=0
            _reb_log_reclaim_helper() {
              printf '%s\n' "$1"
            }
            for _rk in "${_req_arr[@]}"; do
              [[ -n "${_rk}" && -f "${_sib_sdir}/${_rk}" ]] || continue
              _fmt="$(stat -c '%Y' "${_sib_sdir}/${_rk}" 2>/dev/null || echo "${now_ep}")"
              _age=$(( now_ep - _fmt ))
              (( _age < 0 )) && _age=0
              if [[ "${PELAGO_SIMULATE:-0}" != "1" ]] && _reb_staging_file_has_open_writer "${_sib_sdir}/${_rk}"; then
                continue
              fi
              local _csz _cmt
              _csz="$(stat -c '%s' "${_sib_sdir}/${_rk}" 2>/dev/null || echo 0)"
              _cmt="$(stat -c '%Y' "${_sib_sdir}/${_rk}" 2>/dev/null || echo 0)"
              if [[ "${STAGE_CAT_ALIVE[${_rk}]:-0}" != "1" || "${_csz}" != "${STAGE_CAT_SIZE[${_rk}]:-}" || "${_cmt}" != "${STAGE_CAT_MTIME[${_rk}]:-}" ]]; then
                continue
              fi
              _reb_find_file_hdd_branches "${_rk}" "${_csz}" "${_cmt}"
              if (( ${#REB_FOUND_CLEAN_BRANCHES[@]} < _eff_r || ${#REB_FOUND_CLEAN_BRANCHES[@]} < 1 )); then
                continue
              fi
              if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
                printf 'SIMDEL\t%s\t%s\t%s\n' "${_sib_sdir}" "${_rk}" "${_csz}"
              else
                rm -f "${_sib_sdir}/${_rk}" || continue
                printf 'FREED\t%s\n' "${_csz}"
              fi
              STAGE_CAT_ALIVE["${_rk}"]=0
              _sib_changed=1
              printf '[STAGE-RECLAIM] Evicted sibling (%s) warm file %s:%s (%s) (age=%ds, verified %d live HDD replica(s))\n' \
                "${sv}" "${_sib_sdir}" "${_rk}" "$(pelago_format_bytes "${_csz}")" "${_age}" "${#REB_FOUND_CLEAN_BRANCHES[@]}"
            done
            if (( _sib_changed == 1 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
              pelago_stage_catalog_save "${_sib_sdir}" || true
              find "${_sib_sdir}" -mindepth 1 -depth -type d -not -name '.scratch' -not -name '.temp' -not -path '*/.scratch/*' -not -path '*/.temp/*' -empty -delete 2>/dev/null || true
            fi
          ) 2>/dev/null || rc_sib=$?
        )
        _reb_refresh_stage_df
      done
    done
  }

  _reb_flush_staging_warm() {
    local s_idx="$1"
    local s_dir="${STAGING_DIRS[s_idx]}"
    local s_root="${STAGING_ROOTS[s_idx]:-${s_dir}}"
    local s_scope="${STAGING_SCOPES[s_idx]:-vault}"
    local s_ttl="${STAGING_TTLS[s_idx]}"
    local eff_minfree_b="${STAGING_MINFREE_B[s_idx]:-${min_avail_bytes}}"
    local eff_hw_pct="${STAGING_HW_PCT[s_idx]:-${STAGING_HIGH_WATER_PCT:-75}}"
    local eff_lw_pct="${STAGING_LW_PCT[s_idx]:-${STAGING_LOW_WATER_PCT:-65}}"
    local force_dir=0
    [[ "${PELAGO_FORCE_FLUSH_STAGE:-}" == "${s_dir}" ]] && force_dir=1

    pelago_scan_rw_branches || return 0
    pelago_scan_ro_branches
    local eff_r=1 max_r=1
    (( REPLICATION > 1 )) && eff_r="${REPLICATION}"
    max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
    (( max_r > 0 )) || return 0
    (( eff_r > max_r )) && eff_r="${max_r}"

    pelago_stage_catalog_load "${s_dir}"
    local cat_dirty=0 now_epoch
    now_epoch="$(_reb_now_epoch)"

    # Prune catalog entries whose files were deleted outside Pelago
    local ck
    for ck in "${STAGE_CAT_KEYS[@]}"; do
      if [[ "${STAGE_CAT_ALIVE[${ck}]:-0}" == "1" && ! -f "${s_dir}/${ck}" ]]; then
        STAGE_CAT_ALIVE["${ck}"]=0
        cat_dirty=1
      fi
    done

    local dfs s_total=0 s_avail=0 s_used_pct=0
    _reb_warm_refresh_df() {
      dfs="$(pelago_staging_df_bytes "${s_dir}" "${s_root}")"
      s_total="${dfs%% *}"
      s_avail="${dfs##* }"
      [[ "${s_total:-}" =~ ^[0-9]+$ ]] || s_total=0
      [[ "${s_avail:-}" =~ ^[0-9]+$ ]] || s_avail=0
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_dir}"]:-0} ))
        if [[ "${s_root}" != "${s_dir}" ]]; then
          s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_root}"]:-0} ))
        fi
        (( s_avail < 0 )) && s_avail=0
      fi
      s_used_pct=0
      (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
    }
    _reb_warm_refresh_df

    if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      _reb_scan_open_writers_under "${s_dir}"
    else
      declare -gA REB_STAGE_OPEN_WRITERS=()
    fi

    local scanned_files=()
    local fsz fmt frel
    while IFS=$'\t' read -r -d '' fsz fmt frel; do
      [[ -n "${frel}" ]] || continue
      scanned_files+=("${fmt}"$'\t'"${fsz}"$'\t'"${frel}")
    done < <(pelago_scan_files_in_root "${s_dir}" | sort -z -t $'\t' -n -k2,2)

    local s_dir_changes=0 preempted_yield=0
    local entry_line
    for entry_line in "${scanned_files[@]}"; do
      IFS=$'\t' read -r fmt fsz frel <<< "${entry_line}"
      [[ -n "${frel}" ]] || continue
      [[ "${SIM_SIMULATED_DELETED[${s_dir}:${frel}]:-0}" == "1" ]] && continue

      if (( s_dir_changes > 0 )) && _reb_check_higher_priority_urgent >/dev/null; then
        (( cat_dirty == 1 )) && pelago_stage_catalog_save "${s_dir}" || true
        cat_dirty=0
        _reb_yield_to_higher_priority_siblings "stage-sync" || true
        _reb_warm_refresh_df
        preempted_yield=1
      fi

      [[ -z "${REB_STAGE_OPEN_WRITERS[${frel}]:-}" ]] || continue

      local idle_sec=$(( now_epoch - fmt ))
      (( idle_sec < 0 )) && idle_sec=0

      local cat_clean=0 cat_dcnt=0
      if [[ "${STAGE_CAT_ALIVE[${frel}]:-0}" == "1" && "${STAGE_CAT_SIZE[${frel}]:-}" == "${fsz}" && "${STAGE_CAT_MTIME[${frel}]:-}" == "${fmt}" ]]; then
        cat_dcnt="$(_reb_count_csv "${STAGE_CAT_DISKS[${frel}]:-}")"
        (( cat_dcnt >= eff_r )) && cat_clean=1
      fi
      (( cat_clean == 0 )) || continue

      local space_viol=0
      (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_minfree_b ) )) && space_viol=1
      if (( force_dir == 0 && space_viol == 0 && idle_sec < ${STAGING_SYNC_DELAY_SEC:-0} )); then
        continue
      fi

      pelago_scan_rw_branches || break
      pelago_scan_ro_branches

      if ! _reb_sync_stage_file_to_hdd "${s_dir}" "${frel}" "${fsz}" "${fmt}" "${eff_r}"; then
        if (( REB_SYNC_CLEAN_CNT > 0 )); then
          if [[ -z "${STAGE_CAT_ALIVE[${frel}]+_}" ]]; then STAGE_CAT_KEYS+=("${frel}"); fi
          STAGE_CAT_SIZE["${frel}"]="${fsz}"
          STAGE_CAT_MTIME["${frel}"]="${fmt}"
          STAGE_CAT_DISKS["${frel}"]="${REB_SYNC_DISKS_CSV}"
          STAGE_CAT_SYNCED["${frel}"]="${now_epoch}"
          STAGE_CAT_ORIGIN["${frel}"]="${STAGE_CAT_ORIGIN[${frel}]:-write}"
          STAGE_CAT_ALIVE["${frel}"]=1
          cat_dirty=1
        fi
        _reb_log_passive "WARN" "[WARN] [STAGE-SYNC] Deferred syncing ${s_dir}:${frel} (replicas=${REB_SYNC_CLEAN_CNT} < target=${eff_r})." "STAGE-NOSPC:${frel}"
        continue
      fi

      # Ensure file was not modified concurrently while rsync ran
      if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
        local post_sz post_mt
        post_sz="$(stat -c '%s' "${s_dir}/${frel}" 2>/dev/null || echo -1)"
        post_mt="$(stat -c '%Y' "${s_dir}/${frel}" 2>/dev/null || echo -1)"
        if [[ "${post_sz}" != "${fsz}" || "${post_mt}" != "${fmt}" ]]; then
          _reb_log "[STAGE-DEFER] Staging file ${s_dir}:${frel} changed mid-sync; will re-sync cleanly next pass."
          continue
        fi
      fi

      if [[ -z "${STAGE_CAT_ALIVE[${frel}]+_}" ]]; then STAGE_CAT_KEYS+=("${frel}"); fi
      STAGE_CAT_SIZE["${frel}"]="${fsz}"
      STAGE_CAT_MTIME["${frel}"]="${fmt}"
      STAGE_CAT_DISKS["${frel}"]="${REB_SYNC_DISKS_CSV}"
      STAGE_CAT_SYNCED["${frel}"]="${now_epoch}"
      STAGE_CAT_ORIGIN["${frel}"]="write"
      STAGE_CAT_ALIVE["${frel}"]=1
      cat_dirty=1

      if (( REB_SYNC_COPIED == 1 )); then
        _reb_log "[STAGE-SYNC] Replicated ${s_dir}:${frel} ($(pelago_format_bytes "${fsz}")) -> ${REB_SYNC_DISKS_CSV} (retained warm on staging)"
      else
        _reb_log "[STAGE-CATALOG] Verified existing HDD replica(s) for ${s_dir}:${frel} -> ${REB_SYNC_DISKS_CSV}"
      fi
      s_dir_changes=$(( s_dir_changes + 1 ))
      flush_changes=$(( flush_changes + 1 ))

      # If already past TTL, forced, or space-violated on initial write-through sync, unlink immediately
      # (for space violations, defer to Stage 2 LRU if older backed warm files already exist).
      local do_imm_flush=0
      if (( force_dir == 1 || idle_sec >= s_ttl )); then
        do_imm_flush=1
      elif (( space_viol == 1 )); then
        local has_older_cat=0 _ock _omt
        for _ock in "${STAGE_CAT_KEYS[@]}"; do
          [[ "${_ock}" != "${frel}" && "${STAGE_CAT_ALIVE[${_ock}]:-0}" == "1" && -f "${s_dir}/${_ock}" ]] || continue
          _omt="${STAGE_CAT_MTIME[${_ock}]:-0}"
          if (( _omt <= fmt )); then
            has_older_cat=1
            break
          fi
        done
        if (( has_older_cat == 0 )); then
          if [[ "${s_scope}" == "pool" ]]; then
            _reb_reclaim_pool_staging_space "${s_root}" "${s_dir}" "${eff_hw_pct}" "${eff_lw_pct}" "${eff_minfree_b}"
            if (( REB_RECLAIMED_POOL_BYTES > 0 )); then
              s_dir_changes=$(( s_dir_changes + 1 ))
              flush_changes=$(( flush_changes + 1 ))
            fi
            _reb_warm_refresh_df
            if (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_minfree_b ) )); then
              space_viol=1
            else
              space_viol=0
            fi
          fi
          (( space_viol == 1 )) && do_imm_flush=1
        fi
      fi
      if (( do_imm_flush == 1 )); then
        local fl_reason="ttl"
        (( force_dir == 1 )) && fl_reason="force"
        if (( idle_sec < s_ttl && space_viol == 1 )); then
          if (( s_total > 0 && s_avail < eff_minfree_b )); then
            fl_reason="min-free"
          else
            fl_reason="high-water"
          fi
        fi
        if _reb_verify_and_evict_stage_file "${s_dir}" "${frel}" "${fl_reason}" "${idle_sec}" "${eff_r}" "STAGE-FLUSH"; then
          cat_dirty=1
          s_avail=$(( s_avail + REB_LAST_EVICT_BYTES ))
          (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
          s_dir_changes=$(( s_dir_changes + 1 ))
          flush_changes=$(( flush_changes + 1 ))
        fi
      fi
    done

    # Stage 2: Evict TTL-expired or space-violated backed warm files oldest-first
    now_epoch="$(_reb_now_epoch)"
    _reb_warm_refresh_df
    local evict_for_space=0
    if (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_minfree_b ) )); then
      evict_for_space=1
    fi

    local evict_cands=()
    for ck in "${STAGE_CAT_KEYS[@]}"; do
      [[ "${STAGE_CAT_ALIVE[${ck}]:-0}" == "1" ]] || continue
      [[ -f "${s_dir}/${ck}" ]] || continue
      [[ "${SIM_SIMULATED_DELETED[${s_dir}:${ck}]:-0}" == "1" ]] && continue
      fmt="$(stat -c '%Y' "${s_dir}/${ck}" 2>/dev/null || echo "${now_epoch}")"
      local sy="${STAGE_CAT_SYNCED[${ck}]:-0}"
      evict_cands+=("${fmt}"$'\t'"${sy}"$'\t'"${ck}")
    done

    if (( ${#evict_cands[@]} > 0 )); then
      local sorted_evicts=()
      mapfile -t sorted_evicts < <(printf '%s\n' "${evict_cands[@]}" | sort -n -k1,1 -k2,2)
      local eline esy age ev_reason
      for eline in "${sorted_evicts[@]}"; do
        IFS=$'\t' read -r fmt esy ck <<< "${eline}"
        [[ -n "${ck}" ]] || continue
        if (( evict_for_space == 1 )) && (( s_used_pct < eff_hw_pct && s_used_pct <= eff_lw_pct && s_avail >= eff_minfree_b )); then
          evict_for_space=0
        fi
        age=$(( now_epoch - fmt ))
        (( age < 0 )) && age=0
        ev_reason=""
        if (( force_dir == 1 )); then
          ev_reason="force"
        elif (( age >= s_ttl )); then
          ev_reason="ttl"
        elif (( evict_for_space == 1 )); then
          if (( s_total > 0 && s_avail < eff_minfree_b )); then
            ev_reason="min-free"
          else
            ev_reason="high-water"
          fi
        else
          continue
        fi

        if _reb_verify_and_evict_stage_file "${s_dir}" "${ck}" "${ev_reason}" "${age}" "${eff_r}" "STAGE-EVICT"; then
          cat_dirty=1
          s_avail=$(( s_avail + REB_LAST_EVICT_BYTES ))
          (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
          s_dir_changes=$(( s_dir_changes + 1 ))
          flush_changes=$(( flush_changes + 1 ))
        fi
      done
    fi

    if (( cat_dirty == 1 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      pelago_stage_catalog_save "${s_dir}" || true
    fi

    # Stage 3: Cross-vault pool staging reclamation if still in space violation
    _reb_warm_refresh_df
    if [[ "${s_scope}" == "pool" ]] && (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_minfree_b ) )); then
      _reb_reclaim_pool_staging_space "${s_root}" "${s_dir}" "${eff_hw_pct}" "${eff_lw_pct}" "${eff_minfree_b}"
      if (( REB_RECLAIMED_POOL_BYTES > 0 )); then
        flush_changes=$(( flush_changes + 1 ))
        s_dir_changes=$(( s_dir_changes + 1 ))
      fi
    fi

    if (( s_dir_changes > 0 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      find "${s_dir}" -mindepth 1 -depth -type d -not -name '.scratch' -not -name '.temp' -not -path '*/.scratch/*' -not -path '*/.temp/*' -empty -delete 2>/dev/null || true
    fi
  }

  _reb_backfill_staging() {
    (( REPLICATION >= 1 && STAGING_WARM_ACTIVE == 1 && ${#STAGING_DIRS[@]} > 0 )) || return 0
    pelago_scan_rw_branches || return 0
    pelago_scan_ro_branches
    (( ${#RW_BRANCHES[@]} > 0 )) || return 0

    if _reb_check_higher_priority_urgent >/dev/null; then
      return 0
    fi

    local now_epoch eff_r=1 max_r
    now_epoch="$(_reb_now_epoch)"
    (( REPLICATION > 1 )) && eff_r="${REPLICATION}"
    max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
    (( max_r > 0 && eff_r > max_r )) && eff_r="${max_r}"

    local pass_bytes_copied=0 s_idx
    local max_file_b="${STAGING_BACKFILL_MAX_FILE_BYTES:-0}"
    local per_pass_b="${STAGING_BACKFILL_PER_PASS_BYTES:-0}"

    for (( s_idx = 0; s_idx < ${#STAGING_DIRS[@]}; s_idx++ )); do
      local s_dir="${STAGING_DIRS[s_idx]}"
      local s_root="${STAGING_ROOTS[s_idx]:-${s_dir}}"
      local s_ttl="${STAGING_TTLS[s_idx]:-0}"
      local eff_bf_sec="${STAGING_BACKFILL_SEC[s_idx]:-0}"
      local eff_bf_pct="${STAGING_BACKFILL_PCT[s_idx]:-0}"
      local eff_mf_b="${STAGING_MINFREE_B[s_idx]:-${min_avail_bytes}}"
      local eff_hw_pct="${STAGING_HW_PCT[s_idx]:-${STAGING_HIGH_WATER_PCT:-75}}"

      (( s_ttl > 0 && eff_bf_sec > 0 && eff_bf_pct > 0 )) || continue
      local eff_cap_pct="${eff_bf_pct}"
      (( eff_cap_pct > eff_hw_pct )) && eff_cap_pct="${eff_hw_pct}"
      if (( per_pass_b > 0 && pass_bytes_copied >= per_pass_b )); then
        break
      fi

      local dfs s_total=0 s_avail=0 s_used_pct=0
      dfs="$(pelago_staging_df_bytes "${s_dir}" "${s_root}")"
      s_total="${dfs%% *}"
      s_avail="${dfs##* }"
      [[ "${s_total:-}" =~ ^[0-9]+$ ]] || s_total=0
      [[ "${s_avail:-}" =~ ^[0-9]+$ ]] || s_avail=0
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_dir}"]:-0} ))
        if [[ "${s_root}" != "${s_dir}" ]]; then
          s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_root}"]:-0} ))
        fi
        (( s_avail < 0 )) && s_avail=0
      fi
      (( s_total > 0 )) || continue
      s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
      if (( s_used_pct >= eff_cap_pct || s_avail <= eff_mf_b )); then
        continue
      fi

      if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
        mkdir -p "${s_dir}" 2>/dev/null || continue
      fi
      pelago_stage_catalog_load "${s_dir}"
      local cat_dirty=0

      declare -A _seen_bf_rel=()
      local cands=() br fsz fmt frel idle_sec already_staged sd_chk
      for br in "${RW_BRANCHES[@]}"; do
        [[ -d "${br}" ]] || continue
        while IFS=$'\t' read -r -d '' fsz fmt frel; do
          [[ -n "${frel}" ]] || continue
          [[ -z "${_seen_bf_rel[${frel}]:-}" ]] || continue
          _seen_bf_rel["${frel}"]=1
          (( max_file_b > 0 && fsz > max_file_b )) && continue
          idle_sec=$(( now_epoch - fmt ))
          (( idle_sec < 0 )) && idle_sec=0
          (( idle_sec < eff_bf_sec && idle_sec < s_ttl )) || continue
          already_staged=0
          for sd_chk in "${STAGING_DIRS[@]}"; do
            if [[ "${SIM_SIMULATED_PRESENT[${sd_chk}:${frel}]:-0}" == "1" ]] || { [[ -f "${sd_chk}/${frel}" && "${SIM_SIMULATED_DELETED[${sd_chk}:${frel}]:-0}" != "1" ]]; }; then
              already_staged=1
              break
            fi
          done
          (( already_staged == 0 )) || continue
          cands+=("${fmt}"$'\t'"${fsz}"$'\t'"${br}"$'\t'"${frel}")
        done < <(pelago_scan_files_in_root "${br}")
      done

      (( ${#cands[@]} > 0 )) || continue
      local sorted_cands=()
      mapfile -t sorted_cands < <(printf '%s\n' "${cands[@]}" | sort -rn -k1,1)

      local cline dname
      for cline in "${sorted_cands[@]}"; do
        IFS=$'\t' read -r fmt fsz br frel <<< "${cline}"
        [[ -n "${frel}" ]] || continue
        if (( per_pass_b > 0 && pass_bytes_copied >= per_pass_b )); then
          break
        fi
        if _reb_check_higher_priority_urgent >/dev/null; then
          (( cat_dirty == 1 )) && pelago_stage_catalog_save "${s_dir}" || true
          cat_dirty=0
          _reb_yield_to_higher_priority_siblings "stage-backfill" || true
          return 0
        fi
        if (( s_used_pct >= eff_cap_pct || s_avail <= eff_mf_b )); then
          break
        fi
        local post_avail=$(( s_avail - fsz ))
        (( post_avail < 0 )) && continue
        local post_used_pct=$(( (s_total - post_avail) * 100 / s_total ))
        if (( post_used_pct > eff_cap_pct || post_avail < eff_mf_b )); then
          continue
        fi
        if (( per_pass_b > 0 && pass_bytes_copied + fsz > per_pass_b )); then
          continue
        fi

        idle_sec=$(( now_epoch - fmt ))
        (( idle_sec < 0 )) && idle_sec=0
        dname="$(pelago_branch_disk_name "${br}")"

        if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
          _reb_log "[STAGE-BACKFILL] Would promote (age=${idle_sec}s < ${eff_bf_sec}s) ${dname}:${frel} -> ${s_dir}:${frel} ($(pelago_format_bytes "${fsz}"))"
          SIM_SIMULATED_PRESENT["${s_dir}:${frel}"]=1
          SIM_BRANCH_AVAIL_DELTA["${s_dir}"]=$(( ${SIM_BRANCH_AVAIL_DELTA["${s_dir}"]:-0} - fsz ))
          sim_stage_backfill_count=$(( sim_stage_backfill_count + 1 ))
          sim_stage_backfill_bytes=$(( sim_stage_backfill_bytes + fsz ))
          pass_bytes_copied=$(( pass_bytes_copied + fsz ))
          s_avail="${post_avail}"
          s_used_pct="${post_used_pct}"
          continue
        fi

        [[ ! -e "${s_dir}/${frel}" ]] || continue
        local pre_sz pre_mt
        pre_sz="$(stat -c '%s' "${br}/${frel}" 2>/dev/null || echo -1)"
        pre_mt="$(stat -c '%Y' "${br}/${frel}" 2>/dev/null || echo -1)"
        [[ "${pre_sz}" == "${fsz}" && "${pre_mt}" == "${fmt}" ]] || continue

        local bf_tok bf_dir bf_rc=0 dst_sz post_src_sz post_src_mt rel_parent
        bf_tok="$(date +%s)-${BASHPID}-${RANDOM}"
        bf_dir="${s_dir}/.pelago-backfill.${bf_tok}"
        mkdir -p "${bf_dir}" || continue
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
          "STAGE-BACKFILL" "${VAULT_NAME}" "${dname}" "$(basename "${s_dir}")" "file" "${fsz}" "$(date +%s)" "${frel}" \
          > "${bf_dir}/.pelago-meta" 2>/dev/null || true

        rsync -aW --inplace --fsync "${br}/${frel}" "${bf_dir}/payload" || bf_rc=$?
        if (( bf_rc != 0 )); then
          rm -rf "${bf_dir}" 2>/dev/null || true
          continue
        fi
        dst_sz="$(stat -c '%s' "${bf_dir}/payload" 2>/dev/null || echo -1)"
        post_src_sz="$(stat -c '%s' "${br}/${frel}" 2>/dev/null || echo -1)"
        post_src_mt="$(stat -c '%Y' "${br}/${frel}" 2>/dev/null || echo -1)"
        if [[ "${dst_sz}" != "${fsz}" || "${post_src_sz}" != "${fsz}" || "${post_src_mt}" != "${fmt}" || -e "${s_dir}/${frel}" ]]; then
          rm -rf "${bf_dir}" 2>/dev/null || true
          continue
        fi

        rel_parent="$(dirname "${frel}")"
        if [[ "${rel_parent}" != "." ]]; then
          mkdir -p "${s_dir}/${rel_parent}" || { rm -rf "${bf_dir}" 2>/dev/null || true; continue; }
        fi
        mv -n "${bf_dir}/payload" "${s_dir}/${frel}" || { rm -rf "${bf_dir}" 2>/dev/null || true; continue; }
        rm -rf "${bf_dir}" 2>/dev/null || true
        [[ -f "${s_dir}/${frel}" ]] || continue
        _reb_sync_stage_parent_dir_mtime "${br}/${frel}" "${s_dir}/${frel}"

        _reb_find_file_hdd_branches "${frel}" "${fsz}" "${fmt}"
        local disk_csv=""
        (( ${#REB_FOUND_CLEAN_DISKS[@]} > 0 )) && disk_csv="$(_reb_join_csv "${REB_FOUND_CLEAN_DISKS[@]}")"
        if [[ -z "${STAGE_CAT_ALIVE[${frel}]+_}" ]]; then
          STAGE_CAT_KEYS+=("${frel}")
        fi
        STAGE_CAT_SIZE["${frel}"]="${fsz}"
        STAGE_CAT_MTIME["${frel}"]="${fmt}"
        STAGE_CAT_DISKS["${frel}"]="${disk_csv}"
        STAGE_CAT_SYNCED["${frel}"]="${now_epoch}"
        STAGE_CAT_ORIGIN["${frel}"]="backfill"
        STAGE_CAT_ALIVE["${frel}"]=1
        cat_dirty=1

        _reb_log "[STAGE-BACKFILL] Promoted (age=${idle_sec}s < ${eff_bf_sec}s) ${dname}:${frel} -> ${s_dir}:${frel} ($(pelago_format_bytes "${fsz}"))"
        pass_bytes_copied=$(( pass_bytes_copied + fsz ))
        s_avail="${post_avail}"
        s_used_pct="${post_used_pct}"
      done

      if (( cat_dirty == 1 )); then
        pelago_stage_catalog_save "${s_dir}" || true
      fi
    done
  }

  # 3d-stage. Flush aged or high-water units from write-back staging tiers (STAGING_DIRS)
  _reb_flush_staging() {
    (( ${#STAGING_DIRS[@]} > 0 )) || return 0
    pelago_scan_rw_branches || true
    pelago_scan_ro_branches

    local now_epoch flush_changes=0 s_idx scratch_ttl_sec max_par
    scratch_ttl_sec="$(pelago_parse_duration_seconds "${STAGING_SCRATCH_TTL:-24h}" 2>/dev/null || echo 86400)"
    max_par="$(pelago_effective_parallel_limit)"

    for (( s_idx = 0; s_idx < ${#STAGING_DIRS[@]}; s_idx++ )); do
      local s_dir="${STAGING_DIRS[s_idx]}"
      local s_root="${STAGING_ROOTS[s_idx]:-${s_dir}}"
      local s_scope="${STAGING_SCOPES[s_idx]:-vault}"
      local s_ttl="${STAGING_TTLS[s_idx]}"
      local eff_mf_b="${STAGING_MINFREE_B[s_idx]:-${min_avail_bytes}}"
      local eff_hw_pct="${STAGING_HW_PCT[s_idx]:-${STAGING_HIGH_WATER_PCT:-75}}"
      local eff_lw_pct="${STAGING_LW_PCT[s_idx]:-${STAGING_LOW_WATER_PCT:-65}}"
      [[ -d "${s_dir}" ]] || continue
      now_epoch="$(_reb_now_epoch)"

      local sc_dir sc_file sc_mtime sc_age sc_size sc_rel
      while IFS= read -r -d '' sc_dir; do
        while IFS= read -r -d '' sc_file; do
          sc_mtime="$(stat -c '%Y' "${sc_file}" 2>/dev/null || echo "${now_epoch}")"
          sc_age=$(( now_epoch - sc_mtime ))
          (( sc_age < 0 )) && sc_age=0
          (( sc_age >= scratch_ttl_sec )) || continue
          sc_size="$(stat -c '%s' "${sc_file}" 2>/dev/null || echo 0)"
          sc_rel="${sc_file#"${s_dir}/"}"
          _reb_log "[STAGE-SCRATCH] Removing expired scratch file ${s_dir}:${sc_rel} ($(pelago_format_bytes "${sc_size}"), age=${sc_age}s >= ${scratch_ttl_sec}s)"
          if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
            _reb_sim_record_delete "${s_dir}" "${sc_rel}" "${sc_size}"
          else
            rm -f "${sc_file}"
          fi
        done < <(find "${sc_dir}" -mindepth 1 \( -type f -o -type l \) -print0 2>/dev/null)
        if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
          find "${sc_dir}" -mindepth 1 -depth -type d -empty -delete 2>/dev/null || true
        fi
      done < <(find "${s_dir}" -mindepth 1 -type d \( -name '.scratch' -o -name '.temp' \) -prune -print0 2>/dev/null)

      if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
        local bf_orphan bf_mt bf_age
        while IFS= read -r -d '' bf_orphan; do
          bf_mt="$(stat -c '%Y' "${bf_orphan}" 2>/dev/null || echo "${now_epoch}")"
          bf_age=$(( now_epoch - bf_mt ))
          if (( bf_age >= 3600 )); then
            rm -rf "${bf_orphan}" 2>/dev/null || true
          fi
        done < <(find "${s_dir}" -maxdepth 1 -type d -name '.pelago-backfill.*' -print0 2>/dev/null)
      fi

      if (( STAGING_WARM_ACTIVE == 1 && s_ttl > 0 )); then
        _reb_flush_staging_warm "${s_idx}" || return 1
        continue
      fi

      if [[ "${s_scope}" == "pool" ]]; then
        _reb_reclaim_pool_staging_space "${s_root}" "${s_dir}" "${eff_hw_pct}" "${eff_lw_pct}" "${eff_mf_b}"
        if (( REB_RECLAIMED_POOL_BYTES > 0 )); then
          flush_changes=$(( flush_changes + 1 ))
        fi
      fi

      local s_dir_changes=0
      local force_dir=0
      if [[ "${PELAGO_FORCE_FLUSH_STAGE:-}" == "${s_dir}" ]]; then
        force_dir=1
      fi

      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || (( max_par <= 1 || REPLICATION > 1 )); then
        local s_total=0 s_avail=0 s_used_pct=0 df_s
        df_s="$(pelago_staging_df_bytes "${s_dir}" "${s_root}")"
        s_total="${df_s%% *}"
        s_avail="${df_s##* }"
        [[ "${s_total:-}" =~ ^[0-9]+$ ]] || s_total=0
        [[ "${s_avail:-}" =~ ^[0-9]+$ ]] || s_avail=0
        if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
          s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_dir}"]:-0} ))
          if [[ "${s_root}" != "${s_dir}" ]]; then
            s_avail=$(( s_avail + ${SIM_BRANCH_AVAIL_DELTA["${s_root}"]:-0} ))
          fi
          (( s_avail < 0 )) && s_avail=0
        fi
        if (( s_total > 0 )); then
          s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
        fi

        local idle_sec utype usize urel m_val
        while IFS=$'\t' read -r idle_sec utype usize urel; do
          [[ -n "${urel}" ]] || continue
          local high_water=0
          if (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_mf_b ) )); then
            high_water=1
          fi
          (( force_dir == 1 || idle_sec >= s_ttl || high_water == 1 )) || continue

          if (( s_dir_changes > 0 )) && _reb_check_higher_priority_urgent >/dev/null; then
            if _reb_yield_to_higher_priority_siblings "stage-flush"; then
              df_s="$(pelago_staging_df_bytes "${s_dir}" "${s_root}")"
              s_total="${df_s%% *}"
              s_avail="${df_s##* }"
              [[ "${s_total:-}" =~ ^[0-9]+$ ]] || s_total=0
              [[ "${s_avail:-}" =~ ^[0-9]+$ ]] || s_avail=0
              if (( s_total > 0 )); then
                s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
              fi
            fi
          fi

          pelago_scan_rw_branches || break
          pelago_scan_ro_branches

          if (( REPLICATION > 1 )); then
            local tgt_r="${REPLICATION}"
            local max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
            (( tgt_r <= max_r )) || tgt_r="${max_r}"
            local healthy_cnt=0 br
            for br in "${RW_BRANCHES[@]}" "${RO_BRANCHES[@]}"; do
              [[ -n "${SIM_SIMULATED_DELETED[${br}:${urel}]:-}" ]] && continue
              if [[ -n "${SIM_SIMULATED_PRESENT[${br}:${urel}]:-}" ]] || [[ "${utype}" == "dir" && -d "${br}/${urel}" ]] || [[ "${utype}" == "file" && -f "${br}/${urel}" ]]; then
                healthy_cnt=$(( healthy_cnt + 1 ))
              fi
            done
            if (( healthy_cnt >= tgt_r && tgt_r >= 1 )); then
              _reb_log "[STAGE-FLUSH] Removing staged ${utype} ${s_dir}:${urel} (${healthy_cnt} healthy pool replica(s) verified; idle=${idle_sec}s)"
              if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
                _reb_sim_record_delete "${s_dir}" "${urel}" "${usize}"
                sim_stage_flush_count=$(( sim_stage_flush_count + 1 ))
                sim_stage_flush_bytes=$(( sim_stage_flush_bytes + usize ))
              elif [[ "${utype}" == "dir" ]]; then
                rm -rf "${s_dir}/${urel}"
              else
                rm -f "${s_dir}/${urel}"
              fi
              s_avail=$(( s_avail + usize ))
              (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
              flush_changes=$(( flush_changes + 1 ))
              s_dir_changes=$(( s_dir_changes + 1 ))
            else
              _reb_log_passive "WARN" "[WARN] [STAGE-FLUSH] Deferring staged ${s_dir}:${urel} removal (healthy=${healthy_cnt} < target=${tgt_r})." "STAGE-DEFER:${s_dir}:${urel}"
            fi
          else
            _reb_scan_branch_summaries
            _reb_compute_extremes
            local dst_idx=-1 best_score=0 i score
            for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
              (( BRANCH_AVAIL[i] >= usize + min_avail_bytes )) || continue
              if [[ "${BALANCE_STRATEGY}" == "pack" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "yield" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "disabled" ]]; then
                score="${BRANCH_AVAIL[i]}"
              else
                score="${BRANCH_SURPLUS[i]}"
              fi
              if (( dst_idx == -1 || score > best_score )); then
                dst_idx="${i}"
                best_score="${score}"
              fi
            done
            if (( dst_idx == -1 && REPLICATION >= 1 )) && [[ -n "${DISK_POOL:-}" ]]; then
              local cand_i=-1 cand_avail=-1
              for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
                if (( BRANCH_AVAIL[i] > cand_avail )); then
                  cand_avail="${BRANCH_AVAIL[i]}"
                  cand_i="${i}"
                fi
              done
              if (( cand_i != -1 )); then
                local c_slot
                c_slot="$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")"
                c_slot="${c_slot#disk}"
                if _reb_reap_space_on_disk "${c_slot}" "$(( usize + min_avail_bytes ))" "${BRANCH_AVAIL[cand_i]}" "stage-flush"; then
                  pelago_scan_rw_branches || return 0
                  dst_idx="${cand_i}"
                fi
              fi
            fi
            if (( dst_idx == -1 )); then
              _reb_log_passive "WARN" "[WARN] [STAGE-FLUSH] Insufficient space on pool RW branches to flush '${urel}'; deferring." "STAGE-NOSPC:${urel}"
              continue
            fi
            local dst_br="${RW_BRANCHES[dst_idx]}"
            local st_reason="ttl"
            (( force_dir == 1 )) && st_reason="force"
            (( idle_sec < s_ttl && high_water == 1 )) && st_reason="high-water"
            _reb_log "[STAGE-FLUSH] Moving (${st_reason}, idle=${idle_sec}s) ${utype} ${s_dir}:${urel} ($(pelago_format_bytes "${usize}")) -> $(pelago_branch_disk_name "${dst_br}")"
            _reb_copy_unit_to_branch "${utype}" "${s_dir}" "${dst_br}" "${urel}" "STAGE-FLUSH" "${usize}" || return 1
            if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
              _reb_sim_record_copy "${dst_br}" "${urel}" "${usize}"
              _reb_sim_record_delete "${s_dir}" "${urel}" "${usize}"
              sim_stage_flush_count=$(( sim_stage_flush_count + 1 ))
              sim_stage_flush_bytes=$(( sim_stage_flush_bytes + usize ))
            elif [[ "${utype}" == "dir" ]]; then
              pelago_safe_remove_copied_tree "${s_dir}/${urel}" "${dst_br}/${urel}"
            else
              rm -f "${s_dir}/${urel}"
            fi
            s_avail=$(( s_avail + usize ))
            (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
            flush_changes=$(( flush_changes + 1 ))
            s_dir_changes=$(( s_dir_changes + 1 ))
          fi
        done < <(
          while IFS=$'\t' read -r -d '' utype usize urel; do
            if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${s_dir}/${urel}"; then
              continue
            fi
            if [[ "${utype}" == "file" ]]; then
              m_val="$(stat -c '%Y' "${s_dir}/${urel}" 2>/dev/null || echo "${now_epoch}")"
            else
              m_val="$(find "${s_dir}/${urel}" -type f -printf '%T@\n' 2>/dev/null | awk 'BEGIN{m=0} {t=int($1); if (t > m) m=t} END{print m}')"
              if (( ${m_val:-0} <= 0 )); then
                m_val="$(stat -c '%Y' "${s_dir}/${urel}" 2>/dev/null || echo "${now_epoch}")"
              fi
            fi
            local id_s=$(( now_epoch - m_val ))
            (( id_s < 0 )) && id_s=0
            printf '%d\t%s\t%s\t%s\n' "${id_s}" "${utype}" "${usize}" "${urel}"
          done < <(pelago_scan_units_in_root "${s_dir}") | sort -rn -k1,1
        )
      else
        # Parallel rolling-slot staging flush (REPLICATION <= 1, up to max_par distinct HDD spindles)
        declare -A st_busy_disk=() st_active_pids=() st_pid_disk=() st_pid_unit=() st_unit_inflight=() st_unit_size=()
        local preempt_requested=0 preempt_info=""
        while true; do
          now_epoch="$(_reb_now_epoch)"
          pelago_scan_rw_branches || break
          pelago_scan_ro_branches
          _reb_scan_branch_summaries
          _reb_compute_extremes

          local s_total=0 s_avail=0 s_used_pct=0 inflight_src_bytes=0 inf_k df_s
          for inf_k in "${!st_unit_inflight[@]}"; do
            inflight_src_bytes=$(( inflight_src_bytes + ${st_unit_size[${inf_k}]:-0} ))
          done
          df_s="$(pelago_staging_df_bytes "${s_dir}" "${s_root}")"
          s_total="${df_s%% *}"
          s_avail="${df_s##* }"
          [[ "${s_total:-}" =~ ^[0-9]+$ ]] || s_total=0
          [[ "${s_avail:-}" =~ ^[0-9]+$ ]] || s_avail=0
          s_avail=$(( s_avail + inflight_src_bytes ))
          if (( s_total > 0 )); then
            s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
          fi

          local idle_sec utype usize urel m_val
          while IFS=$'\t' read -r idle_sec utype usize urel; do
            [[ -n "${urel}" ]] || continue
            [[ -z "${st_unit_inflight[${s_dir}:${urel}]:-}" ]] || continue
            (( ${#st_active_pids[@]} >= max_par )) && break

            local high_water=0
            if (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_mf_b ) )); then
              high_water=1
            fi
            (( force_dir == 1 || idle_sec >= s_ttl || high_water == 1 )) || continue

            if (( s_dir_changes > 0 )) && preempt_info="$(_reb_check_higher_priority_urgent)"; then
              preempt_requested=1
              break
            fi

            local dst_idx=-1 best_score=0 i score dname
            for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
              dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
              [[ -z "${st_busy_disk[${dname}]:-}" ]] || continue
              (( BRANCH_AVAIL[i] >= usize + min_avail_bytes )) || continue
              if [[ "${BALANCE_STRATEGY}" == "pack" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "yield" || "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "disabled" ]]; then
                score="${BRANCH_AVAIL[i]}"
              else
                score="${BRANCH_SURPLUS[i]}"
              fi
              if (( dst_idx == -1 || score > best_score )); then
                dst_idx="${i}"
                best_score="${score}"
              fi
            done

            if (( dst_idx == -1 && REPLICATION >= 1 )) && [[ -n "${DISK_POOL:-}" ]]; then
              local cand_i=-1 cand_avail=-1
              for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
                dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
                [[ -z "${st_busy_disk[${dname}]:-}" ]] || continue
                if (( BRANCH_AVAIL[i] > cand_avail )); then
                  cand_avail="${BRANCH_AVAIL[i]}"
                  cand_i="${i}"
                fi
              done
              if (( cand_i != -1 )); then
                local c_slot
                c_slot="$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")"
                c_slot="${c_slot#disk}"
                if _reb_reap_space_on_disk "${c_slot}" "$(( usize + min_avail_bytes ))" "${BRANCH_AVAIL[cand_i]}" "stage-flush"; then
                  pelago_scan_rw_branches || break 2
                  _reb_scan_branch_summaries
                  _reb_compute_extremes
                  if [[ -z "${st_busy_disk[$(pelago_branch_disk_name "${RW_BRANCHES[cand_i]}")]:-}" ]] && (( BRANCH_AVAIL[cand_i] >= usize + min_avail_bytes )); then
                    dst_idx="${cand_i}"
                  fi
                fi
              fi
            fi

            if (( dst_idx == -1 )); then
              (( ${#st_active_pids[@]} == 0 )) && _reb_log_passive "WARN" "[WARN] [STAGE-FLUSH] Insufficient space on pool RW branches to flush '${urel}'; deferring." "STAGE-NOSPC:${urel}"
              continue
            fi

            local dst_br="${RW_BRANCHES[dst_idx]}" dst_disk
            dst_disk="$(pelago_branch_disk_name "${dst_br}")"
            local st_reason="ttl"
            (( force_dir == 1 )) && st_reason="force"
            (( idle_sec < s_ttl && high_water == 1 )) && st_reason="high-water"
            _reb_log "[STAGE-FLUSH] Moving (${st_reason}, idle=${idle_sec}s) ${utype} ${s_dir}:${urel} ($(pelago_format_bytes "${usize}")) -> ${dst_disk}"

            st_busy_disk["${dst_disk}"]=1
            st_unit_inflight["${s_dir}:${urel}"]=1
            st_unit_size["${s_dir}:${urel}"]="${usize}"
            BRANCH_AVAIL[dst_idx]=$(( BRANCH_AVAIL[dst_idx] - usize ))
            (( BRANCH_AVAIL[dst_idx] < 0 )) && BRANCH_AVAIL[dst_idx]=0
            BRANCH_SURPLUS[dst_idx]=$(( BRANCH_SURPLUS[dst_idx] - usize ))
            s_avail=$(( s_avail + usize ))
            (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
            (( s_used_pct < 0 )) && s_used_pct=0

            (
              _reb_copy_unit_to_branch "${utype}" "${s_dir}" "${dst_br}" "${urel}" "STAGE-FLUSH" "${usize}" || exit 1
              if [[ "${utype}" == "dir" ]]; then
                pelago_safe_remove_copied_tree "${s_dir}/${urel}" "${dst_br}/${urel}"
              else
                rm -f "${s_dir}/${urel}"
              fi
            ) &
            local wpid=$!
            st_active_pids["${wpid}"]=1
            st_pid_disk["${wpid}"]="${dst_disk}"
            st_pid_unit["${wpid}"]="${s_dir}:${urel}"
            flush_changes=$(( flush_changes + 1 ))
            s_dir_changes=$(( s_dir_changes + 1 ))
          done < <(
            while IFS=$'\t' read -r -d '' utype usize urel; do
              if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${s_dir}/${urel}"; then
                continue
              fi
              if [[ "${utype}" == "file" ]]; then
                m_val="$(stat -c '%Y' "${s_dir}/${urel}" 2>/dev/null || echo "${now_epoch}")"
              else
                m_val="$(find "${s_dir}/${urel}" -type f -printf '%T@\n' 2>/dev/null | awk 'BEGIN{m=0} {t=int($1); if (t > m) m=t} END{print m}')"
                if (( ${m_val:-0} <= 0 )); then
                  m_val="$(stat -c '%Y' "${s_dir}/${urel}" 2>/dev/null || echo "${now_epoch}")"
                fi
              fi
              local id_s=$(( now_epoch - m_val ))
              (( id_s < 0 )) && id_s=0
              printf '%d\t%s\t%s\t%s\n' "${id_s}" "${utype}" "${usize}" "${urel}"
            done < <(pelago_scan_units_in_root "${s_dir}") | sort -rn -k1,1
          )

          if (( preempt_requested == 1 )); then
            if (( ${#st_active_pids[@]} > 0 )); then
              _reb_log "[PREEMPT] Waiting for ${#st_active_pids[@]} active stage-flush transfer(s) to finish before yielding pool '${DISK_POOL}' to '${preempt_info%%$'\t'*}' (${preempt_info#*$'\t'})..."
              local _apid _w_tot_rc=0 _w_rc _done_u
              for _apid in "${!st_active_pids[@]}"; do
                _w_rc=0
                wait "${_apid}" || _w_rc=$?
                (( _w_rc != 0 )) && _w_tot_rc=1
                _done_u="${st_pid_unit[${_apid}]}"
                unset "st_busy_disk[${st_pid_disk[${_apid}]}]" "st_unit_inflight[${_done_u}]" "st_unit_size[${_done_u}]"
                unset "st_active_pids[${_apid}]" "st_pid_disk[${_apid}]" "st_pid_unit[${_apid}]"
              done
              (( _w_tot_rc == 0 )) || return 1
            fi
            _reb_yield_to_higher_priority_siblings "stage-flush" || true
            preempt_requested=0
            preempt_info=""
            continue
          fi

          (( ${#st_active_pids[@]} > 0 )) || break
          local done_pid="" w_rc=0
          wait -n -p done_pid "${!st_active_pids[@]}" || w_rc=$?
          local done_u="${st_pid_unit[${done_pid}]}"
          unset "st_busy_disk[${st_pid_disk[${done_pid}]}]" "st_unit_inflight[${done_u}]" "st_unit_size[${done_u}]"
          unset "st_active_pids[${done_pid}]" "st_pid_disk[${done_pid}]" "st_pid_unit[${done_pid}]"
          if (( w_rc != 0 )); then
            wait "${!st_active_pids[@]}" 2>/dev/null || true
            return 1
          fi
        done
      fi

      if (( s_dir_changes > 0 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
        find "${s_dir}" -mindepth 1 -depth -type d -not -name '.scratch' -not -name '.temp' -not -path '*/.scratch/*' -not -path '*/.temp/*' -empty -delete 2>/dev/null || true
      fi
    done

    if (( flush_changes > 0 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      pelago_sync_spanning_dirs
    fi
  }

  _reb_update_staging_write_gate() {
    (( ${#STAGING_DIRS[@]} > 0 )) || return 0
    pelago_scan_rw_branches || true
    pelago_scan_ro_branches

    local pool_headroom=0 i h_i
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      h_i=$(( BRANCH_AVAIL[i] - min_avail_bytes ))
      (( h_i > 0 )) && pool_headroom=$(( pool_headroom + h_i ))
    done

    local reapable_bytes=0
    if (( REPLICATION >= 1 )) && [[ -n "${DISK_POOL:-}" ]]; then
      local rv rv_conf rv_info rv_repl rv_sub r_dir slot dname mt utype usize urel
      while IFS= read -r rv; do
        [[ -n "${rv}" && "${rv}" != "${VAULT_NAME}" ]] || continue
        rv_conf="${PELAGO_CONF_DIR}/${rv}.conf"
        [[ -f "${rv_conf}" ]] || continue
        rv_info="$(bash -c 'source "$1" 2>/dev/null; printf "%s\t%s" "${REPLICATION:-1}" "${BRANCH_SUBDIR:-}"' _ "${rv_conf}")"
        rv_repl="${rv_info%%$'\t'*}"
        rv_sub="${rv_info#*$'\t'}"
        [[ "${rv_repl}" =~ ^-?[0-9]+$ ]] || rv_repl=1
        (( rv_repl < 0 )) || continue
        for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
          dname="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
          slot="${dname#disk}"
          r_dir="${DISK_MOUNT_BASE}/disk${slot}/${rv_sub}"
          [[ -d "${r_dir}" ]] || continue
          local sum_r
          sum_r="$(
            (
              pelago_load_vault "${rv}" >/dev/null 2>&1 || exit 0
              local s=0
              while IFS=$'\t' read -r -d '' utype usize urel; do
                if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${r_dir}/${urel}"; then
                  continue
                fi
                [[ -n "${SIM_REAPED_UNITS[${r_dir}:${urel}]:-}" ]] && continue
                s=$(( s + usize ))
              done < <(pelago_scan_units_in_root "${r_dir}")
              echo "${s}"
            )
          )"
          [[ "${sum_r:-}" =~ ^[0-9]+$ ]] && reapable_bytes=$(( reapable_bytes + sum_r ))
        done
      done < <(pelago_vaults_in_pool "${DISK_POOL}")
    fi

    local unreplicated_needed=0 s_dir eff_r=1
    (( REPLICATION > 1 )) && eff_r="${REPLICATION}"
    local avail_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
    local max_r="${eff_r}"
    (( avail_r > 0 && max_r > avail_r )) && max_r="${avail_r}"

    for s_dir in "${STAGING_DIRS[@]}"; do
      [[ -d "${s_dir}" ]] || continue
      if (( STAGING_WARM_ACTIVE == 1 && REPLICATION >= 1 )); then
        local fsz fmt frel pool_cnt br hsz hmt
        while IFS=$'\t' read -r -d '' fsz fmt frel; do
          [[ "${SIM_SIMULATED_DELETED[${s_dir}:${frel}]:-0}" == "1" ]] && continue
          pool_cnt=0
          for br in "${RW_BRANCHES[@]}" "${RO_BRANCHES[@]}"; do
            [[ "${SIM_SIMULATED_DELETED[${br}:${frel}]:-0}" == "1" ]] && continue
            if [[ "${SIM_SIMULATED_PRESENT[${br}:${frel}]:-0}" == "1" ]]; then
              pool_cnt=$(( pool_cnt + 1 ))
            elif [[ -f "${br}/${frel}" ]]; then
              hsz="$(stat -c '%s' "${br}/${frel}" 2>/dev/null || echo -1)"
              hmt="$(stat -c '%Y' "${br}/${frel}" 2>/dev/null || echo -1)"
              (( hsz == fsz && hmt >= fmt )) && pool_cnt=$(( pool_cnt + 1 ))
            fi
          done
          if (( max_r > pool_cnt )); then
            unreplicated_needed=$(( unreplicated_needed + fsz * (max_r - pool_cnt) ))
          fi
        done < <(pelago_scan_files_in_root "${s_dir}")
      else
        local utype usize urel
        while IFS=$'\t' read -r -d '' utype usize urel; do
          [[ -n "${SIM_SIMULATED_DELETED[${s_dir}:${urel}]:-}" ]] && continue
          if (( REPLICATION <= 1 )); then
            unreplicated_needed=$(( unreplicated_needed + usize ))
          else
            local pool_cnt=0 br
            for br in "${RW_BRANCHES[@]}" "${RO_BRANCHES[@]}"; do
              [[ -n "${SIM_SIMULATED_DELETED[${br}:${urel}]:-}" ]] && continue
              if [[ -n "${SIM_SIMULATED_PRESENT[${br}:${urel}]:-}" ]] || [[ "${utype}" == "dir" && -d "${br}/${urel}" ]] || [[ "${utype}" == "file" && -f "${br}/${urel}" ]]; then
                pool_cnt=$(( pool_cnt + 1 ))
              fi
            done
            if (( max_r > pool_cnt )); then
              unreplicated_needed=$(( unreplicated_needed + usize * (max_r - pool_cnt) ))
            fi
          fi
        done < <(pelago_scan_units_in_root "${s_dir}")
      fi
    done

    local eff_headroom=$(( pool_headroom + reapable_bytes - unreplicated_needed ))
    local desired_mode="RW"
    if (( eff_headroom <= 0 )); then
      desired_mode="NC"
      _reb_log_passive "WARN" "[WARN] [STAGE-GATE] Effective pool headroom exhausted (headroom=$(pelago_format_bytes "${pool_headroom}"), reapable=$(pelago_format_bytes "${reapable_bytes}"), staged_needed=$(pelago_format_bytes "${unreplicated_needed}")); gating staging to =NC." "STAGE-GATE"
    fi

    if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${PELAGO_TEST_MODE:-0}" != "1" ]] && findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
      local cur
      cur="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
      for s_dir in "${STAGING_DIRS[@]}"; do
        if [[ ":${cur}:" != *":${s_dir}=${desired_mode}:"* ]]; then
          if [[ ":${cur}:" == *":${s_dir}:"* || ":${cur}:" == *":${s_dir}="* ]]; then
            setfattr -n user.mergerfs.branches -v "-${s_dir}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
          fi
          if [[ "${desired_mode}" == "RW" ]]; then
            setfattr -n user.mergerfs.branches -v "+<${s_dir}=RW" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
          else
            setfattr -n user.mergerfs.branches -v "+>${s_dir}=NC" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
          fi
        fi
      done
    fi
  }

  if [[ "${mode}" != "mirrors-only" ]]; then
    _reb_flush_staging || return 1
    _reb_update_staging_write_gate || true
  fi

  _reb_check_vault_degraded() {
    VAULT_DEGRADED=0
    VAULT_DEGRADED_REASON=""
    if (( ${#VAULT_DISKS[@]} > 0 )); then
      local entry slot mdir br b_cand found_br
      for entry in "${VAULT_DISKS[@]}"; do
        slot="${entry%%:*}"
        mdir="${DISK_MOUNT_BASE}/disk${slot}"
        br="${mdir}/${BRANCH_SUBDIR}"
        if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
          found_br=0
          for b_cand in "${RW_BRANCHES[@]}" "${NC_BRANCHES[@]}" "${DRAINED_BRANCHES[@]}"; do
            if [[ "${b_cand}" == "${br}" ]]; then
              found_br=1
              break
            fi
          done
          if (( found_br == 0 )); then
            VAULT_DEGRADED=1
            VAULT_DEGRADED_REASON="disk${slot} offline"
            return 0
          fi
        else
          if ! findmnt -rn "${mdir}" >/dev/null 2>&1; then
            VAULT_DEGRADED=1
            VAULT_DEGRADED_REASON="disk${slot} offline"
            return 0
          fi
        fi
      done
    fi
    if (( ${RO_BRANCH_MISSING:-0} == 1 )); then
      VAULT_DEGRADED=1
      VAULT_DEGRADED_REASON="seed path missing"
      return 0
    fi
    local sd
    for sd in "${STAGING_DIRS[@]}"; do
      if [[ ! -d "${sd}" ]]; then
        VAULT_DEGRADED=1
        VAULT_DEGRADED_REASON="staging path missing"
        return 0
      fi
    done
    return 0
  }

  # 3e. Synchronize outbound mirrors (POOL_MIRROR_PATHS + MIRROR_PATHS)
  _reb_sync_mirrors() {
    (( ${#MIRROR_DESTS[@]} > 0 )) || return 0

    local mirror_lock_open=0
    if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      local mir_lock_file="${STATE_DIR}/mirror-sync.lock"
      mkdir -p "${STATE_DIR}" 2>/dev/null || true
      if exec 7>"${mir_lock_file}" 2>/dev/null; then
        if ! flock -n 7; then
          exec 7>&- 2>/dev/null || true
          _reb_log_passive "WARN" "[DEFER] Outbound mirror sync for '${VAULT_NAME}' is already running." "MIRROR-LOCK:${VAULT_NAME}"
          return 0
        fi
        mirror_lock_open=1
      fi
    fi

    if ! pelago_scan_rw_branches; then
      (( mirror_lock_open == 1 )) && exec 7>&- 2>/dev/null || true
      return 0
    fi
    pelago_scan_ro_branches
    _reb_check_vault_degraded

    declare -A m_unit_type=()
    declare -A m_unit_br=()
    declare -A m_unit_size=()
    declare -A m_unit_mtime=()

    local br utype usize urel m_val
    _reb_nonwarm_staging_dirs
    for br in "${RW_BRANCHES[@]}" "${RO_BRANCHES[@]}" "${NC_BRANCHES[@]}" "${DRAINED_BRANCHES[@]}" "${REB_NONWARM_STAGE_DIRS[@]}"; do
      [[ -d "${br}" ]] || continue
      while IFS=$'\t' read -r -d '' utype usize urel; do
        if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${br}/${urel}"; then
          continue
        fi
        if [[ "${utype}" == "file" ]]; then
          m_val="$(stat -c '%Y' "${br}/${urel}" 2>/dev/null || echo 0)"
        else
          m_val="$(find "${br}/${urel}" -type f -printf '%T@\n' 2>/dev/null | awk 'BEGIN{m=0} {if ($1+0 > m) m=$1+0} END{printf "%.0f", m * 1000}')"
        fi
        if [[ -z "${m_unit_br[${urel}]:-}" ]] || (( m_val > ${m_unit_mtime[${urel}]:-0} )) || { (( m_val == ${m_unit_mtime[${urel}]:-0} && usize > ${m_unit_size[${urel}]:-0} )); }; then
          m_unit_type["${urel}"]="${utype}"
          m_unit_br["${urel}"]="${br}"
          m_unit_size["${urel}"]="${usize}"
          m_unit_mtime["${urel}"]="${m_val}"
        fi
      done < <(pelago_scan_units_in_root "${br}")
    done

    local urel_list=()
    if (( ${#m_unit_br[@]} > 0 )); then
      IFS=$'\n' read -r -d '' -a urel_list < <(printf '%s\n' "${!m_unit_br[@]}" | sort && printf '\0') || true
    fi

    _reb_sync_one_mirror_online() {
      local m_idx="$1" prev_ok="$2" now_ep="$3"
      local mpath="${MIRROR_DESTS[m_idx]}"
      local mroot="${MIRROR_ROOTS[m_idx]}"
      local mscope="${MIRROR_SCOPES[m_idx]}"
      local mtrans="${MIRROR_TRANSIENT[m_idx]}"
      local mmode="${MIRROR_MODES[m_idx]}"
      local mid="${MIRROR_IDS[m_idx]}"
      local mminfree="${MIRROR_MINFREE_B[m_idx]}"
      local mmaxdel="${MIRROR_MAXDEL_PCT[m_idx]}"
      local minc="${MIRROR_INCLUDES[m_idx]}"
      local mreqmnt="${MIRROR_REQ_MOUNT[m_idx]}"

      if [[ "${mscope}" == "pool" && ! -d "${mpath}" && "${PELAGO_SIMULATE:-0}" != "1" ]]; then
        if ! mkdir -p "${mpath}" 2>/dev/null; then
          _reb_log_passive "WARN" "[WARN] [MIRROR-ERR] Cannot create pool mirror directory '${mpath}' (check permissions on '${mroot}')." "MIRROR-MKDIR:${mpath}"
          pelago_write_mirror_state "${mpath}" "ERROR" "${prev_ok}" "${now_ep}" 0 0 0 0 0 "mkdir failed"
          return 0
        fi
      fi

      pelago_write_mirror_state "${mpath}" "SYNCING" "${prev_ok}" "${now_ep}" 0 0 0 0 0 ""

      if [[ -d "${mpath}" ]]; then
        local m_orphan
        while IFS= read -r -d '' m_orphan; do
          _reb_log "[RECOVERY] Removing interrupted mirror staging path: ${m_orphan}"
          [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || rm -rf "${m_orphan}"
        done < <(find "${mpath}" -maxdepth 1 -name '.rebalance.*' -print0 2>/dev/null)
      fi

      local non_posix=0
      if [[ -d "${mpath}" ]]; then
        pelago_fs_is_non_posix "${mpath}" && non_posix=1 || true
      elif [[ -d "${mroot}" ]]; then
        pelago_fs_is_non_posix "${mroot}" && non_posix=1 || true
      fi

      local df_target="${mpath}"
      [[ -d "${df_target}" ]] || df_target="${mroot}"
      if [[ "${PELAGO_TEST_MODE:-0}" == "1" && ! -f "${df_target}/.pelago-test-df" && -f "${mroot}/.pelago-test-df" ]]; then
        df_target="${mroot}"
      fi
      local df_m m_avail m_avail_delta=0 m_changes=0
      df_m="$(pelago_branch_or_disk_df_bytes "${df_target}")"
      m_avail="${df_m##* }"
      [[ "${m_avail:-}" =~ ^[0-9]+$ ]] || m_avail=0

      local archive_root=""
      if [[ "${mmode}" == "archive" ]]; then
        local arch_ts
        arch_ts="$(date -d "@${now_ep}" '+%Y%m%d-%H%M%S' 2>/dev/null || date '+%Y%m%d-%H%M%S')"
        archive_root="${mpath}/.pelago-archive/${arch_ts}"
      fi

      local m_copied_u=0 m_copied_b=0 m_deleted_u=0 pending_units=0 pending_bytes=0
      local target_aborted=0 target_partial_err=0 degraded_held=0 last_err=""

      # Pass A: Add missing units and update stale units
      local auth_br auth_sig m_sig cur_m_sz needed_sz
      for urel in "${urel_list[@]}"; do
        pelago_relpath_matches_prefixes "${urel}" "${minc}" || continue
        utype="${m_unit_type[${urel}]}"
        auth_br="${m_unit_br[${urel}]}"
        usize="${m_unit_size[${urel}]}"

        local needs_copy=0 had_existing=0
        if [[ "${utype}" == "file" ]]; then
          if [[ ! -f "${mpath}/${urel}" ]]; then
            needs_copy=1
            cur_m_sz=0
          else
            had_existing=1
            local src_sz src_mt dst_sz dst_mt mt_diff
            src_sz="$(stat -c '%s' "${auth_br}/${urel}" 2>/dev/null || echo 0)"
            src_mt="$(stat -c '%Y' "${auth_br}/${urel}" 2>/dev/null || echo 0)"
            dst_sz="$(stat -c '%s' "${mpath}/${urel}" 2>/dev/null || echo -1)"
            dst_mt="$(stat -c '%Y' "${mpath}/${urel}" 2>/dev/null || echo -1)"
            if (( src_sz != dst_sz )); then
              needs_copy=1
            elif (( non_posix == 1 )); then
              mt_diff=$(( src_mt - dst_mt ))
              (( mt_diff < 0 )) && mt_diff=$(( -mt_diff ))
              (( mt_diff > 2 )) && needs_copy=1
            elif (( src_mt != dst_mt )); then
              needs_copy=1
            fi
            if (( needs_copy == 1 )); then
              cur_m_sz="${dst_sz}"
              (( cur_m_sz < 0 )) && cur_m_sz=0
            fi
          fi
        else
          if [[ ! -d "${mpath}/${urel}" ]]; then
            needs_copy=1
            cur_m_sz=0
          else
            had_existing=1
            auth_sig="$(pelago_dir_tree_digest "${auth_br}/${urel}" "${non_posix}")"
            m_sig="$(pelago_dir_tree_digest "${mpath}/${urel}" "${non_posix}")"
            if [[ "${auth_sig}" != "${m_sig}" ]]; then
              needs_copy=1
              cur_m_sz="$(du -sb "${mpath}/${urel}" 2>/dev/null | awk '{print $1}')"
              [[ "${cur_m_sz:-}" =~ ^[0-9]+$ ]] || cur_m_sz=0
            fi
          fi
        fi

        (( needs_copy == 1 )) || continue

        if [[ -n "${archive_root}" ]]; then
          needed_sz="${usize}"
        else
          needed_sz=$(( usize - cur_m_sz ))
          (( needed_sz < 0 )) && needed_sz=0
        fi
        if (( m_avail + m_avail_delta < needed_sz + mminfree )); then
          _reb_log_passive "WARN" "[WARN] Mirror '${mpath}' lacks free space for '${urel}' ($(pelago_format_bytes "${needed_sz}") needed, floor $(pelago_format_bytes "${mminfree}")); skipping." "MIRROR-NOSPC:${mpath}:${urel}"
          pending_units=$(( pending_units + 1 ))
          pending_bytes=$(( pending_bytes + usize ))
          continue
        fi

        if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
          if [[ "$(pelago_verify_mirror_target "${mroot}" "${mpath}" "${mid}" "${mreqmnt}")" != "ONLINE" ]]; then
            _reb_log "[WARN] [MIRROR-ERR] Target '${mpath}' disconnected; aborting remaining sync for this target."
            target_aborted=1
            last_err="disconnected"
            break
          fi
        fi

        _reb_log "[MIRROR-SYNC] Copying ${utype} $(pelago_branch_disk_name "${auth_br}"):${urel} ($(pelago_format_bytes "${usize}")) -> ${mpath}"
        if ! _reb_copy_unit_to_branch "${utype}" "${auth_br}" "${mpath}" "${urel}" "MIRROR-SYNC" "${usize}" "${non_posix}" "${archive_root}"; then
          if [[ "$(pelago_verify_mirror_target "${mroot}" "${mpath}" "${mid}" "${mreqmnt}")" != "ONLINE" ]] || [[ ! -w "${mpath}" ]]; then
            _reb_log "[WARN] [MIRROR-ERR] Target '${mpath}' disconnected or unwritable; aborting remaining sync for this target."
            target_aborted=1
            last_err="disconnected"
            break
          elif (( _REB_LAST_RSYNC_RC == 23 || _REB_LAST_RSYNC_RC == 24 )); then
            _reb_log "[SKIP] Source '${urel}' changed/moved during mirror sync; deferring."
            pending_units=$(( pending_units + 1 ))
            pending_bytes=$(( pending_bytes + usize ))
            continue
          else
            _reb_log "[WARN] [MIRROR-ERR] Failed to sync '${urel}' to '${mpath}'; skipping unit."
            pending_units=$(( pending_units + 1 ))
            pending_bytes=$(( pending_bytes + usize ))
            target_partial_err=1
            last_err="copy failed (${urel})"
            continue
          fi
        fi

        m_copied_u=$(( m_copied_u + 1 ))
        m_copied_b=$(( m_copied_b + usize ))
        m_changes=$(( m_changes + 1 ))
        if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
          sim_mirror_copy_count=$(( sim_mirror_copy_count + 1 ))
          sim_mirror_copy_bytes=$(( sim_mirror_copy_bytes + usize ))
          if [[ -n "${archive_root}" ]] && (( had_existing == 1 )); then
            sim_mirror_archive_count=$(( sim_mirror_archive_count + 1 ))
            sim_mirror_archive_bytes=$(( sim_mirror_archive_bytes + cur_m_sz ))
          fi
          m_avail_delta=$(( m_avail_delta - needed_sz ))
        else
          df_m="$(pelago_branch_or_disk_df_bytes "${df_target}")"
          m_avail="${df_m##* }"
          [[ "${m_avail:-}" =~ ^[0-9]+$ ]] || m_avail=0
        fi
      done

      # Pass B: Mirror prune / archive
      if (( target_aborted == 0 )) && [[ "${mmode}" != "additive" && -d "${mpath}" ]]; then
        local m_utype m_usize m_urel target_unit_cnt=0
        local prune_types=() prune_sizes=() prune_rels=()
        while IFS=$'\t' read -r -d '' m_utype m_usize m_urel; do
          pelago_relpath_matches_prefixes "${m_urel}" "${minc}" || continue
          target_unit_cnt=$(( target_unit_cnt + 1 ))
          if [[ -z "${m_unit_br[${m_urel}]:-}" ]]; then
            prune_types+=("${m_utype}")
            prune_sizes+=("${m_usize}")
            prune_rels+=("${m_urel}")
          fi
        done < <(pelago_scan_units_in_root "${mpath}")

        if (( ${#prune_rels[@]} > 0 )); then
          if (( VAULT_DEGRADED == 1 )); then
            _reb_log_passive "WARN" "[WARN] [MIRROR-PRUNE-GUARD] Vault '${VAULT_NAME}' degraded (${VAULT_DEGRADED_REASON}); refusing to prune ${#prune_rels[@]} unit(s) on '${mpath}'." "MIRROR-DEGRADED:${mpath}"
            degraded_held=1
            last_err="${VAULT_DEGRADED_REASON}; prune held"
          elif (( mmaxdel > 0 && force_prune == 0 && target_unit_cnt > 0 && ${#prune_rels[@]} * 100 > target_unit_cnt * mmaxdel )); then
            local del_pct=$(( ${#prune_rels[@]} * 100 / target_unit_cnt ))
            _reb_log_passive "WARN" "[WARN] [MIRROR-PRUNE-GUARD] Refusing to prune ${#prune_rels[@]} of ${target_unit_cnt} unit(s) (${del_pct}% > maxdel=${mmaxdel}%) on '${mpath}' (pass --force-prune to override)." "MIRROR-MAXDEL:${mpath}"
            degraded_held=1
            last_err="maxdel guard (${del_pct}% > ${mmaxdel}%)"
          else
            local p_i
            for (( p_i = 0; p_i < ${#prune_rels[@]}; p_i++ )); do
              m_utype="${prune_types[p_i]}"
              m_usize="${prune_sizes[p_i]}"
              m_urel="${prune_rels[p_i]}"
              if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
                if [[ "$(pelago_verify_mirror_target "${mroot}" "${mpath}" "${mid}" "${mreqmnt}")" != "ONLINE" ]] || [[ ! -w "${mpath}" ]]; then
                  _reb_log "[WARN] [MIRROR-ERR] Target '${mpath}' disconnected during cleanup; stopping."
                  target_aborted=1
                  last_err="disconnected"
                  break
                fi
              fi
              if [[ "${mmode}" == "archive" ]]; then
                _reb_log "[MIRROR-ARCHIVE] Archiving deleted ${m_utype} ${mpath}:${m_urel} -> ${archive_root}/${m_urel}"
                if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
                  sim_mirror_archive_count=$(( sim_mirror_archive_count + 1 ))
                  sim_mirror_archive_bytes=$(( sim_mirror_archive_bytes + m_usize ))
                else
                  if ! mkdir -p "$(dirname "${archive_root}/${m_urel}")" 2>/dev/null; then
                    _reb_log "[WARN] [MIRROR-ERR] Failed to create archive directory in '${mpath}'; stopping."
                    target_aborted=1
                    last_err="archive error"
                    break
                  fi
                  if [[ "${m_utype}" == "dir" ]]; then
                    if [[ -e "${archive_root}/${m_urel}" ]]; then rm -rf "${archive_root}/${m_urel}" 2>/dev/null || true; fi
                    mv -T "${mpath}/${m_urel}" "${archive_root}/${m_urel}" || { target_aborted=1; last_err="archive move failed"; break; }
                  else
                    mv -f "${mpath}/${m_urel}" "${archive_root}/${m_urel}" || { target_aborted=1; last_err="archive move failed"; break; }
                  fi
                fi
              else
                _reb_log "[MIRROR-PRUNE] Removing deleted ${m_utype} ${mpath}:${m_urel}"
                if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
                  sim_mirror_delete_count=$(( sim_mirror_delete_count + 1 ))
                  sim_mirror_delete_bytes=$(( sim_mirror_delete_bytes + m_usize ))
                  m_avail_delta=$(( m_avail_delta + m_usize ))
                elif [[ "${m_utype}" == "dir" ]]; then
                  rm -rf "${mpath}/${m_urel}"
                else
                  rm -f "${mpath}/${m_urel}"
                fi
              fi
              m_deleted_u=$(( m_deleted_u + 1 ))
              m_changes=$(( m_changes + 1 ))
            done
          fi
        fi
      fi

      if (( m_changes > 0 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" && -d "${mpath}" ]]; then
        find "${mpath}" -mindepth 1 -depth -type d -not -name '.pelago-*' -not -path '*/.pelago-*' -empty -delete 2>/dev/null || true
      fi

      local final_st="SYNCED" final_ok="${now_ep}"
      if (( target_aborted == 1 )); then
        final_st="ERROR"
        final_ok="${prev_ok}"
      elif (( degraded_held == 1 )); then
        final_st="DEGRADED-HOLD"
        final_ok="${prev_ok}"
      elif (( pending_units > 0 || target_partial_err == 1 )); then
        final_st="PARTIAL"
        final_ok="${prev_ok}"
      fi
      pelago_write_mirror_state "${mpath}" "${final_st}" "${final_ok}" "${now_ep}" "${m_copied_u}" "${m_copied_b}" "${m_deleted_u}" "${pending_units}" "${pending_bytes}" "${last_err}"
    }

    local m_idx now_ep
    now_ep="$(_reb_now_epoch)"
    for (( m_idx = 0; m_idx < ${#MIRROR_DESTS[@]}; m_idx++ )); do
      local mpath="${MIRROR_DESTS[m_idx]}"
      local mroot="${MIRROR_ROOTS[m_idx]}"
      local mtrans="${MIRROR_TRANSIENT[m_idx]}"
      local mid="${MIRROR_IDS[m_idx]}"
      local mstale="${MIRROR_STALE_SEC[m_idx]}"
      local mreqmnt="${MIRROR_REQ_MOUNT[m_idx]}"

      pelago_read_mirror_state "${mpath}"
      local prev_ok="${MIR_ST_LAST_OK:-0}"
      local v_state
      v_state="$(pelago_verify_mirror_target "${mroot}" "${mpath}" "${mid}" "${mreqmnt}")"

      if [[ "${v_state}" == "WRONG-TARGET" ]]; then
        _reb_log_passive "WARN" "[WARN] [MIRROR-ID] Target '${mroot}' sentinel mismatch (wrong device mounted?); refusing sync to '${mpath}'." "MIRROR-WRONG:${mpath}"
        pelago_write_mirror_state "${mpath}" "WRONG-TARGET" "${prev_ok}" "${now_ep}" 0 0 0 0 0 "sentinel mismatch"
        continue
      elif [[ "${v_state}" == "OFFLINE" ]]; then
        pelago_write_mirror_state "${mpath}" "OFFLINE" "${prev_ok}" "${now_ep}" 0 0 0 0 0 ""
        if (( mtrans == 1 )); then
          if (( mstale > 0 && prev_ok > 0 )); then
            local off_age=$(( now_ep - prev_ok ))
            if (( off_age >= mstale )); then
              _reb_log_passive "WARN" "[WARN] [MIRROR-STALE] Transient mirror '${mpath}' offline and overdue (last sync $(pelago_format_duration "${off_age}") ago >= $(pelago_format_duration "${mstale}"))." "MIRROR-STALE:${mpath}"
            fi
          fi
        else
          _reb_log_passive "WARN" "[WARN] Mirror path '${mpath}' is missing/unmounted; skipping mirror sync." "MIRROR-MISSING:${mpath}"
        fi
        continue
      fi

      local target_lock_open=0
      if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
        local mlock
        mlock="$(pelago_mirror_lock_file "${mpath}")"
        if [[ ! -e "${mlock}" ]]; then
          ( umask 000; : > "${mlock}" ) 2>/dev/null || true
        fi
        if exec 6>"${mlock}" 2>/dev/null; then
          if ! flock -n 6; then
            exec 6>&- 2>/dev/null || true
            _reb_log_passive "WARN" "[DEFER] Mirror target '${mpath}' is currently busy with another sync." "MIRROR-BUSY:${mpath}"
            continue
          fi
          target_lock_open=1
        fi
      fi

      _reb_sync_one_mirror_online "${m_idx}" "${prev_ok}" "${now_ep}"
      (( target_lock_open == 1 )) && exec 6>&- 2>/dev/null || true
    done

    (( mirror_lock_open == 1 )) && exec 7>&- 2>/dev/null || true
    return 0
  }

  # 3d. Chain next vault or finalize permanent disk removal when REMOVING_DISKS is non-empty
  _reb_finalize_removing_disks() {
    [[ -n "${DISK_POOL:-}" ]] || return 0
    (( ${#REMOVING_DISKS[@]} > 0 )) || return 0
    local r_slot v pending_vault="" has_units=0
    for r_slot in "${REMOVING_DISKS[@]}"; do
      pending_vault=""
      while IFS= read -r v; do
        [[ -n "${v}" ]] || continue
        local v_info v_repl v_sub
        v_info="$(bash -c 'source "$1" 2>/dev/null; printf "%s\t%s" "${REPLICATION:-1}" "${BRANCH_SUBDIR:-}"' _ "${PELAGO_CONF_DIR}/${v}.conf")"
        v_repl="${v_info%%$'\t'*}"
        v_sub="${v_info#*$'\t'}"
        [[ "${v_repl:-1}" =~ ^-?[0-9]+$ ]] || v_repl=1
        (( v_repl <= 0 )) && continue
        if [[ "${PELAGO_SIMULATE:-0}" == "1" && "${v}" == "${VAULT_NAME}" ]]; then
          continue
        fi
        local r_dir="${DISK_MOUNT_BASE}/disk${r_slot}/${v_sub}"
        [[ -d "${r_dir}" ]] || continue
        has_units=0
        if [[ -n "$(find "${r_dir}" -mindepth 1 \( -type f -o -type l \) -print -quit 2>/dev/null || true)" ]]; then
          has_units=1
        fi
        if (( has_units == 1 )); then
          pending_vault="${v}"
          break
        fi
      done < <(pelago_vaults_in_pool "${DISK_POOL}")

      if [[ -n "${pending_vault}" ]]; then
        if [[ "${pending_vault}" != "${VAULT_NAME}" ]]; then
          _reb_log "[REMOVE-DISK] Chaining drain for disk${r_slot} to vault '${pending_vault}'."
          pelago_systemctl start --no-block "pelago-reconcile@${pending_vault}.service" || true
        fi
      else
        _reb_log "[REMOVE-DISK] All REPLICATION>=1 vaults drained disk${r_slot}; finalizing removal."
        if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
          # shellcheck source=./ctl.sh
          source "${PELAGO_LIB_DIR}/ctl.sh"
          pelago_pool_finalize_remove "${DISK_POOL}" "disk${r_slot}"
        fi
      fi
    done
  }

  if [[ "${mode}" != "mirrors-only" ]]; then
    _reb_finalize_removing_disks || true
  fi

  # 4. Free-space / proportional equalizer loop (skipped in pack mode, yielded scope, or when all branches hold replicas)
  if [[ "${mode}" != "mirrors-only" && "${EFFECTIVE_REBALANCE_SCOPE:-pool}" == "yield" ]]; then
    _reb_log_passive "YIELD" "[YIELD] Skipping equalization for '${VAULT_NAME}' (${POOL_CONFLICT_REASON:-yielded})." "YIELD:${POOL_CONFLICT_REASON:-yielded}"
  fi
  if [[ "${mode}" != "mirrors-only" && "${BALANCE_STRATEGY}" != "pack" && "${EFFECTIVE_REBALANCE_SCOPE:-pool}" != "yield" && "${EFFECTIVE_REBALANCE_SCOPE:-pool}" != "disabled" ]] && (( ${#RW_BRANCHES[@]} >= 2 && REPLICATION < ${#RW_BRANCHES[@]} )); then

  local eq_max_par
  eq_max_par="$(pelago_effective_parallel_limit)"

  _reb_eq_exec_single_move() {
    local _src_br="$1" _dst_br="$2" _utype="$3" _usize="$4" _urel="$5" _st_name="$6" _res_file="${7:-}"
    local _t0 _t1 _rel_parent _st_dir="${_dst_br}/${_st_name}"
    _t0="$(date +%s)"
    _rel_parent="$(dirname "${_urel}")"

    local _s_lbl _d_lbl
    _s_lbl="$(pelago_branch_disk_name "${_src_br}")"
    _d_lbl="$(pelago_branch_disk_name "${_dst_br}")"
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
      "MOVE" "${VAULT_NAME}" "${_s_lbl}" "${_d_lbl}" "${_utype}" "${_usize}" "${_t0}" "${_urel}" \
      > "${_st_dir}/.pelago-meta" 2>/dev/null || true

    if [[ "${_utype}" == "dir" ]]; then
      local src_state_before src_state_after src_tree dst_tree rsync_rc=0
      src_state_before="$(pelago_dir_source_state_digest "${_src_br}/${_urel}")"
      rsync -aW --inplace --fsync "${_src_br}/${_urel}/" "${_st_dir}/" || rsync_rc=$?
      _t1="$(date +%s)"

      if (( rsync_rc != 0 )); then
        rm -rf "${_st_dir}"
        if (( rsync_rc == 23 || rsync_rc == 24 )); then
          _reb_log "[SKIP] Source unit '${_urel}' changed during copy (rsync rc=${rsync_rc}); skipping for this pass."
          [[ -n "${_res_file}" ]] && printf 'SKIP\t0\n' > "${_res_file}"
          return 2
        fi
        _reb_log "[ERROR] rsync failed (rc=${rsync_rc}) copying '${_urel}'; cleaning staging dir."
        [[ -n "${_res_file}" ]] && printf 'ERR\t0\n' > "${_res_file}"
        return 1
      fi

      src_state_after="$(pelago_dir_source_state_digest "${_src_br}/${_urel}")"
      if [[ "${src_state_before}" != "${src_state_after}" ]] || pelago_dir_has_excluded_files "${_src_br}/${_urel}"; then
        _reb_log "[SKIP] Source unit '${_urel}' was modified during transfer; cleaning staging dir and deferring."
        rm -rf "${_st_dir}"
        [[ -n "${_res_file}" ]] && printf 'SKIP\t0\n' > "${_res_file}"
        return 2
      fi

      src_tree="$(pelago_dir_tree_digest "${_src_br}/${_urel}")"
      dst_tree="$(pelago_dir_tree_digest "${_st_dir}")"
      if [[ "${src_tree}" == "missing" || "${src_tree}" != "${dst_tree}" ]]; then
        _reb_log "[ERROR] Directory integrity mismatch for '${_urel}' (src=${src_tree} vs dst=${dst_tree}); cleaning staging dir."
        rm -rf "${_st_dir}"
        [[ -n "${_res_file}" ]] && printf 'ERR\t0\n' > "${_res_file}"
        return 1
      fi

      rm -f "${_st_dir}/.pelago-meta" 2>/dev/null || true
      if [[ "${_rel_parent}" != "." ]]; then
        mkdir -p "${_dst_br}/${_rel_parent}"
      fi
      if [[ -d "${_dst_br}/${_urel}" ]]; then
        find "${_dst_br}/${_urel}" -depth -type d -empty -delete 2>/dev/null || true
      fi
      if [[ -d "${_dst_br}/${_urel}" ]]; then
        rsync -aW -u --fsync "${_st_dir}/" "${_dst_br}/${_urel}/"
        rm -rf "${_st_dir}"
      else
        mv -T "${_st_dir}" "${_dst_br}/${_urel}"
      fi
      pelago_safe_remove_copied_tree "${_src_br}/${_urel}" "${_dst_br}/${_urel}"
    else
      local src_meta_before src_meta_after rsync_rc=0
      src_meta_before="$(stat -c '%s:%Y' "${_src_br}/${_urel}" 2>/dev/null || echo "missing")"
      rsync -aW --inplace --fsync "${_src_br}/${_urel}" "${_st_dir}/payload" || rsync_rc=$?
      _t1="$(date +%s)"

      if (( rsync_rc != 0 )); then
        rm -rf "${_st_dir}"
        if (( rsync_rc == 23 || rsync_rc == 24 )); then
          _reb_log "[SKIP] File '${_urel}' changed during copy (rsync rc=${rsync_rc}); skipping for this pass."
          [[ -n "${_res_file}" ]] && printf 'SKIP\t0\n' > "${_res_file}"
          return 2
        fi
        _reb_log "[ERROR] rsync failed (rc=${rsync_rc}) copying '${_urel}'; cleaning staging dir."
        [[ -n "${_res_file}" ]] && printf 'ERR\t0\n' > "${_res_file}"
        return 1
      fi

      src_meta_after="$(stat -c '%s:%Y' "${_src_br}/${_urel}" 2>/dev/null || echo "missing")"
      if [[ "${src_meta_before}" == "missing" || "${src_meta_before}" != "${src_meta_after}" ]]; then
        _reb_log "[SKIP] File '${_urel}' was modified during transfer; cleaning staging dir and deferring."
        rm -rf "${_st_dir}"
        [[ -n "${_res_file}" ]] && printf 'SKIP\t0\n' > "${_res_file}"
        return 2
      fi

      local dst_sz
      dst_sz="$(stat -c '%s' "${_st_dir}/payload" 2>/dev/null || echo 0)"
      if (( dst_sz != _usize )); then
        _reb_log "[ERROR] File size mismatch for '${_urel}' (${dst_sz} != ${_usize}); cleaning staging dir."
        rm -rf "${_st_dir}"
        [[ -n "${_res_file}" ]] && printf 'ERR\t0\n' > "${_res_file}"
        return 1
      fi

      rm -f "${_st_dir}/.pelago-meta" 2>/dev/null || true
      if [[ "${_rel_parent}" != "." ]]; then
        mkdir -p "${_dst_br}/${_rel_parent}"
      fi
      mv -f "${_st_dir}/payload" "${_dst_br}/${_urel}"
      rmdir "${_st_dir}" 2>/dev/null || rm -rf "${_st_dir}"
      if [[ "$(stat -c '%s:%Y' "${_src_br}/${_urel}" 2>/dev/null || echo "changed")" == "${src_meta_before}" ]]; then
        rm -f "${_src_br}/${_urel}"
      fi
    fi

    local _elapsed=$(( _t1 - _t0 ))
    (( _elapsed <= 0 )) && _elapsed=1
    [[ -n "${_res_file}" ]] && printf 'DONE\t%d\n' "${_elapsed}" > "${_res_file}"
    return 0
  }

  local moves_done=0
  declare -A skipped_units=()
  while true; do
    if (( moves_done > 0 )); then
      _reb_yield_to_higher_priority_siblings "equalizer" || true
    fi
    pelago_scan_rw_branches || break
    (( ${#RW_BRANCHES[@]} >= 2 )) || break
    _reb_scan_branch_summaries
    _reb_compute_extremes

    if (( MIN_IDX == -1 || MAX_IDX == -1 || MIN_IDX == MAX_IDX )); then
      break
    fi
    if (( SPREAD_BYTES <= threshold_bytes )); then
      break
    fi

    local max_surplus="${BRANCH_SURPLUS[MAX_IDX]}"
    local max_avail="${BRANCH_AVAIL[MAX_IDX]}"

    # Sort branch indices by ascending surplus so we shed from the most over-full drive first,
    # falling back to the next-fullest imbalanced drive if the fullest only holds oversized units.
    local sorted_src=()
    while IFS=' ' read -r _ s_idx; do
      if [[ -n "${s_idx:-}" ]]; then
        sorted_src+=("${s_idx}")
      fi
    done < <(
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        if (( i == MAX_IDX )); then
          continue
        fi
        if (( BRANCH_UNIT_COUNTS[i] <= 0 )); then
          continue
        fi
        printf '%s %d\n' "${BRANCH_SURPLUS[i]}" "${i}"
      done | sort -n -k1,1
    )

    local chosen_src_idx=-1 chosen_type="" chosen_size=0 chosen_rel=""
    local cand_idx pair_spread utype usize urel
    for cand_idx in "${sorted_src[@]}"; do
      pair_spread=$(( max_surplus - BRANCH_SURPLUS[cand_idx] ))
      if (( pair_spread <= threshold_bytes )); then
        break
      fi

      while IFS=$'\t' read -r -d '' utype usize urel; do
        if [[ -n "${skipped_units[${cand_idx}:${urel}]:-}" || -n "${SIM_SIMULATED_DELETED[${RW_BRANCHES[cand_idx]}:${urel}]:-}" ]]; then
          continue
        fi
        if (( REPLICATION > 1 )) && [[ -e "${RW_BRANCHES[MAX_IDX]}/${urel}" || -n "${SIM_SIMULATED_PRESENT[${RW_BRANCHES[MAX_IDX]}:${urel}]:-}" ]]; then
          continue
        fi
        if (( usize <= 0 )); then
          continue
        fi
        if (( 2 * usize + hysteresis_bytes >= 2 * pair_spread )); then
          continue
        fi
        if (( max_avail < usize + min_avail_bytes )); then
          continue
        fi
        if (( usize > chosen_size )); then
          chosen_src_idx="${cand_idx}"
          chosen_type="${utype}"
          chosen_size="${usize}"
          chosen_rel="${urel}"
        fi
      done < <(pelago_scan_units_in_root "${RW_BRANCHES[cand_idx]}")

      if (( chosen_src_idx != -1 )); then
        break
      fi
    done

    if (( chosen_src_idx == -1 )); then
      break
    fi

    local src_branch="${RW_BRANCHES[chosen_src_idx]}"
    local src_disk
    src_disk="$(pelago_branch_disk_name "${src_branch}")"
    local token
    token="$(date +%s)-${BASHPID}-${RANDOM}"
    local stage_name=".rebalance.${token}"
    local actual_dst_branch=""

    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      actual_dst_branch="${RW_BRANCHES[MAX_IDX]}"
    elif [[ "${PELAGO_TEST_MODE:-0}" != "1" && "${fstype}" == "fuse.mergerfs" && "${BALANCE_STRATEGY}" != "equal-used-pct" ]]; then
      mkdir "${VAULT_MOUNT}/${stage_name}"
      for br in "${RW_BRANCHES[@]}"; do
        if [[ -d "${br}/${stage_name}" ]]; then
          actual_dst_branch="${br}"
          break
        fi
      done
      if (( REPLICATION > 1 )) && [[ -n "${actual_dst_branch}" && -e "${actual_dst_branch}/${chosen_rel}" ]]; then
        rmdir "${actual_dst_branch}/${stage_name}" 2>/dev/null || rm -rf "${actual_dst_branch}/${stage_name}"
        actual_dst_branch="${RW_BRANCHES[MAX_IDX]}"
        mkdir -p "${actual_dst_branch}/${stage_name}"
      fi
    else
      actual_dst_branch="${RW_BRANCHES[MAX_IDX]}"
      mkdir -p "${actual_dst_branch}/${stage_name}"
    fi

    if [[ -z "${actual_dst_branch}" ]]; then
      _reb_log "[ERROR] Could not locate staging directory ${stage_name} on any RW branch! Aborting."
      return 1
    fi

    if [[ "${actual_dst_branch}" == "${src_branch}" ]]; then
      _reb_log_passive "STOP" "[STOP] Placement probed back onto source ${src_disk}; cleaning staging dir and stopping." "STOP:self:${src_disk}"
      [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || rmdir "${actual_dst_branch}/${stage_name}" 2>/dev/null || rm -rf "${actual_dst_branch}/${stage_name}"
      break
    fi

    local dst_idx=-1
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      if [[ "${RW_BRANCHES[i]}" == "${actual_dst_branch}" ]]; then
        dst_idx="${i}"
        break
      fi
    done
    if (( dst_idx == -1 || BRANCH_AVAIL[dst_idx] < chosen_size + min_avail_bytes )); then
      _reb_log_passive "STOP" "[STOP] Destination branch lacks $(pelago_format_bytes "${chosen_size}") + safety floor; stopping." "STOP:floor"
      [[ "${PELAGO_SIMULATE:-0}" == "1" ]] || rmdir "${actual_dst_branch}/${stage_name}" 2>/dev/null || rm -rf "${actual_dst_branch}/${stage_name}"
      break
    fi

    local dst_disk
    dst_disk="$(pelago_branch_disk_name "${actual_dst_branch}")"

    if (( moves_done == 0 )); then
      _reb_log "=================================================================="
      _reb_log "Imbalance detected in '${VAULT_NAME}': spread=$(pelago_format_bytes "${SPREAD_BYTES}") (> $(pelago_format_bytes "${threshold_bytes}")). Starting rebalance."
    fi

    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      _reb_log "[MOVE $(( moves_done + 1 ))] Copying ${chosen_type} ${src_disk}:${chosen_rel} ($(pelago_format_bytes "${chosen_size}")) -> ${dst_disk}"
      _reb_sim_record_copy "${actual_dst_branch}" "${chosen_rel}" "${chosen_size}"
      _reb_sim_record_delete "${src_branch}" "${chosen_rel}" "${chosen_size}"
      pelago_scan_rw_branches || true
      _reb_scan_branch_summaries
      _reb_compute_extremes
      moves_done=$(( moves_done + 1 ))
      local mbps=$(( chosen_size / 1024 / 1024 ))
      _reb_log "[DONE ${moves_done}] ${src_disk} -> ${dst_disk} (${chosen_rel}) in 1s (~${mbps} MiB/s) | remaining spread=$(pelago_format_bytes "${SPREAD_BYTES}")"
    else
      # Collect wave jobs: move #1 plus any additional disjoint (src, dst) pairs when eq_max_par > 1
      local w_src_idx=("${chosen_src_idx}") w_src_br=("${src_branch}") w_dst_br=("${actual_dst_branch}")
      local w_type=("${chosen_type}") w_size=("${chosen_size}") w_rel=("${chosen_rel}")
      local w_stage=("${stage_name}") w_sdisk=("${src_disk}") w_ddisk=("${dst_disk}")

      if [[ "${mode}" == "loop" ]] && (( eq_max_par > 1 && ${#RW_BRANCHES[@]} >= 4 )); then
        declare -A eq_busy_disk=()
        eq_busy_disk["${src_disk}"]=1
        eq_busy_disk["${dst_disk}"]=1
        local wave_cap=$(( eq_max_par / 2 ))
        (( wave_cap < 2 )) && wave_cap=2

        while (( ${#w_src_idx[@]} < wave_cap )); do
          local ext_dst=-1 ext_max_surp=0
          for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
            local dn
            dn="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
            [[ -z "${eq_busy_disk[${dn}]:-}" ]] || continue
            if (( ext_dst == -1 || BRANCH_SURPLUS[i] > ext_max_surp )); then
              ext_dst="${i}"
              ext_max_surp="${BRANCH_SURPLUS[i]}"
            fi
          done
          (( ext_dst != -1 )) || break

          local ext_src=-1 ext_type="" ext_size=0 ext_rel=""
          for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
            (( i == ext_dst || BRANCH_UNIT_COUNTS[i] <= 0 )) && continue
            local sn
            sn="$(pelago_branch_disk_name "${RW_BRANCHES[i]}")"
            [[ -z "${eq_busy_disk[${sn}]:-}" ]] || continue
            local ps=$(( ext_max_surp - BRANCH_SURPLUS[i] ))
            (( ps > threshold_bytes )) || continue
            while IFS=$'\t' read -r -d '' utype usize urel; do
              [[ -z "${skipped_units[${i}:${urel}]:-}" ]] || continue
              (( REPLICATION > 1 )) && [[ -e "${RW_BRANCHES[ext_dst]}/${urel}" ]] && continue
              (( usize > 0 )) || continue
              (( 2 * usize + hysteresis_bytes < 2 * ps )) || continue
              (( BRANCH_AVAIL[ext_dst] >= usize + min_avail_bytes )) || continue
              if (( usize > ext_size )); then
                ext_src="${i}"
                ext_type="${utype}"
                ext_size="${usize}"
                ext_rel="${urel}"
              fi
            done < <(pelago_scan_units_in_root "${RW_BRANCHES[i]}")
          done
          (( ext_src != -1 )) || break

          local ext_tok=".rebalance.$(date +%s)-${BASHPID}-${RANDOM}-${#w_src_idx[@]}"
          local ext_dbr="${RW_BRANCHES[ext_dst]}" ext_sbr="${RW_BRANCHES[ext_src]}"
          local ext_dd ext_sd
          ext_dd="$(pelago_branch_disk_name "${ext_dbr}")"
          ext_sd="$(pelago_branch_disk_name "${ext_sbr}")"
          mkdir -p "${ext_dbr}/${ext_tok}"
          eq_busy_disk["${ext_dd}"]=1
          eq_busy_disk["${ext_sd}"]=1
          w_src_idx+=("${ext_src}"); w_src_br+=("${ext_sbr}"); w_dst_br+=("${ext_dbr}")
          w_type+=("${ext_type}"); w_size+=("${ext_size}"); w_rel+=("${ext_rel}")
          w_stage+=("${ext_tok}"); w_sdisk+=("${ext_sd}"); w_ddisk+=("${ext_dd}")
        done
      fi

      local j
      if (( ${#w_src_idx[@]} == 1 )); then
        _reb_log "[MOVE $(( moves_done + 1 ))] Copying ${chosen_type} ${src_disk}:${chosen_rel} ($(pelago_format_bytes "${chosen_size}")) -> ${dst_disk}"
        local sres rc_single=0 sfile
        sfile="$(mktemp)"
        _reb_eq_exec_single_move "${src_branch}" "${actual_dst_branch}" "${chosen_type}" "${chosen_size}" "${chosen_rel}" "${stage_name}" "${sfile}" || rc_single=$?
        sres="$(cat "${sfile}" 2>/dev/null || true)"
        rm -f "${sfile}"
        if (( rc_single == 2 )) || [[ "${sres}" == SKIP* ]]; then
          skipped_units["${chosen_src_idx}:${chosen_rel}"]=1
          continue
        elif (( rc_single != 0 )); then
          return 1
        fi
        local elapsed="${sres#*$'\t'}"
        [[ "${elapsed:-}" =~ ^[0-9]+$ ]] || elapsed=1
        pelago_scan_rw_branches || true
        pelago_sync_spanning_dirs
        _reb_scan_branch_summaries
        _reb_compute_extremes
        local mbps=$(( (chosen_size / 1024 / 1024) / elapsed ))
        moves_done=$(( moves_done + 1 ))
        _reb_log "[DONE ${moves_done}] ${src_disk} -> ${dst_disk} (${chosen_rel}) in ${elapsed}s (~${mbps} MiB/s) | remaining spread=$(pelago_format_bytes "${SPREAD_BYTES}")"
      else
        local wave_res_files=() wave_pids=()
        for (( j = 0; j < ${#w_src_idx[@]}; j++ )); do
          _reb_log "[MOVE $(( moves_done + j + 1 ))] Copying ${w_type[j]} ${w_sdisk[j]}:${w_rel[j]} ($(pelago_format_bytes "${w_size[j]}")) -> ${w_ddisk[j]}"
          local rf
          rf="$(mktemp)"
          wave_res_files+=("${rf}")
          (
            _reb_eq_exec_single_move "${w_src_br[j]}" "${w_dst_br[j]}" "${w_type[j]}" "${w_size[j]}" "${w_rel[j]}" "${w_stage[j]}" "${rf}"
          ) &
          wave_pids+=("$!")
        done
        local wave_err=0 j_rc=0
        for (( j = 0; j < ${#wave_pids[@]}; j++ )); do
          j_rc=0
          wait "${wave_pids[j]}" || j_rc=$?
          local jres
          jres="$(cat "${wave_res_files[j]}" 2>/dev/null || true)"
          rm -f "${wave_res_files[j]}"
          if (( j_rc == 2 )) || [[ "${jres}" == SKIP* ]]; then
            skipped_units["${w_src_idx[j]}:${w_rel[j]}"]=1
          elif (( j_rc != 0 )); then
            wave_err=1
          fi
        done
        (( wave_err == 0 )) || return 1

        pelago_scan_rw_branches || true
        pelago_sync_spanning_dirs
        _reb_scan_branch_summaries
        _reb_compute_extremes
        moves_done=$(( moves_done + ${#w_src_idx[@]} ))
        _reb_log "[DONE WAVE] Completed ${#w_src_idx[@]} parallel move(s) | remaining spread=$(pelago_format_bytes "${SPREAD_BYTES}")"
      fi
    fi

    if [[ "${mode}" == "once" ]]; then
      break
    fi
  done

  if (( moves_done > 0 )); then
    pelago_scan_rw_branches || true
    _reb_scan_branch_summaries
    _reb_compute_extremes
    _reb_log "Rebalance pass finished (${moves_done} unit(s) redistributed; current spread=$(pelago_format_bytes "${SPREAD_BYTES}"))."
    _reb_log "=================================================================="
  fi
  fi

  if [[ "${mode}" != "mirrors-only" ]]; then
    _reb_backfill_staging || true
  fi

  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${PELAGO_HOLD_POOL_LOCK:-0}" != "1" ]]; then
    exec 8>&- 2>/dev/null || true
  fi
  if [[ "${PELAGO_HOLD_POOL_LOCK:-0}" != "1" ]]; then
    _reb_sync_mirrors || true
  fi

  _reb_print_sim_summary
  if [[ "${mode}" == "mirrors-only" ]]; then
    if [[ "${PELAGO_SIMULATE:-0}" != "1" && ${#REB_PASS_PASSIVE_LINES[@]} -gt 0 ]]; then
      local _pline
      for _pline in "${REB_PASS_PASSIVE_LINES[@]}"; do
        _reb_log_raw "${_pline}"
      done
    fi
    return 0
  fi

  _reb_finalize_pass_logs
  if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    rm -f "${busy_state_file}" 2>/dev/null || true
    if [[ "${PELAGO_HOLD_POOL_LOCK:-0}" != "1" ]]; then
      exec 9>&- 2>/dev/null || true
    fi
  fi

  if [[ "${mode}" == "loop" && "${PELAGO_SIMULATE:-0}" != "1" && ( "${PELAGO_TEST_MODE:-0}" != "1" || "${PELAGO_TEST_PREEMPT:-0}" == "1" ) && -n "${DISK_POOL:-}" && "${PELAGO_CHAINED_PASS:-0}" != "1" ]]; then
    local _cur_pool="${DISK_POOL}" _cur_vault="${VAULT_NAME}"

    local _sorted_sibs=() _sline _sv _chain_reason
    IFS=$'\n' read -r -d '' -a _sorted_sibs < <(_reb_sorted_pool_siblings && printf '\0') || true
    for _sline in "${_sorted_sibs[@]}"; do
      [[ -n "${_sline}" ]] || continue
      _sv="${_sline#*$'\t'}"
      _chain_reason="$(_reb_sibling_has_urgent_work "${_sv}")"
      if [[ -n "${_chain_reason}" ]]; then
        (
          unset PELAGO_CONF
          export PELAGO_CHAINED_PASS=1
          if [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
            unset PELAGO_TEST_BRANCHES
            export PELAGO_TEST_AUTO_BRANCHES=1
          fi
          pelago_rebalance_main "${_sv}"
        ) || true
      fi
    done
  fi
}
