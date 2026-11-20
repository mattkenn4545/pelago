# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/ctl.sh — Status, vault init, and live hot-add / hot-remove
# ==============================================================================

pelago_status_single() {
  local vname="$1"
  pelago_load_vault "${vname}" || return 1

  local rules_desc="none"
  if (( ${#COLOCATE_RULES[@]} > 0 )); then
    rules_desc="${COLOCATE_RULES[*]}"
  fi

  echo "=== Pelago Vault: ${VAULT_NAME} (${VAULT_MOUNT}) ==="
  echo "Config     : ${CONF_FILE}"
  if [[ -n "${DISK_POOL:-}" ]]; then
    echo "Disk Pool  : ${DISK_POOL} (${POOL_CONF_FILE})"
    pelago_resolve_pool_rebalance_role
    echo "Priority   : ${REBALANCE_PRIORITY} (scope: ${REBALANCE_SCOPE} -> ${EFFECTIVE_REBALANCE_SCOPE}; pool primary: ${POOL_PRIMARY_VAULT})"
  fi
  echo "Strategy   : ${BALANCE_STRATEGY} (cache: ${CACHE_MODE}, create: ${PELAGO_CREATE_POLICY})"
  echo "Cache      : ${CACHE_MODE} (drop-on-close=${DROP_CACHE_ON_CLOSE:-1})"
  echo "Split-level: depth=${COLOCATE_DEPTH} (rules: ${rules_desc})"
  echo "Replication: ${REPLICATION}"

  shopt -s nullglob
  local disk_dirs=( "${DISK_MOUNT_BASE}"/disk* )
  shopt -u nullglob

  if [[ -n "${DISK_POOL:-}" ]]; then
    pelago_calc_pool_reapable "${DISK_POOL}"
  else
    POOL_REAPABLE_VAULTS=()
    POOL_REAPABLE_TOTAL_BYTES=0
    POOL_REAPABLE_TOTAL_UNITS=0
    declare -gA POOL_DISK_REAPABLE_BYTES=()
    declare -gA POOL_DISK_REAPABLE_UNITS=()
  fi

  local raw_vault_free_b=0 _dd _df_l
  if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
    raw_vault_free_b="$(df -PB1 "${VAULT_MOUNT}" 2>/dev/null | awk 'NR==2 {print $4}')"
    [[ "${raw_vault_free_b:-}" =~ ^[0-9]+$ ]] || raw_vault_free_b=0
  else
    for _dd in "${disk_dirs[@]}"; do
      if findmnt -rn "${_dd}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
        _df_l="$(pelago_branch_or_disk_df_bytes "${_dd}" "${_dd}/${BRANCH_SUBDIR}")"
        raw_vault_free_b=$(( raw_vault_free_b + ${_df_l##* } ))
      fi
    done
  fi

  if (( REPLICATION >= 1 && POOL_REAPABLE_TOTAL_BYTES > 0 )); then
    local eff_vault_free_b=$(( raw_vault_free_b + POOL_REAPABLE_TOTAL_BYTES ))
    echo "Eff. Free  : $(pelago_format_human_bytes "${eff_vault_free_b}") ($(pelago_format_human_bytes "${raw_vault_free_b}") raw free + $(pelago_format_human_bytes "${POOL_REAPABLE_TOTAL_BYTES}") reapable across ${POOL_REAPABLE_TOTAL_FILES} files in ${POOL_REAPABLE_VAULTS[*]})"
  elif (( REPLICATION < 0 && POOL_REAPABLE_TOTAL_BYTES > 0 )); then
    echo "Reapable   : $(pelago_format_human_bytes "${POOL_REAPABLE_TOTAL_BYTES}") across ${POOL_REAPABLE_TOTAL_FILES} files (reclaimable by REPLICATION>=1 vaults)"
  fi

  if [[ -n "${DISK_POOL:-}" ]]; then
    pelago_print_pool_reap_warnings "${DISK_POOL}"
  fi
  if (( ${#SEED_PATHS[@]} > 0 )); then
    echo "Seed Paths : ${SEED_PATHS[*]}"
  fi
  if (( ${#MIRROR_DESTS[@]} > 0 )); then
    local m_i m_dest m_root m_scope m_trans m_mode m_id m_stale m_reqm m_st m_meta=() m_badge m_part
    local now_ep
    now_ep="$(date +%s)"
    [[ "${PELAGO_TEST_MODE:-0}" == "1" && "${PELAGO_TEST_NOW:-}" =~ ^[0-9]+$ ]] && now_ep="${PELAGO_TEST_NOW}"
    for (( m_i = 0; m_i < ${#MIRROR_DESTS[@]}; m_i++ )); do
      m_dest="${MIRROR_DESTS[m_i]}"
      m_root="${MIRROR_ROOTS[m_i]}"
      m_scope="${MIRROR_SCOPES[m_i]}"
      m_trans="${MIRROR_TRANSIENT[m_i]}"
      m_mode="${MIRROR_MODES[m_i]}"
      m_id="${MIRROR_IDS[m_i]}"
      m_stale="${MIRROR_STALE_SEC[m_i]}"
      m_reqm="${MIRROR_REQ_MOUNT[m_i]}"

      pelago_read_mirror_state "${m_dest}"
      if pelago_mirror_is_syncing "${m_dest}"; then
        m_st="SYNCING"
      else
        m_st="$(pelago_verify_mirror_target "${m_root}" "${m_dest}" "${m_id}" "${m_reqm}")"
      fi

      m_meta=("${m_scope}" "mode=${m_mode}")
      (( m_trans == 1 )) && m_meta+=("transient")
      if [[ "${m_st}" == "ONLINE" ]]; then
        case "${MIR_ST_STATUS}" in
          DEGRADED-HOLD|PARTIAL|ERROR|SYNCED) m_meta+=("${MIR_ST_STATUS}") ;;
        esac
      fi
      if (( MIR_ST_LAST_OK > 0 )); then
        local sync_age=$(( now_ep - MIR_ST_LAST_OK ))
        (( sync_age < 0 )) && sync_age=0
        m_meta+=("last: $(pelago_format_duration "${sync_age}") ago")
        if [[ "${m_st}" == "OFFLINE" ]] && (( m_trans == 1 && m_stale > 0 && sync_age >= m_stale )); then
          m_meta+=("STALE")
        fi
      else
        m_meta+=("never synced")
      fi
      if (( MIR_ST_PENDING_UNITS > 0 )); then
        m_meta+=("pending: ${MIR_ST_PENDING_UNITS} ($(pelago_format_human_bytes "${MIR_ST_PENDING_BYTES}"))")
      fi
      if [[ -n "${MIR_ST_LAST_ERR}" && "${m_st}" != "OFFLINE" ]]; then
        m_meta+=("${MIR_ST_LAST_ERR}")
      fi
      if [[ "${m_st}" == "SYNCING" ]]; then
        m_meta+=("DO NOT DISCONNECT")
      elif [[ "${m_st}" == "ONLINE" && "${MIR_ST_STATUS}" == "SYNCED" && ${MIR_ST_PENDING_UNITS} -eq 0 ]]; then
        m_meta+=("safe to disconnect")
      fi

      m_badge="${m_st}"
      for m_part in "${m_meta[@]}"; do
        m_badge+=", ${m_part}"
      done
      if (( m_i == 0 )); then
        echo "Mirrors    : ${m_dest} [${m_badge}]"
      else
        echo "             ${m_dest} [${m_badge}]"
      fi
    done
  elif (( ${#POOL_MIRROR_PATHS[@]} > 0 && POOL_MIRROR_ACTIVE == 0 )); then
    echo "Mirrors    : skipped (pool mirrors default to REPLICATION>=1; set USE_POOL_MIRROR=1 to opt in)"
  fi
  if (( ${#STAGING_DIRS[@]} > 0 )); then
    pelago_scan_rw_branches >/dev/null 2>&1 || true
    pelago_scan_ro_branches >/dev/null 2>&1 || true
    local st_idx _st_eff_r=1 _st_max_r _sd _st_mf _st_hw _st_lw _st_warm _st_bf _st_extra
    (( REPLICATION > 1 )) && _st_eff_r="${REPLICATION}"
    _st_max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
    (( _st_max_r > 0 && _st_eff_r > _st_max_r )) && _st_eff_r="${_st_max_r}"
    for (( st_idx = 0; st_idx < ${#STAGING_DIRS[@]}; st_idx++ )); do
      _sd="${STAGING_DIRS[st_idx]}"
      _st_mf="$(pelago_format_human_bytes "${STAGING_MINFREE_B[st_idx]:-0}")"
      _st_hw="${STAGING_HW_PCT[st_idx]:-${STAGING_HIGH_WATER_PCT}}"
      _st_lw="${STAGING_LW_PCT[st_idx]:-${STAGING_LOW_WATER_PCT}}"
      _st_warm="off"
      (( STAGING_WARM_ACTIVE == 1 && ${STAGING_TTLS[st_idx]:-0} > 0 )) && _st_warm="on"
      _st_extra="ttl=${STAGING_TTLS[st_idx]}s, warm=${_st_warm}, hw=${_st_hw}%/lw=${_st_lw}%, minfree=${_st_mf}"
      if (( STAGING_WARM_ACTIVE == 1 && ${STAGING_TTLS[st_idx]:-0} > 0 && ${STAGING_BACKFILL_SEC[st_idx]:-0} > 0 )); then
        _st_extra+=", backfill=${STAGING_BACKFILL_SEC[st_idx]}s @ <=${STAGING_BACKFILL_PCT[st_idx]}%"
      fi
      if [[ "${_st_warm}" == "on" && -d "${_sd}" ]]; then
        pelago_stage_catalog_load "${_sd}"
        local _w_cnt=0 _w_b=0 _p_cnt=0 _p_b=0 _fsz _fmt _frel _darr=()
        while IFS=$'\t' read -r -d '' _fsz _fmt _frel; do
          [[ -n "${_frel}" ]] || continue
          if [[ "${STAGE_CAT_ALIVE[${_frel}]:-0}" == "1" && "${STAGE_CAT_SIZE[${_frel}]:-}" == "${_fsz}" && "${STAGE_CAT_MTIME[${_frel}]:-}" == "${_fmt}" && -n "${STAGE_CAT_DISKS[${_frel}]:-}" ]]; then
            IFS=',' read -r -a _darr <<< "${STAGE_CAT_DISKS[${_frel}]}"
            if (( ${#_darr[@]} >= _st_eff_r )); then
              _w_cnt=$(( _w_cnt + 1 ))
              _w_b=$(( _w_b + _fsz ))
              continue
            fi
          fi
          _p_cnt=$(( _p_cnt + 1 ))
          _p_b=$(( _p_b + _fsz ))
        done < <(pelago_scan_files_in_root "${_sd}")
        _st_extra+=" | warm=${_w_cnt} ($(pelago_format_human_bytes "${_w_b}")), pending=${_p_cnt} ($(pelago_format_human_bytes "${_p_b}"))"
      fi
      if (( st_idx == 0 )); then
        echo "Staging    : ${_sd} (${_st_extra})"
      else
        echo "             ${_sd} (${_st_extra})"
      fi
    done
    for (( st_idx = 0; st_idx < ${#STAGING_DIRS[@]}; st_idx++ )); do
      pelago_check_staging_zfs_tuning "${STAGING_DIRS[st_idx]}"
    done
  elif (( ${#POOL_STAGING_PATHS[@]} > 0 && POOL_STAGING_ACTIVE == 0 )); then
    echo "Staging    : skipped (pool staging defaults to REPLICATION<=1; set USE_POOL_STAGING=1 to opt in)"
  fi

  if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
    df -h "${VAULT_MOUNT}"
    local branches=""
    branches="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    echo "Active mergerfs branches: ${branches}"
  else
    echo "${VAULT_MOUNT} is NOT currently mounted."
  fi

  echo ""
  echo "=== Per-Drive Breakdown (${DISK_MOUNT_BASE}) ==="
  if (( ${#disk_dirs[@]} == 0 )); then
    echo "  (no disk mountpoints initialized yet — run 'sudo pelago setup ${VAULT_NAME}')"
  else
    local d dname br fstats fcnt fbytes avail d_df_l d_raw_free d_reap d_eff
    for d in "${disk_dirs[@]}"; do
      dname="$(basename "${d}")"
      if findmnt -rn "${d}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
        br="${d}/${BRANCH_SUBDIR}"
        fcnt=0
        fbytes=0
        if [[ -d "${br}" ]]; then
          fstats="$(pelago_branch_file_stats "${br}")"
          fcnt="${fstats%% *}"
          fbytes="${fstats##* }"
        fi
        avail="$(df -h "${d}" 2>/dev/null | awk 'NR==2 {print $4 " free / " $2 " total (" $5 " used)"}')"
        d_reap="${POOL_DISK_REAPABLE_BYTES[${dname}]:-0}"
        if (( REPLICATION >= 1 && d_reap > 0 )); then
          d_df_l="$(pelago_branch_or_disk_df_bytes "${d}" "${br}")"
          d_raw_free="${d_df_l##* }"
          d_eff=$(( d_raw_free + d_reap ))
          avail="${avail} | eff: $(pelago_format_human_bytes "${d_eff}") free (+$(pelago_format_human_bytes "${d_reap}") reapable)"
        fi
        printf "  %-8s: ONLINE  | %10s (%5d files) | %s\n" "${dname}" "$(pelago_format_human_bytes "${fbytes}")" "${fcnt}" "${avail}"
      else
        printf "  %-8s: OFFLINE (unmounted)\n" "${dname}"
      fi
    done
  fi

  if (( ${#MIGRATION_SOURCES[@]} > 0 )); then
    echo ""
    echo "=== Migration Sources ==="
    local src_spec src scnt
    for src_spec in "${MIGRATION_SOURCES[@]}"; do
      src="${src_spec%:*}"
      if [[ -d "${src}" ]]; then
        scnt="$(pelago_scan_units_in_root "${src}" | tr -cd '\0' | wc -c)"
        echo "  ${src}: ${scnt} eligible unit(s)"
      else
        echo "  ${src}: (not present)"
      fi
    done
  fi

  echo ""
  echo "=== Automatic Rebalancer ==="
  local unit_timer="pelago-reconcile@${VAULT_NAME}.timer"
  local unit_svc="pelago-reconcile@${VAULT_NAME}.service"
  local reb_timer reb_svc
  reb_timer="$(systemctl is-active "${unit_timer}" 2>/dev/null || true)"
  reb_svc="$(systemctl is-active "${unit_svc}" 2>/dev/null || true)"
  echo "  Timer (${unit_timer}): ${reb_timer:-inactive} | Service: ${reb_svc:-inactive} (threshold: ${REBALANCE_THRESHOLD_GIB} GiB)"

  local log_st_file="${STATE_DIR}/reconcile-log.state"
  if [[ -f "${log_st_file}" ]]; then
    local _ls_sig="" _ls_tag="" _ls_fts=0 _ls_sil=0 _ls_sup=0
    IFS=$'\t' read -r _ls_sig _ls_tag _ls_fts _ls_sil _ls_sup < "${log_st_file}" 2>/dev/null || true
    if (( ${_ls_sil:-0} == 1 )); then
      echo "  Log status : silenced (unchanged in ${_ls_tag:-UNCHANGED}; ${_ls_sup:-0} suppressed pass(es))"
    fi
  fi

  if (( ${#disk_dirs[@]} > 0 )); then
    local d orphan sz
    for d in "${disk_dirs[@]}"; do
      [[ -d "${d}/${BRANCH_SUBDIR}" ]] || continue
      while IFS= read -r -d '' orphan; do
        sz="$(du -sh "${orphan}" 2>/dev/null | awk '{print $1}')"
        echo "  Active transfer: ${orphan} (${sz:-0})"
      done < <(find "${d}/${BRANCH_SUBDIR}" -maxdepth 1 -name '.rebalance.*' -print0 2>/dev/null)
    done
  fi

  local reb_log="${STATE_DIR}/rebalance.log"
  if [[ "${reb_svc}" == "activating" || "${reb_svc}" == "active" ]] && [[ -f "${reb_log}" ]]; then
    tail -n 4 "${reb_log}" 2>/dev/null || true
  fi

  local session_name="pelago-migrate-${VAULT_NAME}"
  local screen_out=""
  if command -v screen >/dev/null 2>&1; then
    screen_out="$(screen -list 2>/dev/null || true)"
  fi
  if grep -Eq "\\.${session_name}[[:space:]]" <<< "${screen_out}"; then
    echo ""
    echo "=== Active Migration ==="
    echo "Screen session '${session_name}' is RUNNING. Recent log entries:"
    tail -n 8 "${STATE_DIR}/migration.log" 2>/dev/null || true
  fi
}

pelago_status_main() {
  pelago_init_paths
  local vault_arg=""
  local show_all=0

  while (( $# > 0 )); do
    case "$1" in
      --help|-h)
        echo "Usage: pelago status [<vault> | --all]"
        return 0
        ;;
      --all|-a)
        show_all=1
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
        echo "Unknown option for status: $1" >&2
        return 1
        ;;
      *)
        vault_arg="$1"
        ;;
    esac
    shift
  done

  if [[ -n "${vault_arg}" || -n "${PELAGO_CONF:-}" ]] && (( show_all == 0 )); then
    pelago_status_single "${vault_arg}"
    return $?
  fi

  local vaults=()
  mapfile -t vaults < <(pelago_list_vaults)
  if (( ${#vaults[@]} == 0 )); then
    echo "No Pelago vaults configured in ${PELAGO_CONF_DIR}."
    echo "Available presets: $(pelago_list_presets | tr '\n' ' ')"
    echo "Initialize a vault with: sudo pelago init <vault> --preset <preset>"
    return 0
  fi

  local idx
  for (( idx = 0; idx < ${#vaults[@]}; idx++ )); do
    if (( idx > 0 )); then
      echo -e "\n------------------------------------------------------------------"
    fi
    pelago_status_single "${vaults[idx]}"
  done
}

pelago_init_usage() {
  cat <<EOF
Usage: sudo pelago init <vault> [options]

Creates a multi-vault configuration file at /etc/pelago/vaults.d/<vault>.conf
from a workload preset.

Options:
  --preset <name>          Workload preset (default: general; see --list-presets)
  --pool <name>            Share backing drives from /etc/pelago/pools.d/<pool>.conf
  --mount <path>           Unified mergerfs mountpoint (default: /mnt/<vault>)
  --disks-base <path>      Per-disk mount base directory for auto-created pool
  --user <username>        Vault owner user (default: invoking user)
  --strategy <name>        Balancing strategy (equal-free, equal-used-pct, equal-used, pack)
  --colocate-depth <N>     Override default COLOCATE_DEPTH (0, 1, 2, 3, ...)
  --replication <N>        Per-vault unit replication count (default: 1, >= -1; -1 = reapable)
  --priority <N>           Pool rebalance priority (default: 50; higher wins pool conflicts)
  --rebalance-scope <mode> Strategy conflict scope (auto, pool, vault, yield; default: auto)
  --force                  Overwrite existing <vault>.conf if present
  --list-presets           List installed presets and exit
  --help, -h               Show this help text
EOF
}

pelago_init_main() {
  pelago_init_paths
  local vault_name=""
  local preset="general"
  local custom_pool=""
  local custom_mount=""
  local custom_disks_base=""
  local custom_user=""
  local custom_strategy=""
  local custom_depth=""
  local custom_replication=""
  local custom_priority=""
  local custom_scope=""
  local force=0

  while (( $# > 0 )); do
    case "$1" in
      --help|-h)
        pelago_init_usage
        return 0
        ;;
      --list-presets)
        pelago_list_presets
        return 0
        ;;
      -v|--vault)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a vault name." >&2
          return 1
        fi
        shift
        vault_name="$1"
        ;;
      --preset|-p)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a preset name." >&2
          return 1
        fi
        shift
        preset="$1"
        ;;
      --pool)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a pool name." >&2
          return 1
        fi
        shift
        custom_pool="$1"
        ;;
      --mount|-m)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a mount path." >&2
          return 1
        fi
        shift
        custom_mount="$1"
        ;;
      --disks-base)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a directory path." >&2
          return 1
        fi
        shift
        custom_disks_base="$1"
        ;;
      --user|-u)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a username." >&2
          return 1
        fi
        shift
        custom_user="$1"
        ;;
      --strategy|-s)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a strategy name." >&2
          return 1
        fi
        shift
        custom_strategy="$1"
        ;;
      --colocate-depth)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a depth integer." >&2
          return 1
        fi
        shift
        custom_depth="$1"
        ;;
      --replication)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires an integer >= -1." >&2
          return 1
        fi
        shift
        custom_replication="$1"
        ;;
      --priority)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a non-negative integer." >&2
          return 1
        fi
        shift
        custom_priority="$1"
        ;;
      --rebalance-scope)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a scope (auto, pool, vault, yield)." >&2
          return 1
        fi
        shift
        custom_scope="$1"
        ;;
      --force|-f)
        force=1
        ;;
      -*)
        echo "Unknown option for init: $1" >&2
        pelago_init_usage >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_name}" ]]; then
          vault_name="$1"
        else
          echo "Unexpected argument: $1" >&2
          pelago_init_usage >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  if [[ -z "${vault_name}" ]]; then
    pelago_init_usage >&2
    return 1
  fi

  if [[ ! "${vault_name}" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "ERROR: Invalid vault name '${vault_name}' (use letters, digits, '_' or '-')." >&2
    return 1
  fi

  if [[ -n "${custom_strategy}" ]]; then
    case "${custom_strategy}" in
      equal-free|equal-used-pct|equal-used|pack) ;;
      *)
        echo "ERROR: --strategy must be one of: equal-free, equal-used-pct, equal-used, pack (got '${custom_strategy}')." >&2
        return 1
        ;;
    esac
  fi

  if [[ -n "${custom_depth}" && ! "${custom_depth}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: --colocate-depth must be a non-negative integer (got '${custom_depth}')." >&2
    return 1
  fi

  if [[ -n "${custom_replication}" ]] && { [[ ! "${custom_replication}" =~ ^-?[0-9]+$ ]] || (( custom_replication < -1 )); }; then
    echo "ERROR: --replication must be an integer >= -1 (got '${custom_replication}')." >&2
    return 1
  fi

  if [[ -n "${custom_priority}" && ! "${custom_priority}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: --priority must be a non-negative integer (got '${custom_priority}')." >&2
    return 1
  fi

  if [[ -n "${custom_scope}" ]]; then
    case "${custom_scope}" in
      auto|pool|vault|yield) ;;
      *)
        echo "ERROR: --rebalance-scope must be one of: auto, pool, vault, yield (got '${custom_scope}')." >&2
        return 1
        ;;
    esac
  fi

  local preset_file="${PELAGO_SHARE_DIR}/presets/${preset}.conf"
  if [[ ! -f "${preset_file}" ]]; then
    echo "ERROR: Unknown preset '${preset}' (not found at ${preset_file})." >&2
    echo "Installed presets: $(pelago_list_presets | tr '\n' ' ')" >&2
    return 1
  fi

  local target_pool="${custom_pool:-${vault_name}}"
  if [[ ! "${target_pool}" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    echo "ERROR: Invalid pool name '${target_pool}' (use letters, digits, '_' or '-')." >&2
    return 1
  fi

  if [[ -n "${custom_pool}" && ! -f "${PELAGO_POOL_DIR}/${custom_pool}.conf" ]]; then
    echo "ERROR: Shared pool '${custom_pool}' not found at ${PELAGO_POOL_DIR}/${custom_pool}.conf." >&2
    echo "Guidance: Create it first with 'sudo pelago pool init ${custom_pool}'." >&2
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    if ! mkdir -p "${PELAGO_CONF_DIR}" "${PELAGO_POOL_DIR}" 2>/dev/null || [[ ! -w "${PELAGO_CONF_DIR}" ]]; then
      echo "ERROR: Cannot write to ${PELAGO_CONF_DIR}. Run with sudo:" >&2
      echo "  sudo pelago init ${vault_name} --preset ${preset}" >&2
      return 1
    fi
  fi

  local target_conf="${PELAGO_CONF_DIR}/${vault_name}.conf"
  if [[ -f "${target_conf}" && "${force}" -ne 1 ]]; then
    echo "ERROR: ${target_conf} already exists (pass --force to overwrite)." >&2
    return 1
  fi

  local v_user="${custom_user:-${SUDO_USER:-${USER:-root}}}"
  local v_group
  v_group="$(id -gn "${v_user}" 2>/dev/null || echo "${v_user}")"
  local v_mount="${custom_mount:-/mnt/${vault_name}}"
  local v_disks_base="${custom_disks_base:-/mnt/${target_pool}-disks}"

  local content
  content="$(<"${preset_file}")"
  content="${content//@VAULT_NAME@/${vault_name}}"
  content="${content//@VAULT_USER@/${v_user}}"
  content="${content//@VAULT_GROUP@/${v_group}}"
  content="${content//@VAULT_MOUNT@/${v_mount}}"
  content="${content//@DISK_MOUNT_BASE@/${v_disks_base}}"

  if [[ -n "${custom_strategy}" ]]; then
    if grep -Eq '^BALANCE_STRATEGY=' <<< "${content}"; then
      content="$(printf '%s\n' "${content}" | sed -E "s/^BALANCE_STRATEGY=.*/BALANCE_STRATEGY=\"${custom_strategy}\"/")"
    else
      content="${content}"$'\n'"BALANCE_STRATEGY=\"${custom_strategy}\""
    fi
  fi

  if [[ -n "${custom_depth}" ]]; then
    content="$(printf '%s\n' "${content}" | sed -E "s/^COLOCATE_DEPTH=.*/COLOCATE_DEPTH=${custom_depth}/")"
  fi

  if [[ -n "${custom_replication}" ]]; then
    if grep -Eq '^REPLICATION=' <<< "${content}"; then
      content="$(printf '%s\n' "${content}" | sed -E "s/^REPLICATION=.*/REPLICATION=${custom_replication}/")"
    else
      content="${content}"$'\n'"REPLICATION=${custom_replication}"
    fi
  fi

  if [[ -n "${custom_priority}" ]]; then
    if grep -Eq '^REBALANCE_PRIORITY=' <<< "${content}"; then
      content="$(printf '%s\n' "${content}" | sed -E "s/^REBALANCE_PRIORITY=.*/REBALANCE_PRIORITY=${custom_priority}/")"
    else
      content="${content}"$'\n'"REBALANCE_PRIORITY=${custom_priority}"
    fi
  fi

  if [[ -n "${custom_scope}" ]]; then
    if grep -Eq '^REBALANCE_SCOPE=' <<< "${content}"; then
      content="$(printf '%s\n' "${content}" | sed -E "s/^REBALANCE_SCOPE=.*/REBALANCE_SCOPE=\"${custom_scope}\"/")"
    else
      content="${content}"$'\n'"REBALANCE_SCOPE=\"${custom_scope}\""
    fi
  fi

  # Extract physical disk settings into pools.d/<target_pool>.conf if creating a dedicated pool
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    if [[ -z "${custom_pool}" && ( ! -f "${PELAGO_POOL_DIR}/${target_pool}.conf" || "${force}" -eq 1 ) ]]; then
      pelago_sim_log "Would create pool configuration: ${PELAGO_POOL_DIR}/${target_pool}.conf (DISK_MOUNT_BASE=${v_disks_base})"
    fi
    pelago_sim_log "Would create vault configuration: ${target_conf} (preset=${preset}, pool=${target_pool}, mount=${v_mount}, user=${v_user}:${v_group})"
    return 0
  fi

  if [[ -z "${custom_pool}" && ( ! -f "${PELAGO_POOL_DIR}/${target_pool}.conf" || "${force}" -eq 1 ) ]]; then
    local lbl_pref ext4_args_p
    lbl_pref="$(sed -n 's/^DISK_LABEL_PREFIX="\([^"]*\)"/\1/p' <<< "${content}" | head -n 1)"
    ext4_args_p="$(sed -n 's/^EXT4_MKFS_ARGS="\([^"]*\)"/\1/p' <<< "${content}" | head -n 1)"
    cat > "${PELAGO_POOL_DIR}/${target_pool}.conf" <<EOF
# ==============================================================================
# /etc/pelago/pools.d/${target_pool}.conf
# Pelago physical backing-drive pool configuration
# ==============================================================================

POOL_NAME="${target_pool}"
DISK_MOUNT_BASE="${v_disks_base}"
DISK_LABEL_PREFIX="${lbl_pref:-pelago-${target_pool}-}"
EXT4_MKFS_ARGS="${ext4_args_p:--m 0}"

# Target JBOD disks ("<slot_id>:<by-id_device_path>")
VAULT_DISKS=(
  # "01:/dev/disk/by-id/ata-..."
)
EOF
    chmod 0644 "${PELAGO_POOL_DIR}/${target_pool}.conf"
  fi

  # Strip physical pool keys from vault.conf and reference DISK_POOL instead
  content="$(printf '%s\n' "${content}" | awk '
    /^DISK_MOUNT_BASE=/ { next }
    /^DISK_LABEL_PREFIX=/ { next }
    /^EXT4_MKFS_ARGS=/ { next }
    /^VAULT_DISKS=\(/ { skip=1; next }
    skip && /^\)/ { skip=0; next }
    skip { next }
    { print }
  ')"

  if [[ -n "${custom_pool}" ]]; then
    content="$(printf '%s\n' "${content}" | sed -E "s/^BRANCH_SUBDIR=.*/BRANCH_SUBDIR=\"${vault_name}\"/")"
  fi
  content="${content}"$'\n'"DISK_POOL=\"${target_pool}\""

  printf '%s\n' "${content}" > "${target_conf}"
  chmod 0644 "${target_conf}"

  echo "Created vault configuration: ${target_conf} (preset: ${preset}, pool: ${target_pool})"
  echo "Next steps:"
  if [[ -z "${custom_pool}" ]]; then
    echo "  1. Edit ${PELAGO_POOL_DIR}/${target_pool}.conf and populate VAULT_DISKS=(\"01:/dev/disk/by-id/...\")"
    echo "  2. Run: sudo pelago setup ${vault_name}"
  else
    echo "  1. Ensure pool '${custom_pool}' drives are mounted (sudo pelago pool setup ${custom_pool})"
    echo "  2. Run: sudo pelago setup ${vault_name}"
  fi
}

pelago_parse_hotplug_args() {
  local action_name="$1"
  shift
  HOT_VAULT=""
  HOT_DISK=""

  local pos=()
  while (( $# > 0 )); do
    case "$1" in
      --help|-h)
        echo "Usage: sudo pelago ${action_name} [<vault>] <disk01|disk02|...>"
        return 2
        ;;
      -v|--vault)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a vault name." >&2
          return 1
        fi
        shift
        HOT_VAULT="$1"
        ;;
      -*)
        echo "Unknown option: $1" >&2
        return 1
        ;;
      *)
        pos+=("$1")
        ;;
    esac
    shift
  done

  if (( ${#pos[@]} == 2 )); then
    HOT_VAULT="${pos[0]}"
    HOT_DISK="${pos[1]}"
  elif (( ${#pos[@]} == 1 )); then
    HOT_DISK="${pos[0]}"
  else
    echo "Usage: sudo pelago ${action_name} [<vault>] <disk01|disk02|...>" >&2
    return 1
  fi

  if [[ "${HOT_DISK}" =~ ^[0-9]+$ ]]; then
    HOT_DISK="disk${HOT_DISK}"
  fi
  if [[ ! "${HOT_DISK}" =~ ^disk[a-zA-Z0-9_-]+$ ]]; then
    echo "ERROR: Invalid disk identifier '${HOT_DISK}' (expected e.g. disk01 or 01)." >&2
    return 1
  fi
  return 0
}

pelago_hot_remove_main() {
  local rc=0
  pelago_parse_hotplug_args "hot-remove" "$@" || rc=$?
  if (( rc == 2 )); then
    return 0
  fi
  if (( rc != 0 )); then
    return "${rc}"
  fi

  if [[ "${EUID}" -ne 0 && "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    echo "ERROR: Please run hot-remove with sudo:" >&2
    echo "  sudo pelago hot-remove ${HOT_VAULT:+${HOT_VAULT} }${HOT_DISK}" >&2
    return 1
  fi

  pelago_load_vault "${HOT_VAULT}" || return 1

  local mount_dir="${DISK_MOUNT_BASE}/${HOT_DISK}"
  local branch="${mount_dir}/${BRANCH_SUBDIR}"
  local current_branches=""
  current_branches="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
  if [[ ":${current_branches}:" == *":${branch}:"* ]]; then
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      pelago_sim_log "Would remove branch ${branch} live from ${VAULT_MOUNT}"
    else
      echo "Removing branch ${branch} live from ${VAULT_MOUNT}..."
      setfattr -n user.mergerfs.branches -v "-${branch}" "${VAULT_MOUNT}/.mergerfs"
    fi
  fi

  # Check whether any sibling vault still uses this physical mountpoint
  local still_in_use_by=()
  if [[ -n "${DISK_POOL:-}" ]]; then
    local sib sib_mount sib_branches
    while IFS= read -r sib; do
      [[ -n "${sib}" && "${sib}" != "${VAULT_NAME}" ]] || continue
      sib_mount="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${VAULT_MOUNT:-/mnt/$2}"' _ "${PELAGO_CONF_DIR}/${sib}.conf" "${sib}")"
      if findmnt -rn "${sib_mount}" >/dev/null 2>&1; then
        sib_branches="$(getfattr --only-values -n user.mergerfs.srcmounts "${sib_mount}/.mergerfs" 2>/dev/null || true)"
        if [[ ":${sib_branches}:" == *":${mount_dir}/"* ]]; then
          still_in_use_by+=("${sib}")
        fi
      fi
    done < <(pelago_vaults_in_pool "${DISK_POOL}")
  fi

  if (( ${#still_in_use_by[@]} > 0 )); then
    echo "Detached vault '${VAULT_NAME}' from ${HOT_DISK}."
    echo "Note: ${mount_dir} remains mounted because sibling vault(s) [${still_in_use_by[*]}] still use it."
    echo "To unmount and physically remove ${HOT_DISK} across all vaults, run:"
    echo "  sudo pelago pool hot-remove ${DISK_POOL} ${HOT_DISK}"
    return 0
  fi

  local escaped_unit
  escaped_unit="$(systemd-escape -p --suffix=mount "${mount_dir}")"
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would stop ${escaped_unit} / unmount ${mount_dir} and mark immutable if empty."
    return 0
  fi
  systemctl stop "${escaped_unit}" || umount -l "${mount_dir}"
  if ! findmnt -rn "${mount_dir}" >/dev/null 2>&1 && [[ -d "${mount_dir}" ]] && [[ -z "$(ls -A "${mount_dir}" 2>/dev/null || true)" ]]; then
    chattr +i "${mount_dir}" 2>/dev/null || true
  fi
  echo "Disk ${HOT_DISK} safely detached from '${VAULT_NAME}' and unmounted. Active branches:"
  getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs"
  echo ""
}

pelago_hot_add_main() {
  local rc=0
  pelago_parse_hotplug_args "hot-add" "$@" || rc=$?
  if (( rc == 2 )); then
    return 0
  fi
  if (( rc != 0 )); then
    return "${rc}"
  fi

  if [[ "${EUID}" -ne 0 && "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    echo "ERROR: Please run hot-add with sudo:" >&2
    echo "  sudo pelago hot-add ${HOT_VAULT:+${HOT_VAULT} }${HOT_DISK}" >&2
    return 1
  fi

  pelago_load_vault "${HOT_VAULT}" || return 1

  local mount_dir="${DISK_MOUNT_BASE}/${HOT_DISK}"
  local branch="${mount_dir}/${BRANCH_SUBDIR}"
  local escaped_unit
  escaped_unit="$(systemd-escape -p --suffix=mount "${mount_dir}")"
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would start ${escaped_unit} (mount ${mount_dir}), ensure ${branch} (${VAULT_USER}:${VAULT_GROUP}), attach +>${branch} to ${VAULT_MOUNT}, and sync spanning dirs."
    return 0
  fi
  systemctl start "${escaped_unit}"
  if ! findmnt -rn "${mount_dir}" >/dev/null 2>&1; then
    echo "ERROR: ${mount_dir} failed to mount; refusing to attach unmounted directory to ${VAULT_MOUNT}." >&2
    return 1
  fi
  mkdir -p "${branch}"
  chown "${VAULT_USER}:${VAULT_GROUP}" "${mount_dir}" "${branch}"
  chmod 0775 "${branch}"

  local current_branches=""
  current_branches="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
  if [[ ":${current_branches}:" != *":${branch}:"* ]]; then
    echo "Adding branch ${branch} live to ${VAULT_MOUNT}..."
    setfattr -n user.mergerfs.branches -v "+>${branch}" "${VAULT_MOUNT}/.mergerfs"
  else
    echo "Branch ${branch} is already attached to ${VAULT_MOUNT}."
  fi

  if pelago_scan_rw_branches; then
    pelago_sync_spanning_dirs
  fi

  echo "Disk ${HOT_DISK} online in '${VAULT_NAME}'! Active branches:"
  getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs"
  echo ""
}

pelago_pool_usage() {
  cat <<EOF
Usage: pelago pool <subcommand> [args]

Manage shared physical backing-drive pools (/etc/pelago/pools.d/<pool>.conf):
  status [<pool> | --all]           Show physical drives, mounts, and attached vaults
  init <pool> [options]             Create /etc/pelago/pools.d/<pool>.conf
  setup <pool>                      Format & mount pool drives (root:root 0755)
  hot-add <pool> <diskXX>           Mount diskXX and attach branches to all vaults in <pool>
  hot-remove <pool> <diskXX>        Detach diskXX from all vaults in <pool> and unmount
  cordon <pool> <diskXX>            Mark diskXX =NC (no new writes; excluded from replicas)
  uncordon <pool> <diskXX>          Restore diskXX to =RW (prunes excess replicas)
  drain <pool> <diskXX>             Mark diskXX =RO and evacuate REPLICATION>=1 vaults
  remove-disk <pool> <diskXX> [--skip-drain]
                                    Non-blocking drain, unmount, and permanent pool removal
  stage-add <pool> <path> [--ttl <dur>] [--min-free <size>] [--high-water <pct>] [--low-water <pct>] [--backfill-age <dur>] [--backfill-max-pct <pct>]
                                    Attach or update a fast pool-wide staging path (REPLICATION<=1 default)
  stage-remove <pool> <path> [--skip-flush]
                                    Flush and detach a pool-wide staging path
  mirror-add <pool> <path> [options]
                                    Attach a pool-wide outbound mirror (REPLICATION>=1 default)
  mirror-remove <pool> <path>       Detach a pool-wide outbound mirror without modifying its files
  import <vault> [<pool>]           Migrate standalone <vault>.conf to use DISK_POOL
EOF
}

pelago_pool_status_single() {
  local pname="$1"
  pelago_load_pool "${pname}" || return 1
  local vaults=()
  mapfile -t vaults < <(pelago_vaults_in_pool "${POOL_NAME}")

  echo "=== Pelago Pool: ${POOL_NAME} (${DISK_MOUNT_BASE}) ==="
  echo "Config     : ${POOL_CONF_FILE}"
  echo "Label Pref : ${DISK_LABEL_PREFIX}"
  echo "Vaults     : ${vaults[*]:-(none)}"
  pelago_calc_pool_reapable "${POOL_NAME}"
  if (( POOL_REAPABLE_TOTAL_BYTES > 0 && ${#VAULT_DISKS[@]} > 0 )); then
    local pool_raw_free_b=0 _pe _pslot _pmdir _pdf
    for _pe in "${VAULT_DISKS[@]}"; do
      _pslot="${_pe%%:*}"
      _pmdir="${DISK_MOUNT_BASE}/disk${_pslot}"
      if findmnt -rn "${_pmdir}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
        _pdf="$(pelago_branch_or_disk_df_bytes "${_pmdir}")"
        pool_raw_free_b=$(( pool_raw_free_b + ${_pdf##* } ))
      fi
    done
    local pool_eff_free_b=$(( pool_raw_free_b + POOL_REAPABLE_TOTAL_BYTES ))
    echo "Eff. Free  : $(pelago_format_human_bytes "${pool_eff_free_b}") ($(pelago_format_human_bytes "${pool_raw_free_b}") raw free + $(pelago_format_human_bytes "${POOL_REAPABLE_TOTAL_BYTES}") reapable across ${POOL_REAPABLE_TOTAL_FILES} files in ${POOL_REAPABLE_VAULTS[*]})"
  fi
  if (( ${#POOL_STAGING_PATHS[@]} > 0 )); then
    local ps_i ps_e ps_tags ps_df ps_t ps_f
    for (( ps_i = 0; ps_i < ${#POOL_STAGING_PATHS[@]}; ps_i++ )); do
      ps_e="${POOL_STAGING_PATHS[ps_i]}"
      pelago_split_stage_entry "${ps_e}" || continue
      ps_tags="ttl=${PELAGO_STAGE_TTL_RAW}"
      [[ -n "${PELAGO_STAGE_MINFREE_RAW}" ]] && ps_tags+=", minfree=${PELAGO_STAGE_MINFREE_RAW}"
      [[ -n "${PELAGO_STAGE_HIGH_WATER_PCT}" ]] && ps_tags+=", hw=${PELAGO_STAGE_HIGH_WATER_PCT}%"
      [[ -n "${PELAGO_STAGE_LOW_WATER_PCT}" ]] && ps_tags+=", lw=${PELAGO_STAGE_LOW_WATER_PCT}%"
      [[ -n "${PELAGO_STAGE_BACKFILL_RAW}" ]] && ps_tags+=", backfill=${PELAGO_STAGE_BACKFILL_RAW}"
      [[ -n "${PELAGO_STAGE_BACKFILL_PCT}" ]] && ps_tags+=", backfillpct=${PELAGO_STAGE_BACKFILL_PCT}%"
      if [[ -d "${PELAGO_STAGE_PATH}" ]]; then
        ps_df="$(pelago_staging_df_bytes "${PELAGO_STAGE_PATH}" "${PELAGO_STAGE_PATH}")"
        ps_t="${ps_df%% *}"
        ps_f="${ps_df##* }"
        (( ps_t > 0 )) && ps_tags+=", $(pelago_format_human_bytes "${ps_f}") free / $(pelago_format_human_bytes "${ps_t}") total"
      fi
      if (( ps_i == 0 )); then
        echo "Staging    : ${PELAGO_STAGE_PATH} [${ps_tags}]"
      else
        echo "             ${PELAGO_STAGE_PATH} [${ps_tags}]"
      fi
      pelago_check_staging_zfs_tuning "${PELAGO_STAGE_PATH}"
    done
  fi
  if (( ${#POOL_MIRROR_PATHS[@]} > 0 )); then
    local pm_i pm_e pm_st pm_tags pm_df pm_t pm_f
    for (( pm_i = 0; pm_i < ${#POOL_MIRROR_PATHS[@]}; pm_i++ )); do
      pm_e="${POOL_MIRROR_PATHS[pm_i]}"
      pelago_split_mirror_entry "${pm_e}" || continue
      pm_st="$(pelago_verify_mirror_target "${PELAGO_MIRROR_PATH}" "${PELAGO_MIRROR_PATH}" "${PELAGO_MIRROR_ID}" "${PELAGO_MIRROR_REQ_MOUNT}")"
      pm_tags="mode=${PELAGO_MIRROR_MODE}"
      (( PELAGO_MIRROR_TRANSIENT == 1 )) && pm_tags+=", transient"
      if [[ "${pm_st}" == "ONLINE" ]]; then
        pm_df="$(pelago_branch_or_disk_df_bytes "${PELAGO_MIRROR_PATH}")"
        pm_t="${pm_df%% *}"
        pm_f="${pm_df##* }"
        pm_tags+=", $(pelago_format_human_bytes "${pm_f}") free / $(pelago_format_human_bytes "${pm_t}") total"
      fi
      if (( pm_i == 0 )); then
        echo "Mirrors    : ${PELAGO_MIRROR_PATH} [${pm_st}, ${pm_tags}]"
      else
        echo "             ${PELAGO_MIRROR_PATH} [${pm_st}, ${pm_tags}]"
      fi
    done
  fi
  pelago_print_pool_reap_warnings "${POOL_NAME}"
  if (( ${#VAULT_DISKS[@]} == 0 )); then
    echo "Disks      : (none configured)"
    return 0
  fi
  local entry slot dpath mdir st avail tag s d_reap d_df_l d_raw_free d_eff
  for entry in "${VAULT_DISKS[@]}"; do
    slot="${entry%%:*}"
    dpath="${entry#*:}"
    mdir="${DISK_MOUNT_BASE}/disk${slot}"
    tag="ONLINE  "
    for s in "${CORDONED_DISKS[@]}"; do
      [[ "${s}" == "${slot}" ]] && tag="CORDONED (=NC)"
    done
    for s in "${DRAINED_DISKS[@]}"; do
      [[ "${s}" == "${slot}" ]] && tag="DRAINING (=RO)"
    done
    for s in "${REMOVING_DISKS[@]}"; do
      [[ "${s}" == "${slot}" ]] && tag="REMOVING (=RO)"
    done
    if findmnt -rn "${mdir}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
      avail="$(df -h "${mdir}" 2>/dev/null | awk 'NR==2 {print $4 " free / " $2 " total (" $5 " used)"}')"
      d_reap="${POOL_DISK_REAPABLE_BYTES[disk${slot}]:-0}"
      if (( d_reap > 0 )); then
        d_df_l="$(pelago_branch_or_disk_df_bytes "${mdir}")"
        d_raw_free="${d_df_l##* }"
        d_eff=$(( d_raw_free + d_reap ))
        avail="${avail} | eff: $(pelago_format_human_bytes "${d_eff}") free (+$(pelago_format_human_bytes "${d_reap}") reapable)"
      fi
      st="${tag} | ${avail}"
    else
      st="OFFLINE (unmounted)"
    fi
    printf "  disk%-4s : %s (%s)\n" "${slot}" "${st}" "$(basename "${dpath}")"
  done
}

pelago_pool_import_vault() {
  local vname="${1:-}"
  local target_pool="${2:-}"
  local quiet="${3:-0}"
  [[ -n "${vname}" ]] || { echo "Usage: sudo pelago pool import <vault> [<pool>]" >&2; return 1; }

  pelago_init_paths
  local vconf="${PELAGO_CONF_DIR}/${vname}.conf"
  [[ -f "${vconf}" ]] || { echo "ERROR: Vault config not found: ${vconf}" >&2; return 1; }

  local existing_pool
  existing_pool="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${DISK_POOL:-}"' _ "${vconf}")"
  if [[ -n "${existing_pool}" ]]; then
    (( quiet == 1 )) || echo "Vault '${vname}' already uses DISK_POOL='${existing_pool}'."
    return 0
  fi

  target_pool="${target_pool:-${vname}}"
  local pconf="${PELAGO_POOL_DIR}/${target_pool}.conf"
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would migrate '${vname}' -> ${pconf} + ${vconf} (DISK_POOL=\"${target_pool}\")."
    return 0
  fi
  mkdir -p "${PELAGO_POOL_DIR}"

  local p_base p_lbl p_mkfs p_disks_block
  p_base="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${DISK_MOUNT_BASE:-/mnt/$2-disks}"' _ "${vconf}" "${target_pool}")"
  p_lbl="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${DISK_LABEL_PREFIX:-pelago-$2-}"' _ "${vconf}" "${target_pool}")"
  p_mkfs="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${EXT4_MKFS_ARGS:--m 0}"' _ "${vconf}")"
  p_disks_block="$(bash -c '
    source "$1" 2>/dev/null
    for e in "${VAULT_DISKS[@]}"; do
      printf "  \"%s\"\n" "$e"
    done
  ' _ "${vconf}")"

  if [[ ! -f "${pconf}" ]]; then
    cat > "${pconf}" <<EOF
# ==============================================================================
# /etc/pelago/pools.d/${target_pool}.conf
# Pelago physical backing-drive pool configuration (migrated from ${vname})
# ==============================================================================

POOL_NAME="${target_pool}"
DISK_MOUNT_BASE="${p_base}"
DISK_LABEL_PREFIX="${p_lbl}"
EXT4_MKFS_ARGS="${p_mkfs}"

# Target JBOD disks ("<slot_id>:<by-id_device_path>")
VAULT_DISKS=(
${p_disks_block}
)
EOF
    chmod 0644 "${pconf}"
  fi

  local tmp_vconf="${vconf}.migrating.$$"
  awk '
    /^DISK_MOUNT_BASE=/ { next }
    /^DISK_LABEL_PREFIX=/ { next }
    /^EXT4_MKFS_ARGS=/ { next }
    /^# Target JBOD disks/ { next }
    /^# Add future drives/ { next }
    /^VAULT_DISKS=\(/ { skip=1; next }
    skip && /^\)/ { skip=0; next }
    skip { next }
    { print }
  ' "${vconf}" > "${tmp_vconf}"
  printf '\n# Shared physical backing-drive pool\nDISK_POOL="%s"\n' "${target_pool}" >> "${tmp_vconf}"
  chmod 0644 "${tmp_vconf}"
  mv -f "${tmp_vconf}" "${vconf}"

  (( quiet == 1 )) || echo "Migrated '${vname}' -> ${pconf} + ${vconf} (DISK_POOL=\"${target_pool}\")."
}

pelago_pool_main() {
  pelago_init_paths
  local sub="${1:-status}"
  if (( $# > 0 )); then shift; fi

  case "${sub}" in
    --help|-h|help)
      pelago_pool_usage
      return 0
      ;;
    status)
      if (( $# > 0 )) && [[ "$1" != "--all" && "$1" != "-a" ]]; then
        pelago_pool_status_single "$1"
        return $?
      fi
      local pools=() i
      mapfile -t pools < <(pelago_list_pools)
      if (( ${#pools[@]} == 0 )); then
        echo "No Pelago pools configured in ${PELAGO_POOL_DIR}."
        return 0
      fi
      for (( i = 0; i < ${#pools[@]}; i++ )); do
        (( i > 0 )) && echo ""
        pelago_pool_status_single "${pools[i]}"
      done
      ;;
    init)
      local pname="" dbase="" lpref="" eargs="-m 0" force=0
      while (( $# > 0 )); do
        case "$1" in
          --disks-base) shift; dbase="${1:-}" ;;
          --label-prefix) shift; lpref="${1:-}" ;;
          --ext4-args) shift; eargs="${1:-}" ;;
          --force|-f) force=1 ;;
          -*) echo "Unknown option: $1" >&2; return 1 ;;
          *) pname="$1" ;;
        esac
        shift
      done
      [[ -n "${pname}" ]] || { pelago_pool_usage >&2; return 1; }
      [[ "${pname}" =~ ^[a-zA-Z0-9_-]+$ ]] || { echo "ERROR: Invalid pool name '${pname}'." >&2; return 1; }
      local pconf="${PELAGO_POOL_DIR}/${pname}.conf"
      if [[ -f "${pconf}" && "${force}" -ne 1 ]]; then
        echo "ERROR: ${pconf} already exists (pass --force to overwrite)." >&2
        return 1
      fi
      dbase="${dbase:-/mnt/${pname}-disks}"
      lpref="${lpref:-pelago-${pname}-}"
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        pelago_sim_log "Would create pool configuration: ${pconf} (DISK_MOUNT_BASE=${dbase}, DISK_LABEL_PREFIX=${lpref}, EXT4_MKFS_ARGS=\"${eargs}\")"
        return 0
      fi
      mkdir -p "${PELAGO_POOL_DIR}" 2>/dev/null || { echo "ERROR: Cannot write to ${PELAGO_POOL_DIR}; run with sudo." >&2; return 1; }
      cat > "${pconf}" <<EOF
# ==============================================================================
# /etc/pelago/pools.d/${pname}.conf
# Pelago physical backing-drive pool configuration
# ==============================================================================

POOL_NAME="${pname}"
DISK_MOUNT_BASE="${dbase}"
DISK_LABEL_PREFIX="${lpref}"
EXT4_MKFS_ARGS="${eargs}"

# Target JBOD disks ("<slot_id>:<by-id_device_path>")
VAULT_DISKS=(
  # "01:/dev/disk/by-id/ata-..."
)
EOF
      chmod 0644 "${pconf}"
      echo "Created pool configuration: ${pconf}"
      echo "Next: add VAULT_DISKS to ${pconf}, run 'sudo pelago pool setup ${pname}', then 'sudo pelago init <vault> --pool ${pname}'."
      ;;
    setup)
      # shellcheck source=./setup.sh
      source "${PELAGO_LIB_DIR}/setup.sh"
      pelago_pool_setup_main "$@"
      ;;
    hot-add)
      [[ "${EUID}" -eq 0 || "${PELAGO_SIMULATE:-0}" == "1" ]] || { echo "ERROR: Run with sudo." >&2; return 1; }
      local pname="${1:-}" disk="${2:-}"
      [[ -n "${pname}" && -n "${disk}" ]] || { echo "Usage: sudo pelago pool hot-add <pool> <diskXX>" >&2; return 1; }
      [[ "${disk}" =~ ^[0-9]+$ ]] && disk="disk${disk}"
      pelago_load_pool "${pname}" || return 1
      local mount_dir="${DISK_MOUNT_BASE}/${disk}"
      local unit
      unit="$(systemd-escape -p --suffix=mount "${mount_dir}")"
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        pelago_sim_log "Would start ${unit} (mount ${mount_dir})"
      else
        systemctl start "${unit}"
        findmnt -rn "${mount_dir}" >/dev/null 2>&1 || { echo "ERROR: ${mount_dir} failed to mount." >&2; return 1; }
        chown root:root "${mount_dir}"
        chmod 0755 "${mount_dir}"
      fi
      local v
      while IFS= read -r v; do
        [[ -n "${v}" ]] || continue
        pelago_hot_add_main "${v}" "${disk}"
      done < <(pelago_vaults_in_pool "${POOL_NAME}")
      ;;
    hot-remove)
      [[ "${EUID}" -eq 0 || "${PELAGO_SIMULATE:-0}" == "1" ]] || { echo "ERROR: Run with sudo." >&2; return 1; }
      local pname="${1:-}" disk="${2:-}"
      [[ -n "${pname}" && -n "${disk}" ]] || { echo "Usage: sudo pelago pool hot-remove <pool> <diskXX>" >&2; return 1; }
      [[ "${disk}" =~ ^[0-9]+$ ]] && disk="disk${disk}"
      pelago_load_pool "${pname}" || return 1
      local mount_dir="${DISK_MOUNT_BASE}/${disk}"
      local v
      while IFS= read -r v; do
        [[ -n "${v}" ]] || continue
        pelago_load_vault "${v}" || continue
        local branch="${mount_dir}/${BRANCH_SUBDIR}"
        local cur
        cur="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
        if [[ ":${cur}:" == *":${branch}:"* ]]; then
          if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
            pelago_sim_log "Would detach ${branch} from vault '${v}' (${VAULT_MOUNT})"
          else
            echo "Detaching ${branch} from vault '${v}' (${VAULT_MOUNT})..."
            setfattr -n user.mergerfs.branches -v "-${branch}" "${VAULT_MOUNT}/.mergerfs"
          fi
        fi
      done < <(pelago_vaults_in_pool "${POOL_NAME}")
      local unit
      unit="$(systemd-escape -p --suffix=mount "${mount_dir}")"
      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        pelago_sim_log "Would stop ${unit} / unmount ${mount_dir} and mark immutable if empty."
      else
        systemctl stop "${unit}" || umount -l "${mount_dir}"
        if ! findmnt -rn "${mount_dir}" >/dev/null 2>&1 && [[ -d "${mount_dir}" ]] && [[ -z "$(ls -A "${mount_dir}" 2>/dev/null || true)" ]]; then
          chattr +i "${mount_dir}" 2>/dev/null || true
        fi
        echo "Pool '${POOL_NAME}' disk ${disk} detached from all vaults and unmounted."
      fi
      ;;
    import)
      local quiet=0 vname="" pname=""
      while (( $# > 0 )); do
        case "$1" in
          --quiet|-q) quiet=1 ;;
          -*) echo "Unknown option: $1" >&2; return 1 ;;
          *) if [[ -z "${vname}" ]]; then vname="$1"; else pname="$1"; fi ;;
        esac
        shift
      done
      pelago_pool_import_vault "${vname}" "${pname}" "${quiet}"
      ;;
    cordon|uncordon|drain)
      local pname="${1:-}" disk="${2:-}"
      [[ -n "${pname}" && -n "${disk}" ]] || { echo "Usage: sudo pelago pool ${sub} <pool> <diskXX>" >&2; return 1; }
      _pelago_pool_set_disk_state "${pname}" "${disk}" "${sub}"
      ;;
    remove-disk)
      local pname="" disk="" skip_drain=0
      while (( $# > 0 )); do
        case "$1" in
          --skip-drain) skip_drain=1 ;;
          -*) echo "Unknown option for remove-disk: $1" >&2; return 1 ;;
          *) if [[ -z "${pname}" ]]; then pname="$1"; elif [[ -z "${disk}" ]]; then disk="$1"; else echo "Unexpected arg: $1" >&2; return 1; fi ;;
        esac
        shift
      done
      [[ -n "${pname}" && -n "${disk}" ]] || { echo "Usage: sudo pelago pool remove-disk <pool> <diskXX> [--skip-drain]" >&2; return 1; }
      if (( skip_drain == 1 )); then
        pelago_pool_finalize_remove "${pname}" "${disk}"
      else
        _pelago_pool_set_disk_state "${pname}" "${disk}" "remove-queue"
      fi
      ;;
    stage-add)
      pelago_pool_stage_add_main "$@"
      ;;
    stage-remove)
      pelago_pool_stage_remove_main "$@"
      ;;
    mirror-add)
      pelago_pool_mirror_add_main "$@"
      ;;
    mirror-remove)
      pelago_pool_mirror_remove_main "$@"
      ;;
    *)
      echo "ERROR: Unknown pool subcommand '${sub}'." >&2
      pelago_pool_usage >&2
      return 1
      ;;
  esac
}

# Rewrite CORDONED_DISKS / DRAINED_DISKS / REMOVING_DISKS (and optionally VAULT_DISKS) in ${POOL_CONF_FILE}.
_pelago_pool_rewrite_conf_arrays() {
  local remove_slot="${1:-}"
  local tmp_pconf
  tmp_pconf="$(mktemp)"
  awk -v rm_slot="${remove_slot}" '
    /^CORDONED_DISKS=\(/ || /^DRAINED_DISKS=\(/ || /^REMOVING_DISKS=\(/ { in_state=1; next }
    in_state { if (/\)/) in_state=0; next }
    rm_slot != "" && $0 ~ "^[[:space:]]*\"" rm_slot ":" { next }
    { print }
  ' "${POOL_CONF_FILE}" > "${tmp_pconf}"

  local arr_name item
  for arr_name in CORDONED_DISKS DRAINED_DISKS REMOVING_DISKS; do
    eval "local sz=\${#${arr_name}[@]}"
    if (( sz > 0 )); then
      {
        echo "${arr_name}=("
        eval "for item in \"\${${arr_name}[@]}\"; do printf '  \"%s\"\n' \"\${item}\"; done"
        echo ")"
      } >> "${tmp_pconf}"
    fi
  done
  cat "${tmp_pconf}" > "${POOL_CONF_FILE}"
  rm -f "${tmp_pconf}"
}

_pelago_array_without() {
  local needle="$1"
  shift
  local x
  for x in "$@"; do
    [[ "${x}" == "${needle}" ]] || printf '%s\n' "${x}"
  done
}

# Apply cordon (=NC), uncordon (=RW), drain (=RO), or remove-queue (=RO + REMOVING_DISKS) to a pool disk.
_pelago_simulate_vault_reconcile() {
  local vname="$1" ov_slot="${2:-}" ov_mode="${3:-}" add_ro="${4:-}" rem_ro="${5:-}" add_mirror="${6:-}" rem_mirror="${7:-}" add_stage="${8:-}" rem_stage="${9:-}" add_mirror_scope="${10:-vault}"
  pelago_load_vault "${vname}" || return 1

  local parts=() e s st m br
  if [[ -n "${add_stage}" ]]; then
    parts+=("${add_stage%%:*}=RW")
  fi
  for e in "${STAGING_DIRS[@]}"; do
    [[ -n "${rem_stage}" && ( "${e}" == "${rem_stage}" || "${e}" == "${rem_stage}/${BRANCH_SUBDIR}" ) ]] && continue
    parts+=("${e}=RW")
  done
  for e in "${VAULT_DISKS[@]}"; do
    s="${e%%:*}"
    br="${DISK_MOUNT_BASE}/disk${s}/${BRANCH_SUBDIR}"
    if [[ -n "${ov_slot}" && "${s}" == "${ov_slot}" ]]; then
      m="${ov_mode}"
    else
      st="$(pelago_disk_slot_state "${s}")"
      case "${st}" in
        drained) m="RO" ;;
        cordoned) m="NC" ;;
        *) m="RW" ;;
      esac
    fi
    parts+=("${br}=${m}")
  done
  for e in "${EXTRA_RO_BRANCHES[@]}"; do
    [[ -n "${rem_ro}" && "${e}" == "${rem_ro}" ]] && continue
    parts+=("${e}=RO")
  done
  if [[ -n "${add_ro}" ]]; then
    parts+=("${add_ro}=RO")
  fi

  local _old_ifs="${IFS}"
  IFS=':'
  local proj_branches="${parts[*]}"
  IFS="${_old_ifs}"
  local sim_drained="" sim_uncordon=""
  if [[ -n "${ov_slot}" && "${ov_mode}" == "RO" ]]; then
    sim_drained="${ov_slot}"
  elif [[ -n "${ov_slot}" && "${ov_mode}" == "RW" ]]; then
    sim_uncordon="${ov_slot}"
  fi

  (
    export PELAGO_TEST_MODE=1
    export PELAGO_TEST_BRANCHES="${proj_branches}"
    export PELAGO_SIM_DRAINED_SLOT="${sim_drained}"
    export PELAGO_SIM_UNCORDON_SLOT="${sim_uncordon}"
    export PELAGO_SIM_ADD_MIRROR="${add_mirror}"
    export PELAGO_SIM_ADD_MIRROR_SCOPE="${add_mirror_scope}"
    export PELAGO_SIM_REM_MIRROR="${rem_mirror}"
    export PELAGO_SIM_ADD_STAGE="${add_stage}"
    export PELAGO_SIM_REM_STAGE="${rem_stage}"
    # shellcheck source=./rebalance.sh
    source "${PELAGO_LIB_DIR}/rebalance.sh"
    pelago_rebalance_main "${VAULT_NAME}" --once
  )
}

_pelago_pool_set_disk_state() {
  local pname="$1" disk="$2" action="$3"
  [[ "${disk}" =~ ^[0-9]+$ ]] && disk="disk${disk}"
  local slot="${disk#disk}"
  pelago_load_pool "${pname}" || return 1
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${POOL_CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${POOL_CONF_FILE}." >&2
    return 1
  fi

  local found_slot=0 entry
  for entry in "${VAULT_DISKS[@]}"; do
    if [[ "${entry%%:*}" == "${slot}" ]]; then
      found_slot=1
      break
    fi
  done
  if (( found_slot == 0 )); then
    echo "ERROR: Disk slot '${slot}' not found in ${POOL_CONF_FILE}." >&2
    return 1
  fi

  mapfile -t CORDONED_DISKS < <(_pelago_array_without "${slot}" "${CORDONED_DISKS[@]}")
  mapfile -t DRAINED_DISKS < <(_pelago_array_without "${slot}" "${DRAINED_DISKS[@]}")
  mapfile -t REMOVING_DISKS < <(_pelago_array_without "${slot}" "${REMOVING_DISKS[@]}")

  local target_mode="RW"
  case "${action}" in
    cordon)
      CORDONED_DISKS+=("${slot}")
      target_mode="NC"
      ;;
    drain)
      DRAINED_DISKS+=("${slot}")
      target_mode="RO"
      ;;
    remove-queue)
      DRAINED_DISKS+=("${slot}")
      REMOVING_DISKS+=("${slot}")
      target_mode="RO"
      ;;
    uncordon)
      target_mode="RW"
      ;;
  esac

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would update ${POOL_CONF_FILE}: ${disk} -> ${action} (branch mode =${target_mode})"
    local v has_repl_data=0
    while IFS= read -r v; do
      [[ -n "${v}" ]] || continue
      pelago_load_vault "${v}" || continue
      local branch="${DISK_MOUNT_BASE}/disk${slot}/${BRANCH_SUBDIR}"
      pelago_sim_log "Would update vault '${v}' (${VAULT_MOUNT}): ${branch}=${target_mode}"
      if [[ "${action}" == "remove-queue" ]] && (( REPLICATION >= 1 )) && [[ -d "${branch}" ]] && [[ -n "$(find "${branch}" -mindepth 1 \( -type f -o -type l \) -print -quit 2>/dev/null || true)" ]]; then
        has_repl_data=1
      fi
      _pelago_simulate_vault_reconcile "${v}" "${slot}" "${target_mode}" "" ""
    done < <(pelago_vaults_in_pool "${POOL_NAME}")
    if [[ "${action}" == "remove-queue" ]]; then
      if (( has_repl_data == 0 )); then
        pelago_sim_log "No REPLICATION>=1 units on ${disk}; would finalize removal immediately:"
        pelago_pool_finalize_remove "${pname}" "${disk}"
      else
        pelago_sim_log "Would queue ${disk} for non-blocking drain across pool vaults, then finalize removal."
      fi
    fi
    return 0
  fi

  _pelago_pool_rewrite_conf_arrays ""

  local v first_drain_vault=""
  while IFS= read -r v; do
    [[ -n "${v}" ]] || continue
    pelago_load_vault "${v}" || continue
    local branch="${DISK_MOUNT_BASE}/disk${slot}/${BRANCH_SUBDIR}"
    local vault_unit
    vault_unit="$(systemd-escape -p --suffix=mount "${VAULT_MOUNT}" 2>/dev/null || true)"
    if [[ -n "${vault_unit}" && -f "/etc/systemd/system/${vault_unit}" && -d "${PELAGO_SHARE_DIR}/systemd" ]]; then
      local disk_units=() e s
      for e in "${VAULT_DISKS[@]}"; do
        s="${e%%:*}"
        disk_units+=("$(systemd-escape -p --suffix=mount "${DISK_MOUNT_BASE}/disk${s}")")
      done
      pelago_render_vault_mount "${PELAGO_SHARE_DIR}/systemd" "${vault_unit}" "${disk_units[*]}"
    fi
    if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
      local cur
      cur="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
      if [[ ":${cur}:" == *":${branch}:"* || ":${cur}:" == *":${branch}="* ]]; then
        setfattr -n user.mergerfs.branches -v "-${branch}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
      fi
      setfattr -n user.mergerfs.branches -v "+>${branch}=${target_mode}" "${VAULT_MOUNT}/.mergerfs"
    fi
    if [[ "${action}" == "remove-queue" ]]; then
      if (( REPLICATION >= 1 )) && [[ -d "${branch}" ]] && [[ -n "$(find "${branch}" -mindepth 1 \( -type f -o -type l \) -print -quit 2>/dev/null || true)" ]]; then
        [[ -z "${first_drain_vault}" ]] && first_drain_vault="${v}"
      fi
    else
      if [[ "${action}" == "drain" && "${REPLICATION}" -ge 1 ]] || [[ "${action}" != "drain" && "${REPLICATION}" -gt 1 ]]; then
        pelago_systemctl start --no-block "pelago-reconcile@${v}.service" || true
      fi
    fi
  done < <(pelago_vaults_in_pool "${POOL_NAME}")

  pelago_systemctl daemon-reload || true

  if [[ "${action}" == "remove-queue" ]]; then
    if [[ -z "${first_drain_vault}" ]]; then
      echo "No REPLICATION>=1 units remain on ${disk}; finalizing removal immediately."
      pelago_pool_finalize_remove "${pname}" "${disk}"
    else
      pelago_systemctl start --no-block "pelago-reconcile@${first_drain_vault}.service" || true
      echo "Queued ${disk} in pool '${POOL_NAME}' for non-blocking drain + removal (starting with vault '${first_drain_vault}')."
      echo "Monitor progress with: pelago pool status ${POOL_NAME}"
    fi
  else
    echo "Pool '${POOL_NAME}' ${disk} set to ${action} (branch mode =${target_mode})."
  fi
}

# Permanently detach, unmount, and remove a disk from VAULT_DISKS and systemd mount units.
pelago_pool_finalize_remove() {
  local pname="$1" disk="$2"
  [[ "${disk}" =~ ^[0-9]+$ ]] && disk="disk${disk}"
  local slot="${disk#disk}"
  pelago_load_pool "${pname}" || return 1
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${POOL_CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${POOL_CONF_FILE}." >&2
    return 1
  fi

  local mount_dir="${DISK_MOUNT_BASE}/${disk}"
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would detach ${mount_dir}/* from all vaults in pool '${POOL_NAME}', disable/remove mount unit for ${mount_dir}, and remove slot '${slot}' from ${POOL_CONF_FILE}."
    return 0
  fi
  local v
  while IFS= read -r v; do
    [[ -n "${v}" ]] || continue
    pelago_load_vault "${v}" || continue
    local branch="${mount_dir}/${BRANCH_SUBDIR}"
    if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
      local cur
      cur="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
      if [[ ":${cur}:" == *":${branch}:"* || ":${cur}:" == *":${branch}="* ]]; then
        setfattr -n user.mergerfs.branches -v "-${branch}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
      fi
    fi
  done < <(pelago_vaults_in_pool "${POOL_NAME}")

  if [[ "${PELAGO_TEST_MODE:-0}" != "1" ]]; then
    local d_unit
    d_unit="$(systemd-escape -p --suffix=mount "${mount_dir}" 2>/dev/null || true)"
    if [[ -n "${d_unit}" ]]; then
      systemctl disable --now "${d_unit}" 2>/dev/null || umount -l "${mount_dir}" 2>/dev/null || true
      rm -f "/etc/systemd/system/${d_unit}"
    fi
    if ! findmnt -rn "${mount_dir}" >/dev/null 2>&1 && [[ -d "${mount_dir}" ]] && [[ -z "$(ls -A "${mount_dir}" 2>/dev/null || true)" ]]; then
      chattr +i "${mount_dir}" 2>/dev/null || true
    fi
  fi

  mapfile -t CORDONED_DISKS < <(_pelago_array_without "${slot}" "${CORDONED_DISKS[@]}")
  mapfile -t DRAINED_DISKS < <(_pelago_array_without "${slot}" "${DRAINED_DISKS[@]}")
  mapfile -t REMOVING_DISKS < <(_pelago_array_without "${slot}" "${REMOVING_DISKS[@]}")
  _pelago_pool_rewrite_conf_arrays "${slot}"

  pelago_load_pool "${pname}" || return 1
  while IFS= read -r v; do
    [[ -n "${v}" ]] || continue
    pelago_load_vault "${v}" || continue
    local vault_unit
    vault_unit="$(systemd-escape -p --suffix=mount "${VAULT_MOUNT}" 2>/dev/null || true)"
    if [[ -n "${vault_unit}" && -f "/etc/systemd/system/${vault_unit}" && -d "${PELAGO_SHARE_DIR}/systemd" ]]; then
      local disk_units=() e s
      for e in "${VAULT_DISKS[@]}"; do
        s="${e%%:*}"
        disk_units+=("$(systemd-escape -p --suffix=mount "${DISK_MOUNT_BASE}/disk${s}")")
      done
      pelago_render_vault_mount "${PELAGO_SHARE_DIR}/systemd" "${vault_unit}" "${disk_units[*]}"
    fi
  done < <(pelago_vaults_in_pool "${POOL_NAME}")
  pelago_systemctl daemon-reload || true
  echo "Permanently removed ${disk} from pool '${POOL_NAME}'."
}

# Rewrite SEED_PATHS=(...) in ${CONF_FILE} and re-render systemd mount unit if present.
_pelago_apply_seed_paths() {
  local new_seeds=("$@")
  local tmp_conf
  tmp_conf="$(mktemp)"
  awk '
    /^(SEED_PATHS|EXTRA_RO_BRANCHES)=\(/ { in_arr=1; next }
    in_arr { if (/\)/) in_arr=0; next }
    { print }
  ' "${CONF_FILE}" > "${tmp_conf}"

  if (( ${#new_seeds[@]} > 0 )); then
    {
      echo "SEED_PATHS=("
      local b
      for b in "${new_seeds[@]}"; do
        printf '  "%s"\n' "${b}"
      done
      echo ")"
    } >> "${tmp_conf}"
  fi
  cat "${tmp_conf}" > "${CONF_FILE}"
  rm -f "${tmp_conf}"

  SEED_PATHS=("${new_seeds[@]}")
  EXTRA_RO_BRANCHES=("${new_seeds[@]}")

  local vault_unit
  vault_unit="$(systemd-escape -p --suffix=mount "${VAULT_MOUNT}" 2>/dev/null || true)"
  if [[ -n "${vault_unit}" && -f "/etc/systemd/system/${vault_unit}" && -d "${PELAGO_SHARE_DIR}/systemd" ]]; then
    local disk_units=() entry slot
    for entry in "${VAULT_DISKS[@]}"; do
      slot="${entry%%:*}"
      disk_units+=("$(systemd-escape -p --suffix=mount "${DISK_MOUNT_BASE}/disk${slot}")")
    done
    pelago_render_vault_mount "${PELAGO_SHARE_DIR}/systemd" "${vault_unit}" "${disk_units[*]}"
    pelago_systemctl daemon-reload || true
  fi
}

pelago_seed_add_main() {
  pelago_init_paths
  local mirror_flag=0 stage_flag=0 a pass_args=()
  for a in "$@"; do
    if [[ "${a}" == "--mirror" ]]; then
      mirror_flag=1
    elif [[ "${a}" == "--stage" ]]; then
      stage_flag=1
    else
      pass_args+=("${a}")
    fi
  done
  if (( mirror_flag == 1 && stage_flag == 1 )); then
    echo "ERROR: Cannot specify both --mirror and --stage." >&2
    return 1
  fi
  if (( mirror_flag == 1 )); then
    pelago_mirror_add_main "${pass_args[@]}"
    return $?
  fi
  if (( stage_flag == 1 )); then
    pelago_stage_add_main "${pass_args[@]}"
    return $?
  fi

  local vault_hint="" bpath=""
  while (( $# > 0 )); do
    case "$1" in
      -v|--vault) shift; vault_hint="${1:-}" ;;
      --ro) ;;
      --help|-h)
        echo "Usage: sudo pelago seed-add [<vault>] <path> [--ro | --mirror]"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for seed-add." >&2
        return 1
        ;;
      *)
        if [[ -z "${bpath}" && -d "$1" ]]; then
          bpath="$1"
        elif [[ -z "${vault_hint}" ]]; then
          vault_hint="$1"
        elif [[ -z "${bpath}" ]]; then
          bpath="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_resolve_vault "${vault_hint}" || return 1
  pelago_load_vault "${PELAGO_RESOLVED_VAULT}" || return 1

  if [[ -z "${bpath}" ]]; then
    echo "Usage: sudo pelago seed-add [<vault>] <path> [--ro]" >&2
    return 1
  fi
  bpath="$(realpath -m "${bpath}")"
  if [[ "${bpath}" != /* || "${bpath}" == *:* || "${bpath}" == *=* || ! -d "${bpath}" ]]; then
    echo "ERROR: '${bpath}' must be an existing directory without ':' or '='." >&2
    return 1
  fi
  if [[ -n "${DISK_MOUNT_BASE:-}" && ( "${bpath}" == "${DISK_MOUNT_BASE}" || "${bpath}" == "${DISK_MOUNT_BASE}/"* ) ]]; then
    echo "ERROR: '${bpath}' is inside pool disk base '${DISK_MOUNT_BASE}'; use pool/hot-add for pool disks." >&2
    return 1
  fi
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${CONF_FILE}." >&2
    return 1
  fi

  local b updated=("${SEED_PATHS[@]}")
  for b in "${SEED_PATHS[@]}"; do
    if [[ "${b}" == "${bpath}" ]]; then
      echo "Read-only seed '${bpath}' is already configured on vault '${VAULT_NAME}'."
      return 0
    fi
  done
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would add '${bpath}' to SEED_PATHS in ${CONF_FILE} and attach +>${bpath}=RO to ${VAULT_MOUNT}."
    _pelago_simulate_vault_reconcile "${VAULT_NAME}" "" "" "${bpath}" ""
    return 0
  fi
  updated+=("${bpath}")
  _pelago_apply_seed_paths "${updated[@]}"

  if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
    local cur
    cur="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    if [[ ":${cur}:" != *":${bpath}:"* && ":${cur}:" != *":${bpath}=RO:"* ]]; then
      setfattr -n user.mergerfs.branches -v "+>${bpath}=RO" "${VAULT_MOUNT}/.mergerfs"
    fi
    if (( REPLICATION > 1 )); then
      pelago_systemctl start --no-block "pelago-reconcile@${VAULT_NAME}.service" || true
    fi
  fi
  echo "Attached read-only seed '${bpath}=RO' to vault '${VAULT_NAME}' (source will never be modified or deleted from)."
}

pelago_seed_remove_main() {
  pelago_init_paths
  local mirror_flag=0 stage_flag=0 a pass_args=()
  for a in "$@"; do
    if [[ "${a}" == "--mirror" ]]; then
      mirror_flag=1
    elif [[ "${a}" == "--stage" ]]; then
      stage_flag=1
    else
      pass_args+=("${a}")
    fi
  done
  if (( mirror_flag == 1 && stage_flag == 1 )); then
    echo "ERROR: Cannot specify both --mirror and --stage." >&2
    return 1
  fi
  if (( mirror_flag == 1 )); then
    pelago_mirror_remove_main "${pass_args[@]}"
    return $?
  fi
  if (( stage_flag == 1 )); then
    pelago_stage_remove_main "${pass_args[@]}"
    return $?
  fi

  local vault_hint="" bpath=""
  while (( $# > 0 )); do
    case "$1" in
      -v|--vault) shift; vault_hint="${1:-}" ;;
      --help|-h)
        echo "Usage: sudo pelago seed-remove [<vault>] <path> [--mirror]"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for seed-remove." >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_hint}" && -z "${bpath}" ]]; then
          if [[ "$1" == /* || -d "$1" ]]; then
            bpath="$1"
          else
            vault_hint="$1"
          fi
        elif [[ -z "${bpath}" ]]; then
          bpath="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_resolve_vault "${vault_hint}" || return 1
  pelago_load_vault "${PELAGO_RESOLVED_VAULT}" || return 1
  if [[ -z "${bpath}" ]]; then
    echo "Usage: sudo pelago seed-remove [<vault>] <path>" >&2
    return 1
  fi
  bpath="$(realpath -m "${bpath}")"
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${CONF_FILE}." >&2
    return 1
  fi

  local b updated=() found=0
  for b in "${SEED_PATHS[@]}"; do
    if [[ "${b}" == "${bpath}" ]]; then
      found=1
    else
      updated+=("${b}")
    fi
  done
  if (( found == 0 )); then
    echo "ERROR: '${bpath}' is not in SEED_PATHS for vault '${VAULT_NAME}'." >&2
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would remove '${bpath}' from SEED_PATHS in ${CONF_FILE} and detach -${bpath} from ${VAULT_MOUNT}."
    _pelago_simulate_vault_reconcile "${VAULT_NAME}" "" "" "" "${bpath}"
    return 0
  fi

  _pelago_apply_seed_paths "${updated[@]}"

  if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
    local cur
    cur="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    if [[ ":${cur}:" == *":${bpath}:"* || ":${cur}:" == *":${bpath}=RO:"* ]]; then
      setfattr -n user.mergerfs.branches -v "-${bpath}" "${VAULT_MOUNT}/.mergerfs"
    fi
    if (( REPLICATION > 1 )); then
      pelago_systemctl start --no-block "pelago-reconcile@${VAULT_NAME}.service" || true
    fi
  fi
  echo "Detached read-only seed '${bpath}' from vault '${VAULT_NAME}' (files at '${bpath}' left untouched)."
}

pelago_branch_add_main() {
  pelago_seed_add_main "$@"
}

pelago_branch_remove_main() {
  pelago_seed_remove_main "$@"
}

# Rewrite MIRROR_PATHS=(...) in ${CONF_FILE}.
_pelago_apply_mirror_paths() {
  local new_mirrors=("$@")
  local tmp_conf
  tmp_conf="$(mktemp)"
  awk '
    /^MIRROR_PATHS=\(/ { in_arr=1; next }
    in_arr { if (/\)/) in_arr=0; next }
    { print }
  ' "${CONF_FILE}" > "${tmp_conf}"

  if (( ${#new_mirrors[@]} > 0 )); then
    {
      echo "MIRROR_PATHS=("
      local b
      for b in "${new_mirrors[@]}"; do
        printf '  "%s"\n' "${b}"
      done
      echo ")"
    } >> "${tmp_conf}"
  fi
  cat "${tmp_conf}" > "${CONF_FILE}"
  rm -f "${tmp_conf}"

  MIRROR_PATHS=("${new_mirrors[@]}")
}

# Rewrite POOL_MIRROR_PATHS=(...) in ${POOL_CONF_FILE}.
_pelago_apply_pool_mirror_paths() {
  local new_mirrors=("$@")
  local tmp_pconf
  tmp_pconf="$(mktemp)"
  awk '
    /^POOL_MIRROR_PATHS=\(/ { in_arr=1; next }
    in_arr { if (/\)/) in_arr=0; next }
    { print }
  ' "${POOL_CONF_FILE}" > "${tmp_pconf}"

  if (( ${#new_mirrors[@]} > 0 )); then
    {
      echo "POOL_MIRROR_PATHS=("
      local b
      for b in "${new_mirrors[@]}"; do
        printf '  "%s"\n' "${b}"
      done
      echo ")"
    } >> "${tmp_pconf}"
  fi
  cat "${tmp_pconf}" > "${POOL_CONF_FILE}"
  rm -f "${tmp_pconf}"

  POOL_MIRROR_PATHS=("${new_mirrors[@]}")
}

_pelago_mirror_build_spec_from_opts() {
  local bpath="$1" scope="$2" owner="$3" existing_id="${4:-}"
  case "${_MIR_OPT_MODE}" in
    mirror|additive|archive) ;;
    *)
      echo "ERROR: Invalid --mode '${_MIR_OPT_MODE}' (expected: mirror, additive, archive)." >&2
      return 1
      ;;
  esac
  if [[ -n "${_MIR_OPT_MINFREE}" ]] && ! pelago_parse_size_bytes "${_MIR_OPT_MINFREE}" >/dev/null; then
    echo "ERROR: Invalid --min-free '${_MIR_OPT_MINFREE}' (expected e.g. 5G, 500M, 0)." >&2
    return 1
  fi
  if [[ -n "${_MIR_OPT_MAXDEL}" ]]; then
    if [[ ! "${_MIR_OPT_MAXDEL}" =~ ^[0-9]+$ ]] || (( _MIR_OPT_MAXDEL < 0 || _MIR_OPT_MAXDEL > 100 )); then
      echo "ERROR: Invalid --max-delete-pct '${_MIR_OPT_MAXDEL}' (expected integer 0..100)." >&2
      return 1
    fi
  fi
  if [[ -n "${_MIR_OPT_STALE}" ]] && ! pelago_parse_duration_seconds "${_MIR_OPT_STALE}" >/dev/null; then
    echo "ERROR: Invalid --stale-after '${_MIR_OPT_STALE}' (expected e.g. 14d, 24h, 0)." >&2
    return 1
  fi

  local norm_inc=""
  if (( ${#_MIR_OPT_INCLUDES[@]} > 0 )); then
    local raw_i sub_arr=() sub_i n_i all_inc=()
    for raw_i in "${_MIR_OPT_INCLUDES[@]}"; do
      IFS='|' read -r -a sub_arr <<< "${raw_i}"
      for sub_i in "${sub_arr[@]}"; do
        n_i="$(pelago_normalize_relpath "${sub_i}")"
        if [[ -z "${n_i}" || "/${n_i}/" == *"/../"* || "/${n_i}/" == *"/./"* ]]; then
          echo "ERROR: Invalid --include prefix '${sub_i}'." >&2
          return 1
        fi
        all_inc+=("${n_i}")
      done
    done
    local _old_ifs="${IFS}"
    IFS='|'
    norm_inc="${all_inc[*]}"
    IFS="${_old_ifs}"
  fi

  local trans="${_MIR_OPT_TRANSIENT}"
  local mode="${_MIR_OPT_MODE}"
  local minfree="${_MIR_OPT_MINFREE}"
  local maxdel="${_MIR_OPT_MAXDEL:-0}"
  local stale="${_MIR_OPT_STALE}"
  local req_mnt="${_MIR_OPT_REQMNT}"

  if (( trans == 1 )); then
    if (( _MIR_HAS_MAXDEL == 0 )) && [[ "${mode}" != "additive" ]]; then
      maxdel=25
    fi
    if (( _MIR_HAS_MINFREE == 0 )) && [[ "${PELAGO_TEST_MODE:-0}" != "1" ]]; then
      minfree="5G"
    fi
    if (( _MIR_HAS_STALE == 0 )); then
      stale="14d"
    fi
    if (( _MIR_HAS_MOUNT == 0 )) && [[ "${PELAGO_TEST_MODE:-0}" != "1" ]]; then
      local mnt_t
      mnt_t="$(findmnt -rn -T "${bpath}" -o TARGET 2>/dev/null || true)"
      if [[ -n "${mnt_t}" && "${mnt_t}" != "/" ]]; then
        req_mnt=1
      fi
    fi
  fi

  local mid=""
  if [[ -f "${bpath}/.pelago-mirror-id" ]]; then
    local ex_id ex_scope ex_owner
    ex_id="$(pelago_read_mirror_sentinel_field "${bpath}" "id")"
    ex_scope="$(pelago_read_mirror_sentinel_field "${bpath}" "scope")"
    ex_owner="$(pelago_read_mirror_sentinel_field "${bpath}" "owner")"
    if { [[ -n "${ex_scope}" && "${ex_scope}" != "${scope}" ]] || [[ -n "${ex_owner}" && "${ex_owner}" != "${owner}" ]]; }; then
      echo "ERROR: '${bpath}' already belongs to ${ex_scope:-another} mirror '${ex_owner:-target}' (sentinel id=${ex_id})." >&2
      return 1
    fi
    mid="${ex_id}"
  fi
  [[ -n "${mid}" ]] || mid="${existing_id}"
  [[ -n "${mid}" ]] || mid="$(pelago_gen_mirror_id)"

  _BUILT_MIRROR_ID="${mid}"
  _BUILT_MIRROR_MODE="${mode}"
  _BUILT_MIRROR_TRANS="${trans}"
  _BUILT_MIRROR_SPEC="$(pelago_format_mirror_entry "${bpath}" "${trans}" "${mode}" "${mid}" "${minfree}" "${maxdel}" "${stale}" "${req_mnt}" "${norm_inc}")"
  return 0
}

pelago_mirror_add_main() {
  pelago_init_paths
  local vault_hint="" bpath=""
  local _MIR_OPT_TRANSIENT=0 _MIR_OPT_MODE="mirror" _MIR_OPT_MINFREE="" _MIR_OPT_MAXDEL="" _MIR_OPT_STALE="" _MIR_OPT_REQMNT=0
  local _MIR_HAS_MINFREE=0 _MIR_HAS_MAXDEL=0 _MIR_HAS_STALE=0 _MIR_HAS_MOUNT=0
  local _MIR_OPT_INCLUDES=()
  while (( $# > 0 )); do
    case "$1" in
      -v|--vault) shift; vault_hint="${1:-}" ;;
      --mirror) ;;
      --transient) _MIR_OPT_TRANSIENT=1 ;;
      --mode)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --mode requires mirror|additive|archive." >&2; return 1; }
        shift; _MIR_OPT_MODE="$1"
        ;;
      --mode=*) _MIR_OPT_MODE="${1#*=}" ;;
      --min-free)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --min-free requires a size (e.g. 5G, 0)." >&2; return 1; }
        shift; _MIR_OPT_MINFREE="$1"; _MIR_HAS_MINFREE=1
        ;;
      --min-free=*) _MIR_OPT_MINFREE="${1#*=}"; _MIR_HAS_MINFREE=1 ;;
      --max-delete-pct)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --max-delete-pct requires 0..100." >&2; return 1; }
        shift; _MIR_OPT_MAXDEL="$1"; _MIR_HAS_MAXDEL=1
        ;;
      --max-delete-pct=*) _MIR_OPT_MAXDEL="${1#*=}"; _MIR_HAS_MAXDEL=1 ;;
      --stale-after)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --stale-after requires a duration (e.g. 14d, 0)." >&2; return 1; }
        shift; _MIR_OPT_STALE="$1"; _MIR_HAS_STALE=1
        ;;
      --stale-after=*) _MIR_OPT_STALE="${1#*=}"; _MIR_HAS_STALE=1 ;;
      --include)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --include requires a relative path prefix." >&2; return 1; }
        shift; _MIR_OPT_INCLUDES+=("$1")
        ;;
      --include=*) _MIR_OPT_INCLUDES+=("${1#*=}") ;;
      --require-mount) _MIR_OPT_REQMNT=1; _MIR_HAS_MOUNT=1 ;;
      --help|-h)
        echo "Usage: sudo pelago mirror-add [<vault>] <path> [--transient] [--mode mirror|additive|archive] [--min-free <size>] [--max-delete-pct <0-100>] [--stale-after <dur>] [--include <prefix>] [--require-mount]"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for mirror-add." >&2
        return 1
        ;;
      *)
        if [[ -z "${bpath}" && -d "$1" ]]; then
          bpath="$1"
        elif [[ -z "${vault_hint}" ]]; then
          vault_hint="$1"
        elif [[ -z "${bpath}" ]]; then
          bpath="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_resolve_vault "${vault_hint}" || return 1
  pelago_load_vault "${PELAGO_RESOLVED_VAULT}" || return 1

  if [[ -z "${bpath}" ]]; then
    echo "Usage: sudo pelago mirror-add [<vault>] <path> [options]" >&2
    return 1
  fi
  bpath="$(realpath -m "${bpath}")"
  if [[ "${bpath}" != /* || "${bpath}" == *:* || "${bpath}" == *=* || ! -d "${bpath}" ]]; then
    echo "ERROR: '${bpath}' must be an existing directory without ':' or '='." >&2
    return 1
  fi
  if [[ "${bpath}" == "${VAULT_MOUNT}" ]]; then
    echo "ERROR: '${bpath}' cannot equal VAULT_MOUNT '${VAULT_MOUNT}'." >&2
    return 1
  fi
  if [[ -n "${DISK_MOUNT_BASE:-}" && ( "${bpath}" == "${DISK_MOUNT_BASE}" || "${bpath}" == "${DISK_MOUNT_BASE}/"* ) ]]; then
    echo "ERROR: '${bpath}' is inside pool disk base '${DISK_MOUNT_BASE}'; cannot mirror into pool disks." >&2
    return 1
  fi
  local sp
  for sp in "${SEED_PATHS[@]}"; do
    if [[ "${sp}" == "${bpath}" ]]; then
      echo "ERROR: '${bpath}' is already configured in SEED_PATHS for vault '${VAULT_NAME}'." >&2
      return 1
    fi
  done
  for sp in "${STAGING_PATHS[@]}" "${POOL_STAGING_PATHS[@]}"; do
    pelago_split_stage_entry "${sp}" || continue
    if [[ "${PELAGO_STAGE_PATH}" == "${bpath}" || "${PELAGO_STAGE_PATH}/${BRANCH_SUBDIR}" == "${bpath}" ]]; then
      echo "ERROR: '${bpath}' collides with staging tier for vault '${VAULT_NAME}'." >&2
      return 1
    fi
  done
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${CONF_FILE}." >&2
    return 1
  fi

  local m existing_entry="" existing_id="" updated=() found=0
  for m in "${MIRROR_PATHS[@]}"; do
    pelago_split_mirror_entry "${m}" || continue
    if [[ "${PELAGO_MIRROR_PATH}" == "${bpath}" ]]; then
      found=1
      existing_entry="${m}"
      existing_id="${PELAGO_MIRROR_ID}"
    else
      updated+=("${m}")
    fi
  done

  _pelago_mirror_build_spec_from_opts "${bpath}" "vault" "${VAULT_NAME}" "${existing_id}" || return 1

  if (( found == 1 )) && [[ "${existing_entry}" == "${_BUILT_MIRROR_SPEC}" ]]; then
    echo "Outbound mirror '${bpath}' is already configured on vault '${VAULT_NAME}'."
    return 0
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would add '${_BUILT_MIRROR_SPEC}' to MIRROR_PATHS in ${CONF_FILE} and sync vault '${VAULT_NAME}' into '${bpath}'."
    _pelago_simulate_vault_reconcile "${VAULT_NAME}" "" "" "" "" "${_BUILT_MIRROR_SPEC}" "" "" "" "vault"
    return 0
  fi

  pelago_write_mirror_sentinel "${bpath}" "${_BUILT_MIRROR_ID}" "vault" "${VAULT_NAME}" || {
    echo "ERROR: Failed to write mirror sentinel '${bpath}/.pelago-mirror-id'." >&2
    return 1
  }
  if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" ]]; then
    chown "${VAULT_USER}:${VAULT_GROUP}" "${bpath}/.pelago-mirror-id" 2>/dev/null || true
  fi

  updated+=("${_BUILT_MIRROR_SPEC}")
  _pelago_apply_mirror_paths "${updated[@]}"
  pelago_systemctl start --no-block "pelago-reconcile@${VAULT_NAME}.service" || true
  if (( found == 1 )); then
    echo "Updated outbound mirror '${bpath}' on vault '${VAULT_NAME}' (mode=${_BUILT_MIRROR_MODE}, transient=${_BUILT_MIRROR_TRANS})."
  else
    echo "Attached outbound mirror '${bpath}' to vault '${VAULT_NAME}' (mode=${_BUILT_MIRROR_MODE}, transient=${_BUILT_MIRROR_TRANS})."
  fi
}

pelago_mirror_remove_main() {
  pelago_init_paths
  local vault_hint="" bpath=""
  while (( $# > 0 )); do
    case "$1" in
      -v|--vault) shift; vault_hint="${1:-}" ;;
      --mirror) ;;
      --help|-h)
        echo "Usage: sudo pelago mirror-remove [<vault>] <path>"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for mirror-remove." >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_hint}" && -z "${bpath}" ]]; then
          if [[ "$1" == /* || -d "$1" ]]; then
            bpath="$1"
          else
            vault_hint="$1"
          fi
        elif [[ -z "${bpath}" ]]; then
          bpath="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_resolve_vault "${vault_hint}" || return 1
  pelago_load_vault "${PELAGO_RESOLVED_VAULT}" || return 1
  if [[ -z "${bpath}" ]]; then
    echo "Usage: sudo pelago mirror-remove [<vault>] <path>" >&2
    return 1
  fi
  bpath="$(realpath -m "${bpath}")"
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${CONF_FILE}." >&2
    return 1
  fi

  local m updated=() found=0
  for m in "${MIRROR_PATHS[@]}"; do
    pelago_split_mirror_entry "${m}" || continue
    if [[ "${PELAGO_MIRROR_PATH}" == "${bpath}" ]]; then
      found=1
    else
      updated+=("${m}")
    fi
  done
  if (( found == 0 )); then
    echo "ERROR: '${bpath}' is not in MIRROR_PATHS for vault '${VAULT_NAME}'." >&2
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would remove '${bpath}' from MIRROR_PATHS in ${CONF_FILE} (leaving files at '${bpath}' untouched)."
    _pelago_simulate_vault_reconcile "${VAULT_NAME}" "" "" "" "" "" "${bpath}"
    return 0
  fi

  _pelago_apply_mirror_paths "${updated[@]}"
  echo "Detached outbound mirror '${bpath}' from vault '${VAULT_NAME}' (files at '${bpath}' left untouched)."
}

pelago_pool_mirror_add_main() {
  local pname="" bpath=""
  local _MIR_OPT_TRANSIENT=0 _MIR_OPT_MODE="mirror" _MIR_OPT_MINFREE="" _MIR_OPT_MAXDEL="" _MIR_OPT_STALE="" _MIR_OPT_REQMNT=0
  local _MIR_HAS_MINFREE=0 _MIR_HAS_MAXDEL=0 _MIR_HAS_STALE=0 _MIR_HAS_MOUNT=0
  local _MIR_OPT_INCLUDES=()
  while (( $# > 0 )); do
    case "$1" in
      --transient) _MIR_OPT_TRANSIENT=1 ;;
      --mode)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --mode requires mirror|additive|archive." >&2; return 1; }
        shift; _MIR_OPT_MODE="$1"
        ;;
      --mode=*) _MIR_OPT_MODE="${1#*=}" ;;
      --min-free)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --min-free requires a size (e.g. 5G, 0)." >&2; return 1; }
        shift; _MIR_OPT_MINFREE="$1"; _MIR_HAS_MINFREE=1
        ;;
      --min-free=*) _MIR_OPT_MINFREE="${1#*=}"; _MIR_HAS_MINFREE=1 ;;
      --max-delete-pct)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --max-delete-pct requires 0..100." >&2; return 1; }
        shift; _MIR_OPT_MAXDEL="$1"; _MIR_HAS_MAXDEL=1
        ;;
      --max-delete-pct=*) _MIR_OPT_MAXDEL="${1#*=}"; _MIR_HAS_MAXDEL=1 ;;
      --stale-after)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --stale-after requires a duration (e.g. 14d, 0)." >&2; return 1; }
        shift; _MIR_OPT_STALE="$1"; _MIR_HAS_STALE=1
        ;;
      --stale-after=*) _MIR_OPT_STALE="${1#*=}"; _MIR_HAS_STALE=1 ;;
      --include)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --include requires a relative path prefix." >&2; return 1; }
        shift; _MIR_OPT_INCLUDES+=("$1")
        ;;
      --include=*) _MIR_OPT_INCLUDES+=("${1#*=}") ;;
      --require-mount) _MIR_OPT_REQMNT=1; _MIR_HAS_MOUNT=1 ;;
      --help|-h)
        echo "Usage: sudo pelago pool mirror-add <pool> <path> [--transient] [--mode mirror|additive|archive] [--min-free <size>] [--max-delete-pct <0-100>] [--stale-after <dur>] [--include <prefix>] [--require-mount]"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for pool mirror-add." >&2
        return 1
        ;;
      *)
        if [[ -z "${pname}" ]]; then pname="$1"; elif [[ -z "${bpath}" ]]; then bpath="$1"; else echo "ERROR: Unexpected arg '$1'." >&2; return 1; fi
        ;;
    esac
    shift
  done

  [[ -n "${pname}" && -n "${bpath}" ]] || { echo "Usage: sudo pelago pool mirror-add <pool> <path> [options]" >&2; return 1; }
  pelago_load_pool "${pname}" || return 1

  bpath="$(realpath -m "${bpath}")"
  if [[ "${bpath}" != /* || "${bpath}" == *:* || "${bpath}" == *=* || ! -d "${bpath}" ]]; then
    echo "ERROR: '${bpath}' must be an existing directory without ':' or '='." >&2
    return 1
  fi
  if [[ "${bpath}" == "${DISK_MOUNT_BASE}" || "${bpath}" == "${DISK_MOUNT_BASE}/"* ]]; then
    echo "ERROR: '${bpath}' cannot be inside pool disk base '${DISK_MOUNT_BASE}'." >&2
    return 1
  fi
  local ps_e
  for ps_e in "${POOL_STAGING_PATHS[@]}"; do
    pelago_split_stage_entry "${ps_e}" || continue
    if [[ "${PELAGO_STAGE_PATH}" == "${bpath}" ]]; then
      echo "ERROR: '${bpath}' collides with POOL_STAGING_PATHS in pool '${POOL_NAME}'." >&2
      return 1
    fi
  done
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${POOL_CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${POOL_CONF_FILE}." >&2
    return 1
  fi

  local e existing_entry="" existing_id="" updated=() found=0
  for e in "${POOL_MIRROR_PATHS[@]}"; do
    pelago_split_mirror_entry "${e}" || continue
    if [[ "${PELAGO_MIRROR_PATH}" == "${bpath}" ]]; then
      found=1
      existing_entry="${e}"
      existing_id="${PELAGO_MIRROR_ID}"
    else
      updated+=("${e}")
    fi
  done

  _pelago_mirror_build_spec_from_opts "${bpath}" "pool" "${POOL_NAME}" "${existing_id}" || return 1

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would add '${_BUILT_MIRROR_SPEC}' to POOL_MIRROR_PATHS in ${POOL_CONF_FILE}."
    local v
    while IFS= read -r v; do
      [[ -n "${v}" ]] || continue
      pelago_load_vault "${v}" || continue
      if [[ "${USE_POOL_MIRROR}" == "1" ]] || { [[ "${USE_POOL_MIRROR}" == "auto" ]] && (( REPLICATION >= 1 )); }; then
        pelago_sim_log "Would enable pool mirror for '${v}' at '${bpath}/${BRANCH_SUBDIR}' (mode=${_BUILT_MIRROR_MODE}, transient=${_BUILT_MIRROR_TRANS})."
        _pelago_simulate_vault_reconcile "${v}" "" "" "" "" "${_BUILT_MIRROR_SPEC}" "" "" "" "pool"
      else
        pelago_sim_log "Would skip pool mirror for ephemeral vault '${v}' (REPLICATION=${REPLICATION}; set USE_POOL_MIRROR=1 to opt in)."
      fi
    done < <(pelago_vaults_in_pool "${POOL_NAME}")
    return 0
  fi

  pelago_write_mirror_sentinel "${bpath}" "${_BUILT_MIRROR_ID}" "pool" "${POOL_NAME}" || {
    echo "ERROR: Failed to write mirror sentinel '${bpath}/.pelago-mirror-id'." >&2
    return 1
  }

  if (( found == 0 )) || [[ "${existing_entry}" != "${_BUILT_MIRROR_SPEC}" ]]; then
    updated+=("${_BUILT_MIRROR_SPEC}")
    _pelago_apply_pool_mirror_paths "${updated[@]}"
  fi

  local v
  while IFS= read -r v; do
    [[ -n "${v}" ]] || continue
    pelago_load_vault "${v}" || continue
    if (( POOL_MIRROR_ACTIVE == 1 )); then
      mkdir -p "${bpath}/${BRANCH_SUBDIR}"
      chown "${VAULT_USER}:${VAULT_GROUP}" "${bpath}/${BRANCH_SUBDIR}" 2>/dev/null || true
      chmod 0775 "${bpath}/${BRANCH_SUBDIR}" 2>/dev/null || true
      pelago_systemctl start --no-block "pelago-reconcile@${v}.service" || true
      echo "Attached pool mirror '${bpath}/${BRANCH_SUBDIR}' (mode=${_BUILT_MIRROR_MODE}, transient=${_BUILT_MIRROR_TRANS}) to vault '${v}'."
    else
      echo "Skipped pool mirror for ephemeral vault '${v}' (REPLICATION=${REPLICATION}; set USE_POOL_MIRROR=1 or use 'pelago mirror-add' to opt in)."
    fi
  done < <(pelago_vaults_in_pool "${POOL_NAME}")
}

pelago_pool_mirror_remove_main() {
  local pname="" bpath=""
  while (( $# > 0 )); do
    case "$1" in
      --help|-h)
        echo "Usage: sudo pelago pool mirror-remove <pool> <path>"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for pool mirror-remove." >&2
        return 1
        ;;
      *)
        if [[ -z "${pname}" ]]; then pname="$1"; elif [[ -z "${bpath}" ]]; then bpath="$1"; else echo "ERROR: Unexpected arg '$1'." >&2; return 1; fi
        ;;
    esac
    shift
  done
  [[ -n "${pname}" && -n "${bpath}" ]] || { echo "Usage: sudo pelago pool mirror-remove <pool> <path>" >&2; return 1; }
  pelago_load_pool "${pname}" || return 1
  bpath="$(realpath -m "${bpath}")"
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${POOL_CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${POOL_CONF_FILE}." >&2
    return 1
  fi

  local e updated=() found=0
  for e in "${POOL_MIRROR_PATHS[@]}"; do
    pelago_split_mirror_entry "${e}" || continue
    if [[ "${PELAGO_MIRROR_PATH}" == "${bpath}" ]]; then
      found=1
    else
      updated+=("${e}")
    fi
  done
  if (( found == 0 )); then
    echo "ERROR: '${bpath}' is not in POOL_MIRROR_PATHS for pool '${POOL_NAME}'." >&2
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would remove '${bpath}' from POOL_MIRROR_PATHS in ${POOL_CONF_FILE} (leaving files at '${bpath}' untouched)."
    local v
    while IFS= read -r v; do
      [[ -n "${v}" ]] || continue
      pelago_load_vault "${v}" || continue
      if (( POOL_MIRROR_ACTIVE == 1 )); then
        _pelago_simulate_vault_reconcile "${v}" "" "" "" "" "" "${bpath}"
      fi
    done < <(pelago_vaults_in_pool "${POOL_NAME}")
    return 0
  fi

  _pelago_apply_pool_mirror_paths "${updated[@]}"
  echo "Removed pool mirror '${bpath}' from pool '${POOL_NAME}' (files at '${bpath}' left untouched)."
}

_pelago_rerender_vault_mount_unit() {
  local vault_unit
  vault_unit="$(systemd-escape -p --suffix=mount "${VAULT_MOUNT}" 2>/dev/null || true)"
  if [[ -n "${vault_unit}" && -f "/etc/systemd/system/${vault_unit}" && -d "${PELAGO_SHARE_DIR}/systemd" ]]; then
    local disk_units=() entry slot
    for entry in "${VAULT_DISKS[@]}"; do
      slot="${entry%%:*}"
      disk_units+=("$(systemd-escape -p --suffix=mount "${DISK_MOUNT_BASE}/disk${slot}")")
    done
    pelago_render_vault_mount "${PELAGO_SHARE_DIR}/systemd" "${vault_unit}" "${disk_units[*]}"
    pelago_systemctl daemon-reload || true
  fi
}

_pelago_apply_pool_staging_paths() {
  local new_entries=("$@")
  local tmp_pconf
  tmp_pconf="$(mktemp)"
  awk '
    /^POOL_STAGING_PATHS=\(/ { in_arr=1; next }
    in_arr { if (/\)/) in_arr=0; next }
    { print }
  ' "${POOL_CONF_FILE}" > "${tmp_pconf}"

  if (( ${#new_entries[@]} > 0 )); then
    {
      echo "POOL_STAGING_PATHS=("
      local b
      for b in "${new_entries[@]}"; do
        printf '  "%s"\n' "${b}"
      done
      echo ")"
    } >> "${tmp_pconf}"
  fi
  cat "${tmp_pconf}" > "${POOL_CONF_FILE}"
  rm -f "${tmp_pconf}"
  POOL_STAGING_PATHS=("${new_entries[@]}")
}

_pelago_apply_staging_paths() {
  local new_entries=("$@")
  local tmp_conf
  tmp_conf="$(mktemp)"
  awk '
    /^STAGING_PATHS=\(/ { in_arr=1; next }
    in_arr { if (/\)/) in_arr=0; next }
    { print }
  ' "${CONF_FILE}" > "${tmp_conf}"

  if (( ${#new_entries[@]} > 0 )); then
    {
      echo "STAGING_PATHS=("
      local b
      for b in "${new_entries[@]}"; do
        printf '  "%s"\n' "${b}"
      done
      echo ")"
    } >> "${tmp_conf}"
  fi
  cat "${tmp_conf}" > "${CONF_FILE}"
  rm -f "${tmp_conf}"
  pelago_load_vault "${VAULT_NAME}" || return 1
  _pelago_rerender_vault_mount_unit
}

_pelago_attach_stage_live() {
  local s_dir="$1"
  mkdir -p "${s_dir}"
  chown "${VAULT_USER}:${VAULT_GROUP}" "${s_dir}" 2>/dev/null || true
  chmod 0775 "${s_dir}" 2>/dev/null || true
  if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
    local cur
    cur="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    if [[ ":${cur}:" != *":${s_dir}:"* && ":${cur}:" != *":${s_dir}="* ]]; then
      setfattr -n user.mergerfs.branches -v "+<${s_dir}=RW" "${VAULT_MOUNT}/.mergerfs"
    fi
    setfattr -n user.mergerfs.category.create -v ff "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
    setfattr -n user.mergerfs.parallel-direct-writes -v true "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
  fi
}

_pelago_flush_and_detach_stage() {
  local vname="$1" s_dir="$2" skip_flush="$3"
  pelago_load_vault "${vname}" || return 1
  if (( skip_flush == 0 )) && [[ -d "${s_dir}" ]]; then
    if [[ -n "$(find "${s_dir}" -mindepth 1 \( -name '.scratch' -o -name '.temp' \) -prune -o \( -type f -o -type l \) -not -name '.pelago-*' -not -name '.rebalance.*' -print -quit 2>/dev/null || true)" ]]; then
      (
        export PELAGO_FORCE_FLUSH_STAGE="${s_dir}"
        # shellcheck source=./rebalance.sh
        source "${PELAGO_LIB_DIR}/rebalance.sh"
        pelago_rebalance_main "${VAULT_NAME}" --once
      ) || return 1
      if [[ -n "$(find "${s_dir}" -mindepth 1 \( -name '.scratch' -o -name '.temp' \) -prune -o \( -type f -o -type l \) -not -name '.pelago-*' -not -name '.rebalance.*' -print -quit 2>/dev/null || true)" ]]; then
        echo "ERROR: Staging path '${s_dir}' for vault '${VAULT_NAME}' still has un-flushed files (use --skip-flush to detach anyway)." >&2
        return 1
      fi
    fi
  fi
  if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
    local cur
    cur="$(getfattr --only-values -n user.mergerfs.branches "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    if [[ ":${cur}:" == *":${s_dir}:"* || ":${cur}:" == *":${s_dir}="* ]]; then
      setfattr -n user.mergerfs.branches -v "-${s_dir}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
    fi
  fi
  return 0
}

_pelago_merge_stage_spec() {
  local bpath="$1" new_ttl="$2" ttl_exp="$3" new_mf="$4" mf_exp="$5" new_hw="$6" hw_exp="$7" new_lw="$8" lw_exp="$9" new_bf="${10}" bf_exp="${11}" new_bfp="${12}" bfp_exp="${13}" existing_spec="${14:-}"
  local eff_ttl="${new_ttl}" eff_mf="${new_mf}" eff_hw="${new_hw}" eff_lw="${new_lw}" eff_bf="${new_bf}" eff_bfp="${new_bfp}"
  if [[ -n "${existing_spec}" ]] && pelago_split_stage_entry "${existing_spec}"; then
    (( ttl_exp == 0 )) && eff_ttl="${PELAGO_STAGE_TTL_RAW}"
    (( mf_exp == 0 )) && eff_mf="${PELAGO_STAGE_MINFREE_RAW}"
    (( hw_exp == 0 )) && eff_hw="${PELAGO_STAGE_HIGH_WATER_PCT}"
    (( lw_exp == 0 )) && eff_lw="${PELAGO_STAGE_LOW_WATER_PCT}"
    (( bf_exp == 0 )) && eff_bf="${PELAGO_STAGE_BACKFILL_RAW}"
    (( bfp_exp == 0 )) && eff_bfp="${PELAGO_STAGE_BACKFILL_PCT}"
  fi
  if [[ -n "${eff_hw}" && -n "${eff_lw}" ]] && (( eff_lw > eff_hw )); then
    echo "ERROR: --low-water (${eff_lw}) cannot exceed --high-water (${eff_hw})." >&2
    return 1
  fi
  pelago_format_stage_entry "${bpath}" "${eff_ttl}" "${eff_mf}" "${eff_hw}" "${eff_lw}" "${eff_bf}" "${eff_bfp}"
}

pelago_pool_stage_add_main() {
  local pname="" bpath="" ttl="1h" min_free="" high_water="" low_water="" backfill_age="" backfill_max_pct=""
  local ttl_exp=0 mf_exp=0 hw_exp=0 lw_exp=0 bf_exp=0 bfp_exp=0
  local usage_str="Usage: sudo pelago pool stage-add <pool> <path> [--ttl <duration>] [--min-free <size>] [--high-water <pct>] [--low-water <pct>] [--backfill-age <dur>] [--backfill-max-pct <pct>]"
  while (( $# > 0 )); do
    case "$1" in
      --ttl)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --ttl requires a duration (e.g. 1h, 30m, 0)." >&2; return 1; }
        shift; ttl="$1"; ttl_exp=1
        ;;
      --ttl=*) ttl="${1#*=}"; ttl_exp=1 ;;
      --min-free)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --min-free requires a size (e.g. 50G)." >&2; return 1; }
        shift; min_free="$1"; mf_exp=1
        ;;
      --min-free=*) min_free="${1#*=}"; mf_exp=1 ;;
      --high-water)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --high-water requires an integer 1..100." >&2; return 1; }
        shift; high_water="$1"; hw_exp=1
        ;;
      --high-water=*) high_water="${1#*=}"; hw_exp=1 ;;
      --low-water)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --low-water requires an integer 0..100." >&2; return 1; }
        shift; low_water="$1"; lw_exp=1
        ;;
      --low-water=*) low_water="${1#*=}"; lw_exp=1 ;;
      --backfill-age)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --backfill-age requires a duration (e.g. 7d, 0)." >&2; return 1; }
        shift; backfill_age="$1"; bf_exp=1
        ;;
      --backfill-age=*) backfill_age="${1#*=}"; bf_exp=1 ;;
      --backfill-max-pct)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --backfill-max-pct requires an integer 0..100." >&2; return 1; }
        shift; backfill_max_pct="$1"; bfp_exp=1
        ;;
      --backfill-max-pct=*) backfill_max_pct="${1#*=}"; bfp_exp=1 ;;
      --help|-h)
        echo "${usage_str}"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for pool stage-add." >&2
        return 1
        ;;
      *)
        if [[ -z "${pname}" ]]; then pname="$1"; elif [[ -z "${bpath}" ]]; then bpath="$1"; else echo "ERROR: Unexpected arg '$1'." >&2; return 1; fi
        ;;
    esac
    shift
  done
  [[ -n "${pname}" && -n "${bpath}" ]] || { echo "${usage_str}" >&2; return 1; }
  pelago_parse_duration_seconds "${ttl}" >/dev/null || { echo "ERROR: Invalid --ttl '${ttl}' (expected e.g. 30s, 15m, 1h, 1d)." >&2; return 1; }
  if [[ -n "${min_free}" ]]; then
    pelago_parse_size_bytes "${min_free}" >/dev/null || { echo "ERROR: Invalid --min-free '${min_free}'." >&2; return 1; }
  fi
  if [[ -n "${high_water}" ]] && { [[ ! "${high_water}" =~ ^[0-9]+$ ]] || (( high_water < 1 || high_water > 100 )); }; then
    echo "ERROR: Invalid --high-water '${high_water}' (expected 1..100)." >&2; return 1
  fi
  if [[ -n "${low_water}" ]] && { [[ ! "${low_water}" =~ ^[0-9]+$ ]] || (( low_water < 0 || low_water > 100 )); }; then
    echo "ERROR: Invalid --low-water '${low_water}' (expected 0..100)." >&2; return 1
  fi
  if [[ -n "${high_water}" && -n "${low_water}" ]] && (( low_water > high_water )); then
    echo "ERROR: --low-water (${low_water}) cannot exceed --high-water (${high_water})." >&2; return 1
  fi
  if [[ -n "${backfill_age}" ]]; then
    pelago_parse_duration_seconds "${backfill_age}" >/dev/null || { echo "ERROR: Invalid --backfill-age '${backfill_age}'." >&2; return 1; }
  fi
  if [[ -n "${backfill_max_pct}" ]] && { [[ ! "${backfill_max_pct}" =~ ^[0-9]+$ ]] || (( backfill_max_pct < 0 || backfill_max_pct > 100 )); }; then
    echo "ERROR: Invalid --backfill-max-pct '${backfill_max_pct}' (expected 0..100)." >&2; return 1
  fi
  pelago_load_pool "${pname}" || return 1

  bpath="$(realpath -m "${bpath}")"
  if [[ "${bpath}" != /* || "${bpath}" == *:* || "${bpath}" == *=* || ! -d "${bpath}" ]]; then
    echo "ERROR: '${bpath}' must be an existing directory without ':' or '='." >&2
    return 1
  fi
  if [[ "${bpath}" == "${DISK_MOUNT_BASE}" || "${bpath}" == "${DISK_MOUNT_BASE}/"* ]]; then
    echo "ERROR: '${bpath}' cannot be inside pool disk base '${DISK_MOUNT_BASE}'." >&2
    return 1
  fi
  local pm_e
  for pm_e in "${POOL_MIRROR_PATHS[@]}"; do
    pelago_split_mirror_entry "${pm_e}" || continue
    if [[ "${PELAGO_MIRROR_PATH}" == "${bpath}" ]]; then
      echo "ERROR: '${bpath}' collides with POOL_MIRROR_PATHS in pool '${POOL_NAME}'." >&2
      return 1
    fi
  done
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${POOL_CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${POOL_CONF_FILE}." >&2
    return 1
  fi

  local i updated=("${POOL_STAGING_PATHS[@]}") found=-1 existing_spec="" new_spec=""
  for (( i = 0; i < ${#POOL_STAGING_PATHS[@]}; i++ )); do
    pelago_split_stage_entry "${POOL_STAGING_PATHS[i]}" || continue
    if [[ "${PELAGO_STAGE_PATH}" == "${bpath}" ]]; then
      found="${i}"
      existing_spec="${POOL_STAGING_PATHS[i]}"
      break
    fi
  done

  new_spec="$(_pelago_merge_stage_spec "${bpath}" "${ttl}" "${ttl_exp}" "${min_free}" "${mf_exp}" "${high_water}" "${hw_exp}" "${low_water}" "${lw_exp}" "${backfill_age}" "${bf_exp}" "${backfill_max_pct}" "${bfp_exp}" "${existing_spec}")" || return 1

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would set '${new_spec}' in POOL_STAGING_PATHS in ${POOL_CONF_FILE}."
    local v sim_spec
    while IFS= read -r v; do
      [[ -n "${v}" ]] || continue
      pelago_load_vault "${v}" || continue
      if [[ "${USE_POOL_STAGING}" == "1" ]] || { [[ "${USE_POOL_STAGING}" == "auto" ]] && (( REPLICATION <= 1 )); }; then
        sim_spec="${new_spec/#${bpath}:/${bpath}/${BRANCH_SUBDIR}:}"
        pelago_sim_log "Would enable pool staging for '${v}' at '${bpath}/${BRANCH_SUBDIR}' (spec=${new_spec}, create=ff)."
        _pelago_simulate_vault_reconcile "${v}" "" "" "" "" "" "" "${sim_spec}" ""
      else
        pelago_sim_log "Would skip pool staging for replicated vault '${v}' (REPLICATION=${REPLICATION}; set USE_POOL_STAGING=1 to opt in)."
      fi
    done < <(pelago_vaults_in_pool "${POOL_NAME}")
    pelago_check_staging_zfs_tuning "${bpath}"
    return 0
  fi

  local opts_changed=0
  if (( found == -1 )); then
    updated+=("${new_spec}")
    _pelago_apply_pool_staging_paths "${updated[@]}"
    opts_changed=1
  elif [[ "${new_spec}" != "${existing_spec}" ]]; then
    updated[found]="${new_spec}"
    _pelago_apply_pool_staging_paths "${updated[@]}"
    opts_changed=1
  fi

  local v
  while IFS= read -r v; do
    [[ -n "${v}" ]] || continue
    pelago_load_vault "${v}" || continue
    if (( POOL_STAGING_ACTIVE == 1 )); then
      _pelago_attach_stage_live "${bpath}/${BRANCH_SUBDIR}"
      _pelago_rerender_vault_mount_unit
      echo "Attached pool staging '${bpath}/${BRANCH_SUBDIR}=RW' (${new_spec#${bpath}:}) to vault '${v}'."
    else
      echo "Skipped pool staging for replicated vault '${v}' (REPLICATION=${REPLICATION}; set USE_POOL_STAGING=1 or use 'pelago stage-add' to opt in)."
    fi
  done < <(pelago_vaults_in_pool "${POOL_NAME}")
  (( opts_changed == 1 && found >= 0 )) && echo "Updated pool staging entry to '${new_spec}'."
  pelago_check_staging_zfs_tuning "${bpath}"
}

pelago_pool_stage_remove_main() {
  local pname="" bpath="" skip_flush=0
  while (( $# > 0 )); do
    case "$1" in
      --skip-flush) skip_flush=1 ;;
      --help|-h)
        echo "Usage: sudo pelago pool stage-remove <pool> <path> [--skip-flush]"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for pool stage-remove." >&2
        return 1
        ;;
      *)
        if [[ -z "${pname}" ]]; then pname="$1"; elif [[ -z "${bpath}" ]]; then bpath="$1"; else echo "ERROR: Unexpected arg '$1'." >&2; return 1; fi
        ;;
    esac
    shift
  done
  [[ -n "${pname}" && -n "${bpath}" ]] || { echo "Usage: sudo pelago pool stage-remove <pool> <path> [--skip-flush]" >&2; return 1; }
  pelago_load_pool "${pname}" || return 1
  bpath="$(realpath -m "${bpath}")"
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${POOL_CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${POOL_CONF_FILE}." >&2
    return 1
  fi

  local e updated=() found=0
  for e in "${POOL_STAGING_PATHS[@]}"; do
    pelago_split_stage_entry "${e}" || continue
    if [[ "${PELAGO_STAGE_PATH}" == "${bpath}" ]]; then
      found=1
    else
      updated+=("${e}")
    fi
  done
  if (( found == 0 )); then
    echo "ERROR: '${bpath}' is not in POOL_STAGING_PATHS for pool '${POOL_NAME}'." >&2
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would remove '${bpath}' from POOL_STAGING_PATHS in ${POOL_CONF_FILE}."
    local v
    while IFS= read -r v; do
      [[ -n "${v}" ]] || continue
      pelago_load_vault "${v}" || continue
      if (( POOL_STAGING_ACTIVE == 1 )); then
        (( skip_flush == 0 )) && pelago_sim_log "Would flush remaining units from '${bpath}/${BRANCH_SUBDIR}' before detaching vault '${v}'."
        _pelago_simulate_vault_reconcile "${v}" "" "" "" "" "" "" "" "${bpath}/${BRANCH_SUBDIR}"
      fi
    done < <(pelago_vaults_in_pool "${POOL_NAME}")
    return 0
  fi

  local v
  while IFS= read -r v; do
    [[ -n "${v}" ]] || continue
    pelago_load_vault "${v}" || continue
    if (( POOL_STAGING_ACTIVE == 1 )); then
      _pelago_flush_and_detach_stage "${v}" "${bpath}/${BRANCH_SUBDIR}" "${skip_flush}" || return 1
    fi
  done < <(pelago_vaults_in_pool "${POOL_NAME}")

  _pelago_apply_pool_staging_paths "${updated[@]}"
  while IFS= read -r v; do
    [[ -n "${v}" ]] || continue
    pelago_load_vault "${v}" || continue
    _pelago_rerender_vault_mount_unit
    if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1 && (( ${#STAGING_DIRS[@]} == 0 )); then
      setfattr -n user.mergerfs.category.create -v "${PELAGO_CREATE_POLICY}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
    fi
  done < <(pelago_vaults_in_pool "${POOL_NAME}")
  echo "Removed pool staging '${bpath}' from pool '${POOL_NAME}'."
}

pelago_stage_add_main() {
  pelago_init_paths
  local vault_hint="" bpath="" ttl="1h" min_free="" high_water="" low_water="" backfill_age="" backfill_max_pct=""
  local ttl_exp=0 mf_exp=0 hw_exp=0 lw_exp=0 bf_exp=0 bfp_exp=0
  local usage_str="Usage: sudo pelago stage-add [<vault>] <path> [--ttl <duration>] [--min-free <size>] [--high-water <pct>] [--low-water <pct>] [--backfill-age <dur>] [--backfill-max-pct <pct>]"
  while (( $# > 0 )); do
    case "$1" in
      -v|--vault) shift; vault_hint="${1:-}" ;;
      --ttl)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --ttl requires a duration (e.g. 1h, 30m, 0)." >&2; return 1; }
        shift; ttl="$1"; ttl_exp=1
        ;;
      --ttl=*) ttl="${1#*=}"; ttl_exp=1 ;;
      --min-free)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --min-free requires a size (e.g. 50G)." >&2; return 1; }
        shift; min_free="$1"; mf_exp=1
        ;;
      --min-free=*) min_free="${1#*=}"; mf_exp=1 ;;
      --high-water)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --high-water requires an integer 1..100." >&2; return 1; }
        shift; high_water="$1"; hw_exp=1
        ;;
      --high-water=*) high_water="${1#*=}"; hw_exp=1 ;;
      --low-water)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --low-water requires an integer 0..100." >&2; return 1; }
        shift; low_water="$1"; lw_exp=1
        ;;
      --low-water=*) low_water="${1#*=}"; lw_exp=1 ;;
      --backfill-age)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --backfill-age requires a duration (e.g. 7d, 0)." >&2; return 1; }
        shift; backfill_age="$1"; bf_exp=1
        ;;
      --backfill-age=*) backfill_age="${1#*=}"; bf_exp=1 ;;
      --backfill-max-pct)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --backfill-max-pct requires an integer 0..100." >&2; return 1; }
        shift; backfill_max_pct="$1"; bfp_exp=1
        ;;
      --backfill-max-pct=*) backfill_max_pct="${1#*=}"; bfp_exp=1 ;;
      --stage) ;;
      --help|-h)
        echo "${usage_str}"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for stage-add." >&2
        return 1
        ;;
      *)
        if [[ -z "${bpath}" && -d "$1" ]]; then
          bpath="$1"
        elif [[ -z "${vault_hint}" ]]; then
          vault_hint="$1"
        elif [[ -z "${bpath}" ]]; then
          bpath="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_parse_duration_seconds "${ttl}" >/dev/null || { echo "ERROR: Invalid --ttl '${ttl}'." >&2; return 1; }
  if [[ -n "${min_free}" ]]; then
    pelago_parse_size_bytes "${min_free}" >/dev/null || { echo "ERROR: Invalid --min-free '${min_free}'." >&2; return 1; }
  fi
  if [[ -n "${high_water}" ]] && { [[ ! "${high_water}" =~ ^[0-9]+$ ]] || (( high_water < 1 || high_water > 100 )); }; then
    echo "ERROR: Invalid --high-water '${high_water}' (expected 1..100)." >&2; return 1
  fi
  if [[ -n "${low_water}" ]] && { [[ ! "${low_water}" =~ ^[0-9]+$ ]] || (( low_water < 0 || low_water > 100 )); }; then
    echo "ERROR: Invalid --low-water '${low_water}' (expected 0..100)." >&2; return 1
  fi
  if [[ -n "${high_water}" && -n "${low_water}" ]] && (( low_water > high_water )); then
    echo "ERROR: --low-water (${low_water}) cannot exceed --high-water (${high_water})." >&2; return 1
  fi
  if [[ -n "${backfill_age}" ]]; then
    pelago_parse_duration_seconds "${backfill_age}" >/dev/null || { echo "ERROR: Invalid --backfill-age '${backfill_age}'." >&2; return 1; }
  fi
  if [[ -n "${backfill_max_pct}" ]] && { [[ ! "${backfill_max_pct}" =~ ^[0-9]+$ ]] || (( backfill_max_pct < 0 || backfill_max_pct > 100 )); }; then
    echo "ERROR: Invalid --backfill-max-pct '${backfill_max_pct}' (expected 0..100)." >&2; return 1
  fi
  pelago_resolve_vault "${vault_hint}" || return 1
  pelago_load_vault "${PELAGO_RESOLVED_VAULT}" || return 1

  if [[ -z "${bpath}" ]]; then
    echo "${usage_str}" >&2
    return 1
  fi
  bpath="$(realpath -m "${bpath}")"
  if [[ "${bpath}" != /* || "${bpath}" == *:* || "${bpath}" == *=* || ! -d "${bpath}" ]]; then
    echo "ERROR: '${bpath}' must be an existing directory without ':' or '='." >&2
    return 1
  fi
  if [[ "${bpath}" == "${VAULT_MOUNT}" ]]; then
    echo "ERROR: '${bpath}' cannot equal VAULT_MOUNT '${VAULT_MOUNT}'." >&2
    return 1
  fi
  if [[ -n "${DISK_MOUNT_BASE:-}" && ( "${bpath}" == "${DISK_MOUNT_BASE}" || "${bpath}" == "${DISK_MOUNT_BASE}/"* ) ]]; then
    echo "ERROR: '${bpath}' is inside pool disk base '${DISK_MOUNT_BASE}'." >&2
    return 1
  fi
  local p
  for p in "${SEED_PATHS[@]}" "${MIRROR_DESTS[@]}" "${MIRROR_ROOTS[@]}"; do
    if [[ "${p}" == "${bpath}" ]]; then
      echo "ERROR: '${bpath}' collides with SEED_PATHS or MIRROR_PATHS for vault '${VAULT_NAME}'." >&2
      return 1
    fi
  done
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${CONF_FILE}." >&2
    return 1
  fi

  local i updated=("${STAGING_PATHS[@]}") found=-1 existing_spec="" new_spec=""
  for (( i = 0; i < ${#STAGING_PATHS[@]}; i++ )); do
    pelago_split_stage_entry "${STAGING_PATHS[i]}" || continue
    if [[ "${PELAGO_STAGE_PATH}" == "${bpath}" ]]; then
      found="${i}"
      existing_spec="${STAGING_PATHS[i]}"
      break
    fi
  done

  new_spec="$(_pelago_merge_stage_spec "${bpath}" "${ttl}" "${ttl_exp}" "${min_free}" "${mf_exp}" "${high_water}" "${hw_exp}" "${low_water}" "${lw_exp}" "${backfill_age}" "${bf_exp}" "${backfill_max_pct}" "${bfp_exp}" "${existing_spec}")" || return 1

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Would set '${new_spec}' in STAGING_PATHS in ${CONF_FILE} and prepend +<${bpath}=RW (create=ff) to ${VAULT_MOUNT}."
    _pelago_simulate_vault_reconcile "${VAULT_NAME}" "" "" "" "" "" "" "${new_spec}" ""
    pelago_check_staging_zfs_tuning "${bpath}"
    return 0
  fi

  if (( found >= 0 )) && [[ "${new_spec}" == "${existing_spec}" ]]; then
    echo "Staging path '${bpath}' is already configured on vault '${VAULT_NAME}'."
    pelago_check_staging_zfs_tuning "${bpath}"
    return 0
  fi

  if (( found == -1 )); then
    updated+=("${new_spec}")
  else
    updated[found]="${new_spec}"
  fi
  _pelago_apply_staging_paths "${updated[@]}"
  _pelago_attach_stage_live "${bpath}"
  if (( found >= 0 )); then
    echo "Updated staging tier '${bpath}' (${new_spec#${bpath}:}) on vault '${VAULT_NAME}'."
  else
    echo "Attached staging tier '${bpath}=RW' (ttl=${ttl}, create=ff) to vault '${VAULT_NAME}'."
  fi
  pelago_check_staging_zfs_tuning "${bpath}"
}

pelago_stage_remove_main() {
  pelago_init_paths
  local vault_hint="" bpath="" skip_flush=0
  while (( $# > 0 )); do
    case "$1" in
      -v|--vault) shift; vault_hint="${1:-}" ;;
      --skip-flush) skip_flush=1 ;;
      --stage) ;;
      --help|-h)
        echo "Usage: sudo pelago stage-remove [<vault>] <path> [--skip-flush]"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for stage-remove." >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_hint}" && -z "${bpath}" ]]; then
          if [[ "$1" == /* || -d "$1" ]]; then
            bpath="$1"
          else
            vault_hint="$1"
          fi
        elif [[ -z "${bpath}" ]]; then
          bpath="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_resolve_vault "${vault_hint}" || return 1
  pelago_load_vault "${PELAGO_RESOLVED_VAULT}" || return 1
  if [[ -z "${bpath}" ]]; then
    echo "Usage: sudo pelago stage-remove [<vault>] <path> [--skip-flush]" >&2
    return 1
  fi
  bpath="$(realpath -m "${bpath}")"
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -ne 0 && "${PELAGO_TEST_MODE:-0}" != "1" && ! -w "${CONF_FILE}" ]]; then
    echo "ERROR: Run with sudo to modify ${CONF_FILE}." >&2
    return 1
  fi

  local e updated=() found=0
  for e in "${STAGING_PATHS[@]}"; do
    pelago_split_stage_entry "${e}" || continue
    if [[ "${PELAGO_STAGE_PATH}" == "${bpath}" ]]; then
      found=1
    else
      updated+=("${e}")
    fi
  done
  if (( found == 0 )); then
    echo "ERROR: '${bpath}' is not in STAGING_PATHS for vault '${VAULT_NAME}'." >&2
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    (( skip_flush == 0 )) && pelago_sim_log "Would flush remaining staged units from '${bpath}' into pool before removing from STAGING_PATHS in ${CONF_FILE}."
    pelago_sim_log "Would remove '${bpath}' from STAGING_PATHS in ${CONF_FILE}."
    _pelago_simulate_vault_reconcile "${VAULT_NAME}" "" "" "" "" "" "" "" "${bpath}"
    return 0
  fi

  _pelago_flush_and_detach_stage "${VAULT_NAME}" "${bpath}" "${skip_flush}" || return 1
  _pelago_apply_staging_paths "${updated[@]}"
  if findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1 && (( ${#STAGING_DIRS[@]} == 0 )); then
    setfattr -n user.mergerfs.category.create -v "${PELAGO_CREATE_POLICY}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
  fi
  echo "Detached staging tier '${bpath}' from vault '${VAULT_NAME}'."
}

pelago_stage_evict_main() {
  pelago_init_paths
  local vault_hint="" mode="default" older_raw="" older_sec=0 target_free_raw="" target_free_b=0
  local usage_str="Usage: pelago stage-evict [<vault>] [--all | --older-than <duration> | --target-free <size>] [--simulate|--dry-run]"
  while (( $# > 0 )); do
    case "$1" in
      -v|--vault) shift; vault_hint="${1:-}" ;;
      --all)
        [[ "${mode}" == "default" ]] || { echo "ERROR: --all, --older-than, and --target-free are mutually exclusive." >&2; return 1; }
        mode="all"
        ;;
      --older-than)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --older-than requires a duration." >&2; return 1; }
        [[ "${mode}" == "default" ]] || { echo "ERROR: --all, --older-than, and --target-free are mutually exclusive." >&2; return 1; }
        shift; older_raw="$1"; mode="older"
        ;;
      --older-than=*)
        [[ "${mode}" == "default" ]] || { echo "ERROR: --all, --older-than, and --target-free are mutually exclusive." >&2; return 1; }
        older_raw="${1#*=}"; mode="older"
        ;;
      --target-free)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: --target-free requires a size (e.g. 100G)." >&2; return 1; }
        [[ "${mode}" == "default" ]] || { echo "ERROR: --all, --older-than, and --target-free are mutually exclusive." >&2; return 1; }
        shift; target_free_raw="$1"; mode="target"
        ;;
      --target-free=*)
        [[ "${mode}" == "default" ]] || { echo "ERROR: --all, --older-than, and --target-free are mutually exclusive." >&2; return 1; }
        target_free_raw="${1#*=}"; mode="target"
        ;;
      --simulate|--dry-run) export PELAGO_SIMULATE=1 ;;
      --help|-h)
        echo "${usage_str}"
        return 0
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for stage-evict." >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_hint}" ]]; then
          vault_hint="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  if [[ "${mode}" == "older" ]]; then
    older_sec="$(pelago_parse_duration_seconds "${older_raw}")" || { echo "ERROR: Invalid --older-than '${older_raw}'." >&2; return 1; }
  elif [[ "${mode}" == "target" ]]; then
    target_free_b="$(pelago_parse_size_bytes "${target_free_raw}")" || { echo "ERROR: Invalid --target-free '${target_free_raw}'." >&2; return 1; }
  fi

  pelago_resolve_vault "${vault_hint}" || return 1
  pelago_load_vault "${PELAGO_RESOLVED_VAULT}" || return 1

  if (( ${#STAGING_DIRS[@]} == 0 )); then
    echo "Vault '${VAULT_NAME}' has no staging tiers configured."
    return 0
  fi
  if (( REPLICATION < 1 )); then
    echo "ERROR: Cannot evict staging for vault '${VAULT_NAME}' with REPLICATION=${REPLICATION} (files on staging require rebalance/flush to HDDs)." >&2
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    mkdir -p "${STATE_DIR}" 2>/dev/null || true
    exec 9>"${STATE_DIR}/rebalance.lock"
    if ! flock -w 10 9; then
      exec 9>&- 2>/dev/null || true
      echo "ERROR: Reconciler lock is currently held for vault '${VAULT_NAME}'." >&2
      return 1
    fi
    if [[ -n "${DISK_POOL:-}" && "${PELAGO_HOLD_POOL_LOCK:-0}" != "1" ]]; then
      local pl_file
      pl_file="$(pelago_pool_lock_file "${DISK_POOL}")"
      [[ -e "${pl_file}" ]] || ( umask 000; : > "${pl_file}" ) 2>/dev/null || true
      exec 8>"${pl_file}" 2>/dev/null || { pl_file="/tmp/pelago-pool-${DISK_POOL}.lock"; ( umask 000; : > "${pl_file}" ) 2>/dev/null || true; exec 8>"${pl_file}"; }
      if ! flock -w 10 8; then
        exec 8>&- 9>&- 2>/dev/null || true
        echo "ERROR: Pool lock '${DISK_POOL}' is currently busy." >&2
        return 1
      fi
    fi
  fi

  _ev_release_locks() {
    if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      exec 8>&- 9>&- 2>/dev/null || true
    fi
  }

  pelago_scan_rw_branches || { _ev_release_locks; return 1; }
  pelago_scan_ro_branches
  local eff_r=1 max_r
  (( REPLICATION > 1 )) && eff_r="${REPLICATION}"
  max_r=$(( ${#RW_BRANCHES[@]} + ${#RO_BRANCHES[@]} ))
  if (( max_r == 0 )); then
    echo "ERROR: No active RW or RO pool branches found for vault '${VAULT_NAME}'; refusing stage-evict." >&2
    _ev_release_locks
    return 1
  fi
  (( eff_r > max_r )) && eff_r="${max_r}"

  local now_ep evicted_cnt=0 evicted_bytes=0 skipped_cnt=0
  now_ep="$(date +%s)"
  [[ "${PELAGO_TEST_MODE:-0}" == "1" && "${PELAGO_TEST_NOW:-}" =~ ^[0-9]+$ ]] && now_ep="${PELAGO_TEST_NOW}"

  local s_idx
  for (( s_idx = 0; s_idx < ${#STAGING_DIRS[@]}; s_idx++ )); do
    local s_dir="${STAGING_DIRS[s_idx]}"
    local s_root="${STAGING_ROOTS[s_idx]:-${s_dir}}"
    local s_ttl="${STAGING_TTLS[s_idx]}"
    local eff_mf_b="${STAGING_MINFREE_B[s_idx]:-0}"
    local eff_hw_pct="${STAGING_HW_PCT[s_idx]:-${STAGING_HIGH_WATER_PCT:-75}}"
    local eff_lw_pct="${STAGING_LW_PCT[s_idx]:-${STAGING_LOW_WATER_PCT:-65}}"
    [[ -d "${s_dir}" ]] || continue

    pelago_stage_catalog_load "${s_dir}"
    local cat_dirty=0 tier_evicted=0

    # Count un-cataloged files so operator sees how many pending/un-backed files are protected
    local uf_sz uf_mt uf_rel
    while IFS=$'\t' read -r -d '' uf_sz uf_mt uf_rel; do
      [[ -n "${uf_rel}" ]] || continue
      if [[ "${STAGE_CAT_ALIVE[${uf_rel}]:-0}" != "1" ]]; then
        skipped_cnt=$(( skipped_cnt + 1 ))
      fi
    done < <(pelago_scan_files_in_root "${s_dir}")

    local dfs s_total=0 s_avail=0 s_used_pct=0 freed_on_tier=0
    dfs="$(pelago_staging_df_bytes "${s_dir}" "${s_root}")"
    s_total="${dfs%% *}"
    s_avail="${dfs##* }"
    [[ "${s_total:-}" =~ ^[0-9]+$ ]] || s_total=0
    [[ "${s_avail:-}" =~ ^[0-9]+$ ]] || s_avail=0
    (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))

    local evict_for_space=0
    if [[ "${mode}" == "default" ]] && (( s_total > 0 && ( s_used_pct >= eff_hw_pct || s_avail < eff_mf_b ) )); then
      evict_for_space=1
    fi

    local cands=() ck mt sy
    for ck in "${STAGE_CAT_KEYS[@]}"; do
      [[ "${STAGE_CAT_ALIVE[${ck}]:-0}" == "1" && -f "${s_dir}/${ck}" ]] || continue
      mt="$(stat -c '%Y' "${s_dir}/${ck}" 2>/dev/null || echo "${now_ep}")"
      sy="${STAGE_CAT_SYNCED[${ck}]:-0}"
      cands+=("${mt}"$'\t'"${sy}"$'\t'"${ck}")
    done
    (( ${#cands[@]} > 0 )) || continue

    local sorted_cands=() cline
    mapfile -t sorted_cands < <(printf '%s\n' "${cands[@]}" | sort -n -k1,1 -k2,2)

    for cline in "${sorted_cands[@]}"; do
      IFS=$'\t' read -r mt sy ck <<< "${cline}"
      [[ -n "${ck}" && -f "${s_dir}/${ck}" ]] || continue
      local age=$(( now_ep - mt ))
      (( age < 0 )) && age=0

      case "${mode}" in
        all) ;;
        older)
          (( age >= older_sec )) || continue
          ;;
        target)
          (( s_avail < target_free_b )) || break
          ;;
        default)
          if (( evict_for_space == 1 )) && (( s_used_pct < eff_hw_pct && s_used_pct <= eff_lw_pct && s_avail >= eff_mf_b )); then
            evict_for_space=0
          fi
          (( age >= s_ttl || evict_for_space == 1 )) || continue
          ;;
      esac

      local cur_sz cur_mt
      cur_sz="$(stat -c '%s' "${s_dir}/${ck}" 2>/dev/null || echo 0)"
      cur_mt="$(stat -c '%Y' "${s_dir}/${ck}" 2>/dev/null || echo 0)"
      if [[ "${cur_sz}" != "${STAGE_CAT_SIZE[${ck}]:-}" || "${cur_mt}" != "${STAGE_CAT_MTIME[${ck}]:-}" ]]; then
        skipped_cnt=$(( skipped_cnt + 1 ))
        continue
      fi
      if [[ "${PELAGO_SIMULATE:-0}" != "1" ]] && pelago_staging_file_has_open_writer "${s_dir}/${ck}"; then
        skipped_cnt=$(( skipped_cnt + 1 ))
        continue
      fi

      local live_cnt=0 br hsz hmt
      for br in "${RW_BRANCHES[@]}" "${RO_BRANCHES[@]}"; do
        [[ -f "${br}/${ck}" ]] || continue
        hsz="$(stat -c '%s' "${br}/${ck}" 2>/dev/null || echo -1)"
        hmt="$(stat -c '%Y' "${br}/${ck}" 2>/dev/null || echo -1)"
        (( hsz == cur_sz && hmt >= cur_mt )) && live_cnt=$(( live_cnt + 1 ))
      done
      if (( live_cnt < eff_r || live_cnt < 1 )); then
        echo "WARN: Skipping ${s_dir}:${ck} (live HDD copies=${live_cnt} < required=${eff_r})." >&2
        skipped_cnt=$(( skipped_cnt + 1 ))
        continue
      fi

      if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
        echo "[SIMULATE] Would evict ${s_dir}:${ck} ($(pelago_format_human_bytes "${cur_sz}"), age=${age}s, ${live_cnt} live HDD replica(s))"
      else
        rm -f "${s_dir}/${ck}" || { skipped_cnt=$(( skipped_cnt + 1 )); continue; }
        STAGE_CAT_ALIVE["${ck}"]=0
        cat_dirty=1
        echo "[STAGE-EVICT] Evicted ${s_dir}:${ck} ($(pelago_format_human_bytes "${cur_sz}"), age=${age}s, ${live_cnt} live HDD replica(s))"
      fi
      evicted_cnt=$(( evicted_cnt + 1 ))
      evicted_bytes=$(( evicted_bytes + cur_sz ))
      tier_evicted=$(( tier_evicted + 1 ))
      s_avail=$(( s_avail + cur_sz ))
      (( s_total > 0 )) && s_used_pct=$(( (s_total - s_avail) * 100 / s_total ))
    done

    if (( cat_dirty == 1 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      pelago_stage_catalog_save "${s_dir}" || true
    fi
    if (( tier_evicted > 0 )) && [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
      find "${s_dir}" -mindepth 1 -depth -type d -not -name '.scratch' -not -name '.temp' -not -path '*/.scratch/*' -not -path '*/.temp/*' -empty -delete 2>/dev/null || true
    fi
  done

  _ev_release_locks
  echo "Stage evict summary (${VAULT_NAME}): evicted ${evicted_cnt} file(s) ($(pelago_format_human_bytes "${evicted_bytes}")), skipped ${skipped_cnt} un-backed/busy file(s)."
}
