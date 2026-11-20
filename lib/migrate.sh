# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/migrate.sh — Split-level aware zero-downtime data migration
# ==============================================================================

pelago_migrate_usage() {
  cat <<EOF
Usage: pelago migrate [<vault>] [--start-background | --status | --help]

Drains items from MIGRATION_SOURCES configured for <vault> into the unified
mergerfs vault while respecting COLOCATE_DEPTH, COLOCATE_RULES, INCLUDE_GLOB,
and EXCLUDE_GLOB, then runs executable hooks in post-drain.d/.

Options:
  --start-background   Launch inside a detached screen session ('pelago-migrate-<vault>')
  --status             Display active migration session status and recent logs
  --help, -h           Show this help text
EOF
}

pelago_migrate_main() {
  local vault_arg=""
  local action="run"

  while (( $# > 0 )); do
    case "$1" in
      --help|-h)
        pelago_migrate_usage
        return 0
        ;;
      --status)
        action="status"
        ;;
      --start-background)
        action="background"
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
        echo "Unknown option for migrate: $1" >&2
        pelago_migrate_usage >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_arg}" ]]; then
          vault_arg="$1"
        else
          echo "Unexpected argument: $1" >&2
          pelago_migrate_usage >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  pelago_load_vault "${vault_arg}" || return 1

  # Drop privileges from root to VAULT_USER when all migration sources are accessible by VAULT_USER
  # so state/locks, screen sessions, destination folders, and hooks belong to VAULT_USER.
  if [[ "${PELAGO_SIMULATE:-0}" != "1" && "${EUID}" -eq 0 && "${VAULT_USER}" != "root" && "${PELAGO_PRIV_DROPPED:-0}" != "1" ]]; then
    if id "${VAULT_USER}" >/dev/null 2>&1 && command -v runuser >/dev/null 2>&1; then
      local can_drop=1 s_spec s_dir
      for s_spec in "${MIGRATION_SOURCES[@]}"; do
        s_dir="${s_spec%:*}"
        if [[ -d "${s_dir}" ]] && ! runuser -u "${VAULT_USER}" -- test -r "${s_dir}" -a -w "${s_dir}" 2>/dev/null; then
          can_drop=0
          break
        fi
      done
      if (( can_drop == 1 )); then
        local cli_bin="${PELAGO_BIN:-/usr/bin/pelago}"
        local fwd_args=("migrate" "${VAULT_NAME}")
        if [[ "${action}" == "status" ]]; then
          fwd_args+=("--status")
        elif [[ "${action}" == "background" ]]; then
          fwd_args+=("--start-background")
        fi
        exec env PELAGO_PRIV_DROPPED=1 \
          PELAGO_CONF="${CONF_FILE}" \
          PELAGO_CONF_DIR="${PELAGO_CONF_DIR}" \
          PELAGO_POOL_DIR="${PELAGO_POOL_DIR:-}" \
          PELAGO_LIB_DIR="${PELAGO_LIB_DIR}" \
          PELAGO_SHARE_DIR="${PELAGO_SHARE_DIR}" \
          PELAGO_STATE_DIR="${PELAGO_STATE_DIR:-}" \
          PELAGO_TEST_MODE="${PELAGO_TEST_MODE:-0}" \
          PELAGO_TEST_BRANCHES="${PELAGO_TEST_BRANCHES:-}" \
          PELAGO_ALLOW_UNMOUNTED_TEST="${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" \
          runuser -u "${VAULT_USER}" -g "${VAULT_GROUP}" -- "${cli_bin}" "${fwd_args[@]}"
      fi
    fi
  fi

  if [[ "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    mkdir -p "${STATE_DIR}" "${STATE_DIR}/locks" 2>/dev/null || true
    if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" ]]; then
      chown -R "${VAULT_USER}:${VAULT_GROUP}" "${STATE_DIR}" 2>/dev/null || true
    fi
  fi
  local log_file="${STATE_DIR}/migration.log"
  local lock_file="${STATE_DIR}/migrate.lock"
  local session_name="pelago-migrate-${VAULT_NAME}"

  local min_avail_bytes
  if [[ -n "${MIN_FREE_BYTES:-}" ]]; then
    min_avail_bytes="${MIN_FREE_BYTES}"
  else
    min_avail_bytes=$(( MIN_FREE_GIB * 1024 * 1024 * 1024 ))
  fi

  if [[ "${action}" == "status" ]]; then
    local screen_out=""
    if command -v screen >/dev/null 2>&1; then
      screen_out="$(screen -list 2>/dev/null || true)"
    fi
    if grep -Eq "\\.${session_name}[[:space:]]" <<< "${screen_out}"; then
      echo "Migration screen session '${session_name}' is RUNNING."
    else
      echo "No '${session_name}' screen session is currently running."
    fi
    echo "Log file: ${log_file}"
    if [[ -f "${log_file}" ]]; then
      echo "--- Recent log entries ---"
      tail -n 15 "${log_file}"
    fi
    return 0
  fi

  if [[ "${action}" == "background" ]]; then
    if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
      pelago_sim_log "Would start background migration in screen session '${session_name}'."
      return 0
    fi
    local screen_out=""
    if command -v screen >/dev/null 2>&1; then
      screen_out="$(screen -list 2>/dev/null || true)"
    fi
    if grep -Eq "\\.${session_name}[[:space:]]" <<< "${screen_out}"; then
      echo "Migration screen session '${session_name}' is already running."
      echo "Attach with: screen -r ${session_name}   |   Tail log: tail -f ${log_file}"
      return 0
    fi
    local cli_bin="${PELAGO_BIN:-/usr/bin/pelago}"
    screen -dmS "${session_name}" "${cli_bin}" migrate "${VAULT_NAME}"
    sleep 1
    echo "Started background migration in screen session '${session_name}'."
    echo "  View live log:    tail -f ${log_file}"
    echo "  Check status:     pelago migrate ${VAULT_NAME} --status"
    echo "  Attach session:   screen -r ${session_name}"
    return 0
  fi

  local fstype
  fstype="$(findmnt -rn -o FSTYPE "${VAULT_MOUNT}" 2>/dev/null || true)"
  if [[ "${fstype}" != "fuse.mergerfs" && "${PELAGO_TEST_MODE:-0}" != "1" && "${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" != "1" ]]; then
    echo "ERROR: ${VAULT_MOUNT} is not mounted as fuse.mergerfs (got '${fstype}'). Run 'sudo pelago setup ${VAULT_NAME}' first." >&2
    return 1
  fi

  if (( ${#MIGRATION_SOURCES[@]} == 0 )); then
    echo "No MIGRATION_SOURCES configured in ${CONF_FILE}; nothing to migrate."
    return 0
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    local sim_mig_cnt=0 sim_mig_bytes=0 src_spec sdir utype usize urel
    for src_spec in "${MIGRATION_SOURCES[@]}"; do
      if [[ "${src_spec}" == *:* ]]; then
        sdir="${src_spec%:*}"
      else
        sdir="${src_spec}"
      fi
      [[ -d "${sdir}" ]] || { pelago_sim_log "Source missing/unmounted: ${sdir}"; continue; }
      while IFS=$'\t' read -r -d '' utype usize urel; do
        if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${sdir}/${urel}"; then
          continue
        fi
        pelago_sim_log "Would migrate ${utype} ${sdir}/${urel} ($(pelago_format_bytes "${usize}")) -> ${VAULT_MOUNT}/${urel}"
        sim_mig_cnt=$(( sim_mig_cnt + 1 ))
        sim_mig_bytes=$(( sim_mig_bytes + usize ))
      done < <(pelago_scan_units_in_root "${sdir}")
    done
    echo ""
    echo "=== Simulation Summary (${VAULT_NAME} migrate) ==="
    echo "  Eligible units : ${sim_mig_cnt} unit(s) ($(pelago_format_bytes "${sim_mig_bytes}"))"
    return 0
  fi

  exec 9>"${lock_file}"
  if ! flock -n 9; then
    echo "Another instance of pelago migrate (${VAULT_NAME}) is already running." >&2
    return 1
  fi

  _mig_log() {
    local msg="[$(date '+%Y-%m-%d %H:%M:%S')] $*"
    echo "${msg}" | tee -a "${log_file}"
  }

  _mig_check_space() {
    local needed_bytes="$1"
    local max_branch_avail=0
    if pelago_scan_rw_branches; then
      local i
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        if (( BRANCH_AVAIL[i] > max_branch_avail )); then
          max_branch_avail="${BRANCH_AVAIL[i]}"
        fi
      done
    else
      max_branch_avail="$(df -PB1 "${VAULT_MOUNT}" | awk 'NR==2 {print $4}')"
    fi

    if (( max_branch_avail < needed_bytes + min_avail_bytes )); then
      return 1
    fi
    return 0
  }

  _mig_single_unit() {
    local worker_tag="$1"
    local src_root="$2"
    local utype="$3"
    local usize="$4"
    local urel="$5"

    local src_path="${src_root}/${urel}"
    [[ -e "${src_path}" ]] || return 0

    local lock_key
    lock_key="$(printf '%s\0%s' "${src_root}" "${urel}" | sha256sum | cut -c1-20)"
    local unit_lock="${STATE_DIR}/locks/mig-${lock_key}.lock"

    (
      exec 8>"${unit_lock}"
      flock -n 8 || exit 11

      if [[ ! -e "${src_path}" ]]; then
        rm -f "${unit_lock}" 2>/dev/null || true
        exit 11
      fi

      if [[ "${utype}" == "dir" ]] && pelago_dir_has_excluded_files "${src_path}"; then
        rm -f "${unit_lock}" 2>/dev/null || true
        exit 11
      fi

      if ! _mig_check_space "${usize}"; then
        _mig_log "[${worker_tag}] STOP: ${VAULT_MOUNT} reached capacity floor (${MIN_FREE_GIB} GiB min free). Skipping ${urel}."
        rm -f "${unit_lock}" 2>/dev/null || true
        exit 42
      fi

      _mig_log "[${worker_tag}] START (${utype}): ${src_path} ($(awk "BEGIN {printf \"%.2f MiB\", ${usize}/(1024^2)}")) -> ${VAULT_MOUNT}/${urel}"
      local t0 t1
      t0="$(date +%s)"

      local rel_parent
      rel_parent="$(dirname "${urel}")"

      # Allocate root-level staging directory so mspmfs/mfs selects the branch with most free space
      local dst_br="" dst_idx=-1
      local token="mig-$(date +%s)-${BASHPID}-${RANDOM}"
      local stage_name=".pelago-mig.${token}"
      if [[ "${PELAGO_TEST_MODE:-0}" != "1" && "${fstype}" == "fuse.mergerfs" ]] && pelago_scan_rw_branches; then
        mkdir "${VAULT_MOUNT}/${stage_name}"
        local i
        for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
          if [[ -d "${RW_BRANCHES[i]}/${stage_name}" ]]; then
            dst_br="${RW_BRANCHES[i]}"
            dst_idx="${i}"
            break
          fi
        done
      elif pelago_scan_rw_branches; then
        local max_i=0 i
        for (( i = 1; i < ${#RW_BRANCHES[@]}; i++ )); do
          if (( BRANCH_AVAIL[i] > BRANCH_AVAIL[max_i] )); then
            max_i="${i}"
          fi
        done
        dst_br="${RW_BRANCHES[max_i]}"
        dst_idx="${max_i}"
        mkdir -p "${dst_br}/${stage_name}"
      fi

      if [[ -z "${dst_br}" ]]; then
        _mig_log "[${worker_tag}] ERROR: Could not allocate staging dir for ${urel}."
        rm -f "${unit_lock}" 2>/dev/null || true
        exit 1
      fi

      if (( dst_idx >= 0 && BRANCH_AVAIL[dst_idx] < usize + min_avail_bytes )); then
        rmdir "${dst_br}/${stage_name}" 2>/dev/null || rm -rf "${dst_br}/${stage_name}"
        _mig_log "[${worker_tag}] STOP: Selected branch lacks space + safety floor (${MIN_FREE_GIB} GiB min free). Skipping ${urel}."
        rm -f "${unit_lock}" 2>/dev/null || true
        exit 42
      fi

      if [[ "${utype}" == "file" ]]; then
        local src_meta_before src_meta_after rsync_rc=0 dst_sz
        src_meta_before="$(stat -c '%s:%Y' "${src_path}" 2>/dev/null || echo "missing")"
        rsync -aW --inplace --fsync "${src_path}" "${dst_br}/${stage_name}/payload" || rsync_rc=$?
        if (( rsync_rc != 0 )); then
          rm -rf "${dst_br}/${stage_name}"
          rm -f "${unit_lock}" 2>/dev/null || true
          if (( rsync_rc == 23 || rsync_rc == 24 )); then
            exit 11
          fi
          exit 1
        fi
        src_meta_after="$(stat -c '%s:%Y' "${src_path}" 2>/dev/null || echo "missing")"
        if [[ "${src_meta_before}" == "missing" || "${src_meta_before}" != "${src_meta_after}" ]]; then
          rm -rf "${dst_br}/${stage_name}"
          rm -f "${unit_lock}" 2>/dev/null || true
          exit 11
        fi
        dst_sz="$(stat -c '%s' "${dst_br}/${stage_name}/payload" 2>/dev/null || echo 0)"
        if (( dst_sz != usize )); then
          _mig_log "[${worker_tag}] ERROR: File size mismatch migrating ${urel} (${dst_sz} != ${usize})."
          rm -rf "${dst_br}/${stage_name}"
          rm -f "${unit_lock}" 2>/dev/null || true
          exit 1
        fi
        if [[ "${rel_parent}" != "." ]]; then
          mkdir -p "${dst_br}/${rel_parent}"
          if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" ]]; then
            chown "${VAULT_USER}:${VAULT_GROUP}" "${dst_br}/${rel_parent}" 2>/dev/null || true
          fi
        fi
        if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" ]]; then
          chown "${VAULT_USER}:${VAULT_GROUP}" "${dst_br}/${stage_name}/payload" 2>/dev/null || true
        fi
        mv -f "${dst_br}/${stage_name}/payload" "${dst_br}/${urel}"
        rmdir "${dst_br}/${stage_name}" 2>/dev/null || rm -rf "${dst_br}/${stage_name}"
        if [[ "$(stat -c '%s:%Y' "${src_path}" 2>/dev/null || echo "changed")" == "${src_meta_before}" ]]; then
          rm -f "${src_path}"
        fi
      else
        local src_state_before src_state_after src_tree dst_tree rsync_rc=0
        src_state_before="$(pelago_dir_source_state_digest "${src_path}")"
        rsync -aW --inplace --fsync "${src_path}/" "${dst_br}/${stage_name}/" || rsync_rc=$?
        if (( rsync_rc != 0 )); then
          rm -rf "${dst_br}/${stage_name}"
          rm -f "${unit_lock}" 2>/dev/null || true
          if (( rsync_rc == 23 || rsync_rc == 24 )); then
            exit 11
          fi
          exit 1
        fi
        src_state_after="$(pelago_dir_source_state_digest "${src_path}")"
        if [[ "${src_state_before}" != "${src_state_after}" ]] || pelago_dir_has_excluded_files "${src_path}"; then
          rm -rf "${dst_br}/${stage_name}"
          rm -f "${unit_lock}" 2>/dev/null || true
          exit 11
        fi
        src_tree="$(pelago_dir_tree_digest "${src_path}")"
        dst_tree="$(pelago_dir_tree_digest "${dst_br}/${stage_name}")"
        if [[ "${src_tree}" == "missing" || "${src_tree}" != "${dst_tree}" ]]; then
          _mig_log "[${worker_tag}] ERROR: Integrity mismatch migrating ${urel} (${src_tree} != ${dst_tree})."
          rm -rf "${dst_br}/${stage_name}"
          rm -f "${unit_lock}" 2>/dev/null || true
          exit 1
        fi

        if [[ "${rel_parent}" != "." ]]; then
          mkdir -p "${dst_br}/${rel_parent}"
          if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" ]]; then
            chown "${VAULT_USER}:${VAULT_GROUP}" "${dst_br}/${rel_parent}" 2>/dev/null || true
          fi
        fi
        if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" ]]; then
          chown -R "${VAULT_USER}:${VAULT_GROUP}" "${dst_br}/${stage_name}" 2>/dev/null || true
        fi
        if [[ -d "${dst_br}/${urel}" ]]; then
          find "${dst_br}/${urel}" -depth -type d -empty -delete 2>/dev/null || true
        fi
        if [[ -d "${dst_br}/${urel}" ]]; then
          rsync -aW -u --fsync "${dst_br}/${stage_name}/" "${dst_br}/${urel}/"
          rm -rf "${dst_br}/${stage_name}"
        else
          mv -T "${dst_br}/${stage_name}" "${dst_br}/${urel}"
        fi
        pelago_safe_remove_copied_tree "${src_path}" "${dst_br}/${urel}"
      fi

      t1="$(date +%s)"
      local elapsed=$(( t1 - t0 ))
      if (( elapsed == 0 )); then
        elapsed=1
      fi
      local mbps=$(( (usize / 1024 / 1024) / elapsed ))
      _mig_log "[${worker_tag}] DONE:  ${urel} in ${elapsed}s (~${mbps} MiB/s)"
      rm -f "${unit_lock}" 2>/dev/null || true
    )
    return $?
  }

  _mig_worker_loop() {
    local worker_tag="$1"
    local src_dir="$2"

    if [[ ! -d "${src_dir}" ]]; then
      _mig_log "[${worker_tag}] Source directory ${src_dir} does not exist; skipping."
      return 0
    fi

    _mig_log "[${worker_tag}] Worker started for ${src_dir}"
    local stalled_passes=0
    while true; do
      local units=()
      local rec
      while IFS= read -r -d '' rec; do
        units+=("${rec}")
      done < <(pelago_scan_units_in_root "${src_dir}")

      if (( ${#units[@]} == 0 )); then
        _mig_log "[${worker_tag}] No eligible units remaining in ${src_dir}."
        break
      fi

      local progressed=0 saw_busy=0 had_err=0 utype usize urel
      for rec in "${units[@]}"; do
        IFS=$'\t' read -r utype usize urel <<< "${rec}"
        local rc=0
        _mig_single_unit "${worker_tag}" "${src_dir}" "${utype}" "${usize}" "${urel}" || rc=$?
        if (( rc == 0 )); then
          progressed=1
        elif (( rc == 11 )); then
          saw_busy=1
          continue
        elif (( rc == 42 )); then
          _mig_log "[${worker_tag}] Exiting worker cleanly due to vault capacity floor."
          return 0
        else
          had_err=1
          _mig_log "[${worker_tag}] ERROR (rc=${rc}) migrating ${urel}."
        fi
      done

      if (( progressed == 1 )); then
        stalled_passes=0
      else
        if (( had_err == 1 && saw_busy == 0 )); then
          stalled_passes=$(( stalled_passes + 1 ))
          if (( stalled_passes >= 3 )); then
            _mig_log "[${worker_tag}] Stopping worker after ${stalled_passes} consecutive failed attempts with no progress."
            return 1
          fi
        elif (( saw_busy == 1 )); then
          stalled_passes=$(( stalled_passes + 1 ))
          if (( stalled_passes >= 10 && ${#MIGRATION_SOURCES[@]} == 1 )) && [[ "${MIGRATION_SOURCES[0]}" != *:* || "${MIGRATION_SOURCES[0]##*:}" == "1" ]]; then
            _mig_log "[${worker_tag}] Deferring busy in-flight source unit(s) after ${stalled_passes} checks."
            return 0
          fi
        fi
        sleep 2
      fi
    done
  }

  _mig_run_post_drain_hooks() {
    local sdir="$1"
    declare -A hook_map=()
    local hdir hfile hname
    for hdir in "${PELAGO_SHARE_DIR}/hooks/post-drain.d" "/etc/pelago/hooks/post-drain.d"; do
      [[ -d "${hdir}" ]] || continue
      shopt -s nullglob
      for hfile in "${hdir}"/*; do
        [[ -f "${hfile}" && -x "${hfile}" ]] || continue
        hname="$(basename "${hfile}")"
        hook_map["${hname}"]="${hfile}"
      done
      shopt -u nullglob
    done

    (( ${#hook_map[@]} > 0 )) || return 0
    local sorted_names=()
    IFS=$'\n' read -r -d '' -a sorted_names < <(printf '%s\n' "${!hook_map[@]}" | sort && printf '\0') || true

    for hname in "${sorted_names[@]}"; do
      PELAGO_VAULT="${VAULT_NAME}" \
      PELAGO_CONF_FILE="${CONF_FILE}" \
      PELAGO_SOURCE_DIR="${sdir}" \
      PELAGO_VAULT_MOUNT="${VAULT_MOUNT}" \
      PELAGO_LOG_FILE="${log_file}" \
      "${hook_map[${hname}]}" "${sdir}" || _mig_log "[HOOK] Warning: ${hname} exited non-zero for ${sdir}"
    done
  }

  _mig_log "=================================================================="
  _mig_log "Starting Pelago Migration [${VAULT_NAME}] -> ${VAULT_MOUNT}"

  if pelago_scan_rw_branches; then
    local br orphan
    for br in "${RW_BRANCHES[@]}"; do
      while IFS= read -r -d '' orphan; do
        _mig_log "[RECOVERY] Removing interrupted migration staging path: ${orphan}"
        rm -rf "${orphan}"
      done < <(find "${br}" -maxdepth 1 -name '.pelago-mig.*' -print0 2>/dev/null)
    done
    pelago_sync_spanning_dirs
  fi

  local src_spec sdir streams
  for src_spec in "${MIGRATION_SOURCES[@]}"; do
    if [[ "${src_spec}" == *:* ]]; then
      sdir="${src_spec%:*}"
    else
      sdir="${src_spec}"
    fi
    if [[ -d "${sdir}" ]]; then
      local init_cnt
      init_cnt="$(pelago_scan_units_in_root "${sdir}" | tr -cd '\0' | wc -c)"
      _mig_log "Initial ${sdir} eligible unit count: ${init_cnt}"
    fi
  done
  _mig_log "=================================================================="

  local worker_pids=()
  for src_spec in "${MIGRATION_SOURCES[@]}"; do
    if [[ "${src_spec}" == *:* ]]; then
      sdir="${src_spec%:*}"
      streams="${src_spec##*:}"
    else
      sdir="${src_spec}"
      streams=1
    fi
    [[ "${streams}" =~ ^[0-9]+$ ]] && (( streams >= 1 )) || streams=1
    local tag_base
    tag_base="$(basename "$(dirname "${sdir}")")-$(basename "${sdir}")"
    local i
    for (( i = 1; i <= streams; i++ )); do
      _mig_worker_loop "${tag_base}-${i}" "${sdir}" &
      worker_pids+=("$!")
      if (( streams > 1 )); then
        sleep 1
      fi
    done
  done

  local pid
  for pid in "${worker_pids[@]}"; do
    wait "${pid}" || true
  done

  for src_spec in "${MIGRATION_SOURCES[@]}"; do
    sdir="${src_spec%:*}"
    _mig_run_post_drain_hooks "${sdir}"
  done

  _mig_log "=================================================================="
  _mig_log "Migration pass finished for '${VAULT_NAME}'. Run 'pelago status ${VAULT_NAME}' to inspect."
  _mig_log "=================================================================="
}
