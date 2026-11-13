# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/rebalance.sh — Split-level aware free-space equalizer
# ==============================================================================

pelago_format_bytes() {
  local b="$1"
  local abs_b="${b#-}"
  if (( abs_b >= 1024 * 1024 * 1024 )); then
    awk "BEGIN {printf \"%.2f GiB\", ${b} / (1024^3)}"
  else
    awk "BEGIN {printf \"%.2f MiB\", ${b} / (1024^2)}"
  fi
}

pelago_rebalance_usage() {
  cat <<EOF
Usage: pelago rebalance [<vault>] [--plan | --status | --once | --sync-dirs | --help]

Equalizes free space across active RW mergerfs branches while preserving
configured folder split-level granularity (COLOCATE_DEPTH & COLOCATE_RULES).

Options:
  (no args)     Run consolidation, spanning-dir sync, and rebalance loop until balanced
  --once        Perform spanning-dir sync, consolidation, and at most 1 unit rebalance move
  --sync-dirs   Mirror spanning directories across all active RW branches, then exit
  --plan        Calculate and display current free-space spread and water-filling target
  --status      Show balance plan, systemd timer/service status, in-flight transfer, and logs
  --help, -h    Show this help text
EOF
}

pelago_rebalance_main() {
  local vault_arg=""
  local mode="loop"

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
      -v|--vault)
        shift
        vault_arg="${1:-}"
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

  # Drop privileges from root to VAULT_USER for active mutations so branch ownership
  # and state/lock files always belong to VAULT_USER.
  if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" && "${PELAGO_PRIV_DROPPED:-0}" != "1" ]]; then
    if [[ "${mode}" == "loop" || "${mode}" == "once" || "${mode}" == "sync-dirs" ]]; then
      if id "${VAULT_USER}" >/dev/null 2>&1 && command -v runuser >/dev/null 2>&1; then
        local cli_bin="${PELAGO_BIN:-/usr/bin/pelago}"
        local fwd_args=("rebalance" "${VAULT_NAME}")
        if [[ "${mode}" == "once" ]]; then
          fwd_args+=("--once")
        fi
        if [[ "${mode}" == "sync-dirs" ]]; then
          fwd_args+=("--sync-dirs")
        fi
        exec env PELAGO_PRIV_DROPPED=1 \
          PELAGO_CONF="${CONF_FILE}" \
          PELAGO_CONF_DIR="${PELAGO_CONF_DIR}" \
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

  mkdir -p "${STATE_DIR}" 2>/dev/null || true
  local log_file="${STATE_DIR}/rebalance.log"
  local lock_file="${STATE_DIR}/rebalance.lock"

  _reb_log() {
    local msg="[$(date '+%Y-%m-%d %H:%M:%S')] $*"
    echo "${msg}" | tee -a "${log_file}" 2>/dev/null || echo "${msg}"
  }

  # Scan per-branch unit counts & total unit bytes for plan/extremes
  BRANCH_UNIT_COUNTS=()
  TOTAL_VAULT_UNITS=0
  TOTAL_VAULT_UNIT_BYTES=0

  _reb_scan_branch_summaries() {
    BRANCH_UNIT_COUNTS=()
    TOTAL_VAULT_UNITS=0
    TOTAL_VAULT_UNIT_BYTES=0
    local i utype usize urel
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      local cnt=0
      while IFS=$'\t' read -r -d '' utype usize urel; do
        cnt=$(( cnt + 1 ))
        TOTAL_VAULT_UNITS=$(( TOTAL_VAULT_UNITS + 1 ))
        TOTAL_VAULT_UNIT_BYTES=$(( TOTAL_VAULT_UNIT_BYTES + usize ))
      done < <(pelago_scan_units_in_root "${RW_BRANCHES[i]}")
      BRANCH_UNIT_COUNTS+=("${cnt}")
    done
  }

  _reb_compute_extremes() {
    MIN_IDX=-1
    MAX_IDX=-1
    local i
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      if (( MAX_IDX == -1 || BRANCH_AVAIL[i] > BRANCH_AVAIL[MAX_IDX] )); then
        MAX_IDX="${i}"
      fi
      if (( BRANCH_UNIT_COUNTS[i] > 0 )); then
        if (( MIN_IDX == -1 || BRANCH_AVAIL[i] < BRANCH_AVAIL[MIN_IDX] )); then
          MIN_IDX="${i}"
        fi
      fi
    done

    if (( MIN_IDX == -1 || MAX_IDX == -1 )); then
      SPREAD_BYTES=0
    else
      SPREAD_BYTES=$(( BRANCH_AVAIL[MAX_IDX] - BRANCH_AVAIL[MIN_IDX] ))
      if (( SPREAD_BYTES < 0 )); then
        SPREAD_BYTES=0
      fi
    fi
  }

  # Count split atomic directory units (same rel_unit present on >=2 RW branches)
  _reb_find_split_units() {
    SPLIT_UNITS=()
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

    local sum_free=0 i
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      sum_free=$(( sum_free + BRANCH_AVAIL[i] ))
    done

    local active_mask=()
    local remaining_free="${sum_free}"
    local active_count="${#RW_BRANCHES[@]}"
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      active_mask+=("1")
    done

    local target_free=0
    while (( active_count > 0 )); do
      target_free=$(( remaining_free / active_count ))
      local capped_any=0
      for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
        if (( active_mask[i] == 1 && BRANCH_TOTAL[i] < target_free )); then
          active_mask[i]=0
          remaining_free=$(( remaining_free - BRANCH_TOTAL[i] ))
          active_count=$(( active_count - 1 ))
          capped_any=1
        fi
      done
      if (( capped_any == 0 )); then
        break
      fi
    done

    local avg_unit_bytes=$(( 10 * 1024 * 1024 * 1024 ))
    if (( TOTAL_VAULT_UNITS > 0 )); then
      avg_unit_bytes=$(( TOTAL_VAULT_UNIT_BYTES / TOTAL_VAULT_UNITS ))
      if (( avg_unit_bytes <= 0 )); then
        avg_unit_bytes=1
      fi
    elif [[ "${INCLUDE_GLOB}" == "*.plot" ]]; then
      avg_unit_bytes=83816204114
    fi

    local rules_desc="none"
    if (( ${#COLOCATE_RULES[@]} > 0 )); then
      rules_desc="${COLOCATE_RULES[*]}"
    fi

    echo "=== Pelago Balance Plan: ${VAULT_NAME} (${VAULT_MOUNT}) ==="
    printf "Split-level policy   : depth=%s (rules: %s)\n" "${COLOCATE_DEPTH}" "${rules_desc}"
    printf "Configured threshold : %s\n" "$(pelago_format_bytes "${threshold_bytes}")"
    printf "Current spread       : %s (max free - min non-empty free)\n" "$(pelago_format_bytes "${SPREAD_BYTES}")"
    printf "Target free / drive  : %s\n\n" "$(pelago_format_bytes "${target_free}")"

    local est_moves=0
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      local bname tgt_b delta_b delta_units action
      bname="$(basename "$(dirname "${RW_BRANCHES[i]}")")"
      tgt_b="${target_free}"
      if (( BRANCH_TOTAL[i] < tgt_b )); then
        tgt_b="${BRANCH_TOTAL[i]}"
      fi
      delta_b=$(( tgt_b - BRANCH_AVAIL[i] ))
      if (( delta_b > avg_unit_bytes / 2 )); then
        delta_units=$(( (delta_b + avg_unit_bytes / 2) / avg_unit_bytes ))
        est_moves=$(( est_moves + delta_units ))
        action="shed ~${delta_units} unit(s) (+$(pelago_format_bytes "${delta_b}"))"
      elif (( -delta_b > avg_unit_bytes / 2 )); then
        delta_units=$(( (-delta_b + avg_unit_bytes / 2) / avg_unit_bytes ))
        action="receive ~${delta_units} unit(s) (-$(pelago_format_bytes "$(( -delta_b ))"))"
      else
        action="at equilibrium"
      fi
      printf "  %-8s | %5d units | %12s free / %12s total | %s\n" \
        "${bname}" "${BRANCH_UNIT_COUNTS[i]}" \
        "$(pelago_format_bytes "${BRANCH_AVAIL[i]}")" \
        "$(pelago_format_bytes "${BRANCH_TOTAL[i]}")" \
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

    echo ""
    if (( SPREAD_BYTES > threshold_bytes )); then
      echo "State: IMBALANCED — ~${est_moves} unit move(s) needed to reach equal-free-space equilibrium."
    elif (( ${#SPLIT_UNITS[@]} > 0 )); then
      echo "State: CONSOLIDATION NEEDED — ${#SPLIT_UNITS[@]} split unit(s) can be unified onto single drives."
    else
      echo "State: BALANCED — incoming writes to ${VAULT_MOUNT} will distribute evenly across drives."
    fi
  }

  _reb_print_status() {
    _reb_print_plan || return 1
    echo ""
    echo "=== Systemd Automation Status (${VAULT_NAME}) ==="
    local unit_timer="pelago-rebalance@${VAULT_NAME}.timer"
    local unit_svc="pelago-rebalance@${VAULT_NAME}.service"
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

  local fstype
  fstype="$(findmnt -rn -o FSTYPE "${VAULT_MOUNT}" 2>/dev/null || true)"
  if [[ "${fstype}" != "fuse.mergerfs" && "${PELAGO_TEST_MODE:-0}" != "1" && "${PELAGO_ALLOW_UNMOUNTED_TEST:-0}" != "1" ]]; then
    return 0
  fi

  exec 9>"${lock_file}"
  if ! flock -n 9; then
    echo "pelago rebalance (${VAULT_NAME}) is already running."
    return 0
  fi

  if ! pelago_scan_rw_branches; then
    return 0
  fi

  # 1. Crash recovery cleanup: remove interrupted .rebalance.* files/dirs & deduplicate file units
  local br orphan
  for br in "${RW_BRANCHES[@]}"; do
    while IFS= read -r -d '' orphan; do
      _reb_log "[RECOVERY] Removing interrupted rebalance staging path: ${orphan}"
      rm -rf "${orphan}"
    done < <(find "${br}" -maxdepth 1 -name '.rebalance.*' -print0 2>/dev/null)
  done

  if (( ${#RW_BRANCHES[@]} >= 2 )); then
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
          local s1 s2
          s1="$(stat -c '%s' "${prev_br}/${urel}" 2>/dev/null || echo 0)"
          s2="$(stat -c '%s' "${br}/${urel}" 2>/dev/null || echo 1)"
          if (( s1 > 0 && s1 == s2 )); then
            if (( BRANCH_AVAIL[i] >= prev_av )); then
              _reb_log "[RECOVERY] Removing duplicate file ${prev_br}/${urel} (keeping copy on ${br})"
              rm -f "${prev_br}/${urel}"
              seen_file_br["${urel}"]="${br}"
              seen_file_av["${urel}"]="${BRANCH_AVAIL[i]}"
            else
              _reb_log "[RECOVERY] Removing duplicate file ${br}/${urel} (keeping copy on ${prev_br})"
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
    return 0
  fi

  (( ${#RW_BRANCHES[@]} >= 2 )) || return 0

  # 3. Self-healing consolidation for any atomic directory unit split across >=2 branches
  _reb_consolidate_split_units() {
    _reb_find_split_units
    (( ${#SPLIT_UNITS[@]} > 0 )) || return 0

    local su
    for su in "${SPLIT_UNITS[@]}"; do
      pelago_scan_rw_branches || return 0

      local frag_indices=()
      local frag_sizes=()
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
        _reb_log "[CONSOLIDATE] Skipping split unit '${su}': no single branch has $(pelago_format_bytes "${total_frag_bytes}") + safety floor available."
        continue
      fi

      local dst_br="${RW_BRANCHES[best_dst]}"
      local dst_disk
      dst_disk="$(basename "$(dirname "${dst_br}")")"
      _reb_log "[CONSOLIDATE] Unifying split unit '${su}' (${#frag_indices[@]} fragments) onto ${dst_disk}"

      if [[ ! -d "${dst_br}/${su}" ]]; then
        local token stage_dir
        token="consolidate-$(date +%s)-$$-${RANDOM}"
        stage_dir="${dst_br}/.rebalance.${token}"
        mkdir -p "${stage_dir}"
        local k fbr
        for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
          fbr="${RW_BRANCHES[frag_indices[k]]}"
          rsync -a --inplace --fsync "${fbr}/${su}/" "${stage_dir}/"
        done
        local rel_parent
        rel_parent="$(dirname "${su}")"
        if [[ "${rel_parent}" != "." ]]; then
          mkdir -p "${dst_br}/${rel_parent}"
        fi
        mv -T "${stage_dir}" "${dst_br}/${su}"
      else
        local k fbr
        for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
          if (( frag_indices[k] == best_dst )); then
            continue
          fi
          fbr="${RW_BRANCHES[frag_indices[k]]}"
          rsync -a --fsync "${fbr}/${su}/" "${dst_br}/${su}/"
        done
      fi

      # Verify every source file exists in dst_br/su with matching byte size before unlinking fragments
      local verify_ok=1 k fbr rel_f src_sz dst_sz
      for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
        if (( frag_indices[k] == best_dst )); then
          continue
        fi
        fbr="${RW_BRANCHES[frag_indices[k]]}"
        while IFS= read -r -d '' rel_f; do
          src_sz="$(stat -c '%s' "${fbr}/${su}/${rel_f}" 2>/dev/null || echo -1)"
          dst_sz="$(stat -c '%s' "${dst_br}/${su}/${rel_f}" 2>/dev/null || echo -2)"
          if (( src_sz < 0 || src_sz != dst_sz )); then
            verify_ok=0
            break 2
          fi
        done < <(find "${fbr}/${su}" -type f -printf '%P\0' 2>/dev/null)
      done

      if (( verify_ok != 1 )); then
        _reb_log "[ERROR] Verification failed while consolidating '${su}' onto ${dst_disk}; leaving source fragments intact."
        return 1
      fi

      for (( k = 0; k < ${#frag_indices[@]}; k++ )); do
        if (( frag_indices[k] == best_dst )); then
          continue
        fi
        fbr="${RW_BRANCHES[frag_indices[k]]}"
        rm -rf "${fbr}/${su}"
      done
      _reb_log "[CONSOLIDATE] Unified '${su}' onto ${dst_disk}."
    done
  }

  _reb_consolidate_split_units || return 1

  # 4. Free-space equalizer loop
  local moves_done=0
  while true; do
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

    local max_avail="${BRANCH_AVAIL[MAX_IDX]}"

    # Sort branch indices by ascending available bytes so we try the fullest drive first,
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
        printf '%s %d\n' "${BRANCH_AVAIL[i]}" "${i}"
      done | sort -n -k1,1
    )

    local chosen_src_idx=-1 chosen_type="" chosen_size=0 chosen_rel=""
    local cand_idx pair_spread utype usize urel
    for cand_idx in "${sorted_src[@]}"; do
      pair_spread=$(( max_avail - BRANCH_AVAIL[cand_idx] ))
      if (( pair_spread <= threshold_bytes )); then
        break
      fi

      while IFS=$'\t' read -r -d '' utype usize urel; do
        if (( usize <= 0 )); then
          continue
        fi
        if (( 2 * usize + hysteresis_bytes >= pair_spread )); then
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
    src_disk="$(basename "$(dirname "${src_branch}")")"
    local token
    token="$(date +%s)-$$-${RANDOM}"
    local stage_name=".rebalance.${token}"
    local actual_dst_branch=""

    if [[ "${PELAGO_TEST_MODE:-0}" != "1" && "${fstype}" == "fuse.mergerfs" ]]; then
      mkdir "${VAULT_MOUNT}/${stage_name}"
      for br in "${RW_BRANCHES[@]}"; do
        if [[ -d "${br}/${stage_name}" ]]; then
          actual_dst_branch="${br}"
          break
        fi
      done
    else
      actual_dst_branch="${RW_BRANCHES[MAX_IDX]}"
      mkdir -p "${actual_dst_branch}/${stage_name}"
    fi

    if [[ -z "${actual_dst_branch}" ]]; then
      _reb_log "[ERROR] Could not locate staging directory ${stage_name} on any RW branch! Aborting."
      return 1
    fi

    if [[ "${actual_dst_branch}" == "${src_branch}" ]]; then
      _reb_log "[STOP] Placement probed back onto source ${src_disk}; cleaning staging dir and stopping."
      rmdir "${actual_dst_branch}/${stage_name}" 2>/dev/null || rm -rf "${actual_dst_branch}/${stage_name}"
      break
    fi

    # Verify destination branch itself has enough free space
    local dst_idx=-1
    for (( i = 0; i < ${#RW_BRANCHES[@]}; i++ )); do
      if [[ "${RW_BRANCHES[i]}" == "${actual_dst_branch}" ]]; then
        dst_idx="${i}"
        break
      fi
    done
    if (( dst_idx == -1 || BRANCH_AVAIL[dst_idx] < chosen_size + min_avail_bytes )); then
      _reb_log "[STOP] Destination branch lacks $(pelago_format_bytes "${chosen_size}") + safety floor; stopping."
      rmdir "${actual_dst_branch}/${stage_name}" 2>/dev/null || rm -rf "${actual_dst_branch}/${stage_name}"
      break
    fi

    local dst_disk
    dst_disk="$(basename "$(dirname "${actual_dst_branch}")")"

    if (( moves_done == 0 )); then
      _reb_log "=================================================================="
      _reb_log "Imbalance detected in '${VAULT_NAME}': spread=$(pelago_format_bytes "${SPREAD_BYTES}") (> $(pelago_format_bytes "${threshold_bytes}")). Starting rebalance."
    fi

    _reb_log "[MOVE $(( moves_done + 1 ))] Copying ${chosen_type} ${src_disk}:${chosen_rel} ($(pelago_format_bytes "${chosen_size}")) -> ${dst_disk}"
    local t0 t1
    t0="$(date +%s)"

    local rel_parent
    rel_parent="$(dirname "${chosen_rel}")"

    if [[ "${chosen_type}" == "dir" ]]; then
      local src_stats dst_stats
      src_stats="$(pelago_dir_file_stats "${src_branch}/${chosen_rel}")"
      rsync -a --inplace --fsync "${src_branch}/${chosen_rel}/" "${actual_dst_branch}/${stage_name}/"
      t1="$(date +%s)"

      dst_stats="$(pelago_dir_file_stats "${actual_dst_branch}/${stage_name}")"
      if [[ "${src_stats}" != "${dst_stats}" ]]; then
        _reb_log "[ERROR] Directory integrity mismatch for '${chosen_rel}' (src='${src_stats}' vs dst='${dst_stats}'); cleaning staging dir."
        rm -rf "${actual_dst_branch}/${stage_name}"
        return 1
      fi

      if [[ "${rel_parent}" != "." ]]; then
        mkdir -p "${actual_dst_branch}/${rel_parent}"
      fi
      if [[ -d "${actual_dst_branch}/${chosen_rel}" ]] && [[ -n "$(ls -A "${actual_dst_branch}/${chosen_rel}" 2>/dev/null || true)" ]]; then
        rsync -a --fsync "${actual_dst_branch}/${stage_name}/" "${actual_dst_branch}/${chosen_rel}/"
        rm -rf "${actual_dst_branch}/${stage_name}"
      else
        mv -T "${actual_dst_branch}/${stage_name}" "${actual_dst_branch}/${chosen_rel}"
      fi
      rm -rf "${src_branch}/${chosen_rel}"
    else
      rsync -a --inplace --fsync "${src_branch}/${chosen_rel}" "${actual_dst_branch}/${stage_name}/payload"
      t1="$(date +%s)"

      local dst_sz
      dst_sz="$(stat -c '%s' "${actual_dst_branch}/${stage_name}/payload" 2>/dev/null || echo 0)"
      if (( dst_sz != chosen_size )); then
        _reb_log "[ERROR] File size mismatch for '${chosen_rel}' (${dst_sz} != ${chosen_size}); cleaning staging dir."
        rm -rf "${actual_dst_branch}/${stage_name}"
        return 1
      fi

      if [[ "${rel_parent}" != "." ]]; then
        mkdir -p "${actual_dst_branch}/${rel_parent}"
      fi
      mv -f "${actual_dst_branch}/${stage_name}/payload" "${actual_dst_branch}/${chosen_rel}"
      rmdir "${actual_dst_branch}/${stage_name}" 2>/dev/null || rm -rf "${actual_dst_branch}/${stage_name}"
      rm -f "${src_branch}/${chosen_rel}"
    fi

    pelago_scan_rw_branches || true
    pelago_sync_spanning_dirs
    _reb_scan_branch_summaries
    _reb_compute_extremes

    local elapsed=$(( t1 - t0 ))
    if (( elapsed == 0 )); then
      elapsed=1
    fi
    local mbps=$(( (chosen_size / 1024 / 1024) / elapsed ))
    moves_done=$(( moves_done + 1 ))
    _reb_log "[DONE ${moves_done}] ${src_disk} -> ${dst_disk} (${chosen_rel}) in ${elapsed}s (~${mbps} MiB/s) | remaining spread=$(pelago_format_bytes "${SPREAD_BYTES}")"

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
}
