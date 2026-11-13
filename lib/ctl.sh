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
  echo "Split-level: depth=${COLOCATE_DEPTH} (rules: ${rules_desc})"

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
  shopt -s nullglob
  local disk_dirs=( "${DISK_MOUNT_BASE}"/disk* )
  shopt -u nullglob
  if (( ${#disk_dirs[@]} == 0 )); then
    echo "  (no disk mountpoints initialized yet — run 'sudo pelago setup ${VAULT_NAME}')"
  else
    local d br ucnt avail
    for d in "${disk_dirs[@]}"; do
      if findmnt -rn "${d}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
        br="${d}/${BRANCH_SUBDIR}"
        ucnt=0
        if [[ -d "${br}" ]]; then
          ucnt="$(pelago_scan_units_in_root "${br}" | tr -cd '\0' | wc -c)"
        fi
        avail="$(df -h "${d}" 2>/dev/null | awk 'NR==2 {print $4 " free / " $2 " total (" $5 " used)"}')"
        printf "  %-8s: ONLINE  | %5d unit(s) | %s\n" "$(basename "${d}")" "${ucnt}" "${avail}"
      else
        printf "  %-8s: OFFLINE (unmounted)\n" "$(basename "${d}")"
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
  local unit_timer="pelago-rebalance@${VAULT_NAME}.timer"
  local unit_svc="pelago-rebalance@${VAULT_NAME}.service"
  local reb_timer reb_svc
  reb_timer="$(systemctl is-active "${unit_timer}" 2>/dev/null || true)"
  reb_svc="$(systemctl is-active "${unit_svc}" 2>/dev/null || true)"
  echo "  Timer (${unit_timer}): ${reb_timer:-inactive} | Service: ${reb_svc:-inactive} (threshold: ${REBALANCE_THRESHOLD_GIB} GiB)"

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
  --mount <path>           Unified mergerfs mountpoint (default: /mnt/<vault>)
  --disks-base <path>      Per-disk mount base directory (default: /mnt/<vault>-disks)
  --user <username>        Vault owner user (default: invoking user)
  --colocate-depth <N>     Override default COLOCATE_DEPTH (0, 1, 2, 3, ...)
  --force                  Overwrite existing <vault>.conf if present
  --list-presets           List installed presets and exit
  --help, -h               Show this help text
EOF
}

pelago_init_main() {
  pelago_init_paths
  local vault_name=""
  local preset="general"
  local custom_mount=""
  local custom_disks_base=""
  local custom_user=""
  local custom_depth=""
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
      --colocate-depth)
        if (( $# < 2 )) || [[ -z "${2:-}" ]]; then
          echo "ERROR: Option '$1' requires a depth integer." >&2
          return 1
        fi
        shift
        custom_depth="$1"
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

  if [[ -n "${custom_depth}" && ! "${custom_depth}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: --colocate-depth must be a non-negative integer (got '${custom_depth}')." >&2
    return 1
  fi

  local preset_file="${PELAGO_SHARE_DIR}/presets/${preset}.conf"
  if [[ ! -f "${preset_file}" ]]; then
    echo "ERROR: Unknown preset '${preset}' (not found at ${preset_file})." >&2
    echo "Installed presets: $(pelago_list_presets | tr '\n' ' ')" >&2
    return 1
  fi

  if ! mkdir -p "${PELAGO_CONF_DIR}" 2>/dev/null || [[ ! -w "${PELAGO_CONF_DIR}" ]]; then
    echo "ERROR: Cannot write to ${PELAGO_CONF_DIR}. Run with sudo:" >&2
    echo "  sudo pelago init ${vault_name} --preset ${preset}" >&2
    return 1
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
  local v_disks_base="${custom_disks_base:-/mnt/${vault_name}-disks}"

  local content
  content="$(<"${preset_file}")"
  content="${content//@VAULT_NAME@/${vault_name}}"
  content="${content//@VAULT_USER@/${v_user}}"
  content="${content//@VAULT_GROUP@/${v_group}}"
  content="${content//@VAULT_MOUNT@/${v_mount}}"
  content="${content//@DISK_MOUNT_BASE@/${v_disks_base}}"

  if [[ -n "${custom_depth}" ]]; then
    content="$(printf '%s\n' "${content}" | sed -E "s/^COLOCATE_DEPTH=.*/COLOCATE_DEPTH=${custom_depth}/")"
    if (( custom_depth > 0 )); then
      content="${content//category.create=mfs/category.create=mspmfs}"
    elif grep -Eq '^COLOCATE_RULES=\([[:space:]]*\)' <<< "${content}"; then
      content="${content//category.create=mspmfs/category.create=mfs}"
    fi
  fi

  printf '%s\n' "${content}" > "${target_conf}"
  chmod 0644 "${target_conf}"

  echo "Created vault configuration: ${target_conf} (preset: ${preset})"
  echo "Next steps:"
  echo "  1. Edit ${target_conf} and populate VAULT_DISKS=(\"01:/dev/disk/by-id/...\")"
  echo "  2. Run: sudo pelago setup ${vault_name}"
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

  if [[ "${EUID}" -ne 0 ]]; then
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
    echo "Removing branch ${branch} live from ${VAULT_MOUNT}..."
    setfattr -n user.mergerfs.branches -v "-${branch}" "${VAULT_MOUNT}/.mergerfs"
  fi
  local escaped_unit
  escaped_unit="$(systemd-escape -p --suffix=mount "${mount_dir}")"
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

  if [[ "${EUID}" -ne 0 ]]; then
    echo "ERROR: Please run hot-add with sudo:" >&2
    echo "  sudo pelago hot-add ${HOT_VAULT:+${HOT_VAULT} }${HOT_DISK}" >&2
    return 1
  fi

  pelago_load_vault "${HOT_VAULT}" || return 1

  local mount_dir="${DISK_MOUNT_BASE}/${HOT_DISK}"
  local branch="${mount_dir}/${BRANCH_SUBDIR}"
  local escaped_unit
  escaped_unit="$(systemd-escape -p --suffix=mount "${mount_dir}")"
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
