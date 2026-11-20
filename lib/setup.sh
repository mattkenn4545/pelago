# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/setup.sh — Provisioning, mountpoint protection & systemd setup
# ==============================================================================

pelago_setup_usage() {
  cat <<'EOF'
Usage: sudo pelago setup [<vault>] [--skip-fail-test | --help]

Initializes and mounts all configured target drives for <vault>:
  1. Verifies hardware IDs, SMART health, and absence of ZFS/foreign signatures
  2. Partitions & formats uninitialized drives using preset EXT4_MKFS_ARGS
  3. Locks unmounted directories on root filesystem (chattr +i)
  4. Renders & enables resilient systemd .mount units (nofail, Wants=/After=)
  5. Mirrors spanning directories across all branches & enables rebalance timer
  6. Verifies write routing, atomic rename, and single-drive loss isolation
EOF
}

pelago_resolve_part1_path() {
  local disk_path="$1"
  if [[ "${disk_path}" == /dev/disk/* ]]; then
    printf '%s-part1' "${disk_path}"
  elif [[ "${disk_path}" =~ [0-9]$ ]]; then
    printf '%sp1' "${disk_path}"
  else
    printf '%s1' "${disk_path}"
  fi
}

pelago_setup_main() {
  local vault_arg=""
  local skip_fail_test=0

  while (( $# > 0 )); do
    case "$1" in
      --help|-h)
        pelago_setup_usage
        return 0
        ;;
      --skip-fail-test)
        skip_fail_test=1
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
        echo "Unknown option for setup: $1" >&2
        pelago_setup_usage >&2
        return 1
        ;;
      *)
        if [[ -z "${vault_arg}" ]]; then
          vault_arg="$1"
        else
          echo "Unexpected argument: $1" >&2
          pelago_setup_usage >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  if [[ "${EUID}" -ne 0 && "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    echo "ERROR: Please run setup as root:" >&2
    echo "  sudo pelago setup ${vault_arg}" >&2
    return 1
  fi

  pelago_load_vault "${vault_arg}" || return 1
  pelago_check_pool_strategy_compatibility || return 1
  if [[ -z "${DISK_POOL:-}" ]]; then
    pelago_check_device_collisions "vault" "${VAULT_NAME}" || return 1
  fi

  if (( ${#VAULT_DISKS[@]} == 0 )); then
    if [[ -n "${DISK_POOL:-}" ]]; then
      echo "ERROR: VAULT_DISKS is empty in ${POOL_CONF_FILE}." >&2
      echo "Guidance: Add one or more '<slot>:/dev/disk/by-id/...' entries to ${POOL_CONF_FILE} first." >&2
    else
      echo "ERROR: VAULT_DISKS is empty in ${CONF_FILE}." >&2
      echo "Guidance: Add one or more '<slot>:/dev/disk/by-id/...' entries to ${CONF_FILE} first." >&2
    fi
    return 1
  fi

  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Vault '${VAULT_NAME}' setup simulation (${#VAULT_DISKS[@]} disk(s), pool=${DISK_POOL:-dedicated}):"
    local entry slot disk_path
    for entry in "${VAULT_DISKS[@]}"; do
      slot="${entry%%:*}"
      disk_path="${entry#*:}"
      if [[ -n "${DISK_POOL:-}" ]]; then
        pelago_sim_log "  Would ensure pool disk${slot} (${disk_path}) is mounted at ${DISK_MOUNT_BASE}/disk${slot} and create ${DISK_MOUNT_BASE}/disk${slot}/${BRANCH_SUBDIR}"
      else
        pelago_sim_log "  Would partition/format (if unlabeled) ${disk_path} -> LABEL=${DISK_LABEL_PREFIX}${slot} and mount at ${DISK_MOUNT_BASE}/disk${slot}"
      fi
    done
    pelago_sim_log "  Would render and enable mergerfs mount unit for ${VAULT_MOUNT} (replication=${REPLICATION:-1}, strategy=${BALANCE_STRATEGY})"
    pelago_sim_log "  Would enable and start pelago-reconcile@${VAULT_NAME}.timer"
    return 0
  fi

  local template_dir="${PELAGO_SHARE_DIR}/systemd"
  if [[ ! -d "${template_dir}" ]]; then
    echo "ERROR: Systemd template directory not found: ${template_dir}" >&2
    return 1
  fi

  echo "=== Phase 1 [${VAULT_NAME}]: Pre-flight Checks, Partitioning & ext4 Formatting ==="

  local disk_slots=()
  local entry slot disk_path label real_dev part_path existing_label existing_fs
  local ext4_args=()
  read -r -a ext4_args <<< "${EXT4_MKFS_ARGS}"

  for entry in "${VAULT_DISKS[@]}"; do
    slot="${entry%%:*}"
    disk_path="${entry#*:}"
    label="${DISK_LABEL_PREFIX}${slot}"
    disk_slots+=("${slot}")

    if [[ ! -b "${disk_path}" ]]; then
      echo "ERROR: Expected block device not found: ${disk_path}" >&2
      return 1
    fi

    real_dev="$(readlink -f "${disk_path}")"
    echo "--- Checking disk${slot}: ${disk_path} (${real_dev}) ---"

    local lsblk_fs lsblk_types
    lsblk_fs="$(lsblk -no FSTYPE "${real_dev}" 2>/dev/null || true)"
    if grep -qx "zfs_member" <<< "${lsblk_fs}"; then
      echo "ERROR: ${real_dev} contains a zfs_member signature! Aborting for safety." >&2
      return 1
    fi

    { smartctl -H "${real_dev}" || true; } | grep -E "SMART overall-health|SMART Health Status" || true

    part_path="$(pelago_resolve_part1_path "${disk_path}")"
    existing_label="$(blkid -s LABEL -o value "${part_path}" 2>/dev/null || true)"

    if [[ "${existing_label}" == "${label}" ]]; then
      echo "Partition ${part_path} already formatted with LABEL=${label}; skipping mkfs."
    else
      existing_fs="$(tr -d '[:space:]' <<< "${lsblk_fs}")"
      if [[ -n "${existing_fs}" ]]; then
        echo "ERROR: ${real_dev} has unexpected existing filesystem '${existing_fs}' (expected empty or LABEL=${label}). Aborting." >&2
        return 1
      fi
      lsblk_types="$(lsblk -rno TYPE "${real_dev}" 2>/dev/null | grep -vx 'disk' || true)"
      if [[ -n "${lsblk_types}" ]]; then
        echo "ERROR: ${real_dev} already contains partition/volume entries (${lsblk_types//$'\n'/, }) without LABEL=${label}. Aborting." >&2
        return 1
      fi

      echo "Creating aligned GPT partition on ${disk_path}..."
      parted -s "${disk_path}" mklabel gpt mkpart primary ext4 1MiB 100%
      udevadm settle --timeout=10

      if [[ ! -b "${part_path}" ]]; then
        partprobe "${real_dev}" || true
        udevadm settle --timeout=10
      fi

      echo "Formatting ${part_path} with ext4 (${EXT4_MKFS_ARGS} -L ${label})..."
      mkfs.ext4 -F "${ext4_args[@]}" -L "${label}" "${part_path}"
      udevadm settle --timeout=10
    fi
  done

  echo ""
  echo "=== Phase 2 [${VAULT_NAME}]: Protected Mountpoints & Systemd Mount Units ==="

  mkdir -p "${DISK_MOUNT_BASE}"

  local vault_unit
  vault_unit="$(systemd-escape -p --suffix=mount "${VAULT_MOUNT}")"
  local vault_already_mounted=0
  if [[ "$(findmnt -rn -o FSTYPE "${VAULT_MOUNT}" 2>/dev/null || true)" == "fuse.mergerfs" ]]; then
    vault_already_mounted=1
  fi

  local disk_unit_list=()
  local disk_id mount_path unit_name disk_tpl
  for entry in "${VAULT_DISKS[@]}"; do
    slot="${entry%%:*}"
    disk_path="${entry#*:}"
    disk_id="$(basename "${disk_path}")"
    label="${DISK_LABEL_PREFIX}${slot}"
    mount_path="${DISK_MOUNT_BASE}/disk${slot}"
    unit_name="$(systemd-escape -p --suffix=mount "${mount_path}")"
    disk_unit_list+=("${unit_name}")

    mkdir -p "${mount_path}"
    if ! findmnt -rn "${mount_path}" >/dev/null 2>&1; then
      chattr -i "${mount_path}" 2>/dev/null || true
      if [[ -n "$(ls -A "${mount_path}")" ]]; then
        echo "ERROR: Unmounted mountpoint ${mount_path} is not empty! Aborting." >&2
        return 1
      fi
      chattr +i "${mount_path}"
      echo "Locked unmounted mountpoint ${mount_path} (chattr +i)."
    fi

    local unit_owner_label="${VAULT_NAME}"
    if [[ -n "${DISK_POOL:-}" ]]; then
      unit_owner_label="pool:${POOL_NAME}"
    fi
    disk_tpl="$(<"${template_dir}/disk.mount.in")"
    disk_tpl="${disk_tpl//@VAULT_NAME@/${unit_owner_label}}"
    disk_tpl="${disk_tpl//@SLOT@/${slot}}"
    disk_tpl="${disk_tpl//@DISK_ID@/${disk_id}}"
    disk_tpl="${disk_tpl//@LABEL@/${label}}"
    disk_tpl="${disk_tpl//@MOUNT_PATH@/${mount_path}}"
    printf '%s\n' "${disk_tpl}" > "/etc/systemd/system/${unit_name}"
    chmod 0644 "/etc/systemd/system/${unit_name}"
  done

  mkdir -p "${VAULT_MOUNT}"
  if ! findmnt -rn "${VAULT_MOUNT}" >/dev/null 2>&1; then
    chattr -i "${VAULT_MOUNT}" 2>/dev/null || true
    if [[ -n "$(ls -A "${VAULT_MOUNT}")" ]]; then
      echo "ERROR: Unmounted mountpoint ${VAULT_MOUNT} is not empty! Aborting." >&2
      return 1
    fi
    chown root:root "${VAULT_MOUNT}"
    chmod 0555 "${VAULT_MOUNT}"
    echo "Protected unmounted FUSE mountpoint ${VAULT_MOUNT} (root:root 0555)."
  fi

  local disk_units_joined="${disk_unit_list[*]}"
  pelago_render_vault_mount "${template_dir}" "${vault_unit}" "${disk_units_joined}"

  systemctl daemon-reload

  for slot in "${disk_slots[@]}"; do
    mount_path="${DISK_MOUNT_BASE}/disk${slot}"
    unit_name="$(systemd-escape -p --suffix=mount "${mount_path}")"
    systemctl enable --now "${unit_name}"
    if ! findmnt -rn "${mount_path}" >/dev/null 2>&1; then
      echo "ERROR: Failed to mount ${mount_path}" >&2
      return 1
    fi
    mkdir -p "${mount_path}/${BRANCH_SUBDIR}"
    if [[ -n "${DISK_POOL:-}" ]]; then
      chown root:root "${mount_path}"
      chmod 0755 "${mount_path}"
      chown "${VAULT_USER}:${VAULT_GROUP}" "${mount_path}/${BRANCH_SUBDIR}"
    else
      chown "${VAULT_USER}:${VAULT_GROUP}" "${mount_path}" "${mount_path}/${BRANCH_SUBDIR}"
    fi
    chmod 0775 "${mount_path}/${BRANCH_SUBDIR}"
  done

  if (( vault_already_mounted == 1 )); then
    systemctl enable "${vault_unit}"
    local _drop_cache_val="true"
    [[ "${DROP_CACHE_ON_CLOSE:-1}" == "0" ]] && _drop_cache_val="false"
    setfattr -n user.mergerfs.category.create -v "${PELAGO_CREATE_POLICY}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
    setfattr -n user.mergerfs.minfreespace -v "${MIN_FREE_GIB}G" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
    setfattr -n user.mergerfs.cache.files -v "${CACHE_MODE}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
    setfattr -n user.mergerfs.dropcacheonclose -v "${_drop_cache_val}" "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true
    local current_branches
    current_branches="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    for slot in "${disk_slots[@]}"; do
      local branch="${DISK_MOUNT_BASE}/disk${slot}/${BRANCH_SUBDIR}"
      if [[ ":${current_branches}:" != *":${branch}:"* ]]; then
        echo "Hot-attaching new branch ${branch} live into ${VAULT_MOUNT}..."
        setfattr -n user.mergerfs.branches -v "+>${branch}" "${VAULT_MOUNT}/.mergerfs"
      fi
    done
    local ro_p
    for ro_p in "${EXTRA_RO_BRANCHES[@]}"; do
      if [[ ":${current_branches}:" != *":${ro_p}:"* && ":${current_branches}:" != *":${ro_p}=RO:"* ]]; then
        echo "Hot-attaching read-only member ${ro_p}=RO live into ${VAULT_MOUNT}..."
        setfattr -n user.mergerfs.branches -v "+>${ro_p}=RO" "${VAULT_MOUNT}/.mergerfs"
      fi
    done
  else
    systemctl enable --now "${vault_unit}"
  fi

  if pelago_scan_rw_branches; then
    pelago_sync_spanning_dirs
    echo "Synchronized spanning directories across ${#RW_BRANCHES[@]} active RW branch(es)."
  fi

  echo ""
  echo "=== Phase 3 [${VAULT_NAME}]: Verification ==="

  local fstype
  fstype="$(findmnt -rn -o FSTYPE "${VAULT_MOUNT}" || true)"
  if [[ "${fstype}" != "fuse.mergerfs" ]]; then
    echo "ERROR: ${VAULT_MOUNT} is not mounted as fuse.mergerfs (got '${fstype}')." >&2
    return 1
  fi

  su -s /bin/bash "${VAULT_USER}" -- -c '
    dd if=/dev/zero of="$1/.pelago-verify.tmp" bs=1M count=4 status=none
    mv "$1/.pelago-verify.tmp" "$1/.pelago-verify.ok"
  ' _ "${VAULT_MOUNT}"
  local placed_on
  placed_on="$(find "${DISK_MOUNT_BASE}"/disk*/"${BRANCH_SUBDIR}" -maxdepth 1 -name '.pelago-verify.ok' -print)"
  echo "Verified write + atomic rename as ${VAULT_USER}: placed on ${placed_on}"
  rm -f "${VAULT_MOUNT}/.pelago-verify.ok"

  if (( skip_fail_test == 0 && vault_already_mounted == 0 && ${#disk_slots[@]} >= 2 )); then
    local test_slot="${disk_slots[1]}"
    local test_unit
    test_unit="$(systemd-escape -p --suffix=mount "${DISK_MOUNT_BASE}/disk${test_slot}")"
    echo "Simulating single-drive loss (stopping disk${test_slot} and restarting ${vault_unit})..."
    systemctl stop "${vault_unit}"
    systemctl stop "${test_unit}"
    systemctl start "${vault_unit}"

    local degraded_branches
    degraded_branches="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    echo "Active branches with disk${test_slot} offline: ${degraded_branches}"
    su -s /bin/bash "${VAULT_USER}" -- -c 'touch "$1/.degraded-verify" && rm -f "$1/.degraded-verify"' _ "${VAULT_MOUNT}"
    echo "Verified ${VAULT_MOUNT} remains readable/writable while disk${test_slot} is offline."

    echo "Restoring disk${test_slot} online..."
    systemctl start "${test_unit}"
    systemctl restart "${vault_unit}"

    local full_branches
    full_branches="$(getfattr --only-values -n user.mergerfs.srcmounts "${VAULT_MOUNT}/.mergerfs" 2>/dev/null || true)"
    echo "Active branches with all drives online: ${full_branches}"
  elif (( vault_already_mounted == 1 && skip_fail_test == 0 )); then
    echo "Vault ${VAULT_MOUNT} was already mounted live; skipped disruptive unmount fail-test."
  fi

  if [[ "${REBALANCE_ENABLED}" == "1" ]]; then
    systemctl enable --now "pelago-reconcile@${VAULT_NAME}.timer"
    echo "Enabled automatic reconciler timer: pelago-reconcile@${VAULT_NAME}.timer"
    if (( REPLICATION > 1 )); then
      systemctl start --no-block "pelago-reconcile@${VAULT_NAME}.service"
      echo "Triggered initial replication reconciliation: pelago-reconcile@${VAULT_NAME}.service"
    fi
  fi

  echo ""
  echo "=== Pelago Vault '${VAULT_NAME}' Ready ==="
  df -h "${VAULT_MOUNT}" "${DISK_MOUNT_BASE}"/disk*
}

pelago_pool_setup_main() {
  local pool_arg="${1:-}"
  if [[ "${EUID}" -ne 0 && "${PELAGO_SIMULATE:-0}" != "1" ]]; then
    echo "ERROR: Please run pool setup as root:" >&2
    echo "  sudo pelago pool setup ${pool_arg}" >&2
    return 1
  fi
  pelago_load_pool "${pool_arg}" || return 1
  if (( ${#VAULT_DISKS[@]} == 0 )); then
    echo "ERROR: VAULT_DISKS is empty in ${POOL_CONF_FILE}." >&2
    echo "Guidance: Add '<slot>:/dev/disk/by-id/...' entries to ${POOL_CONF_FILE} first." >&2
    return 1
  fi
  if [[ "${PELAGO_SIMULATE:-0}" == "1" ]]; then
    pelago_sim_log "Pool '${POOL_NAME}' setup simulation (${#VAULT_DISKS[@]} disk(s), base=${DISK_MOUNT_BASE}):"
    local entry slot disk_path label
    for entry in "${VAULT_DISKS[@]}"; do
      slot="${entry%%:*}"
      disk_path="${entry#*:}"
      label="${DISK_LABEL_PREFIX}${slot}"
      pelago_sim_log "  Would partition/format (if unlabeled) ${disk_path} -> LABEL=${label}, write systemd mount unit, and mount at ${DISK_MOUNT_BASE}/disk${slot}"
    done
    return 0
  fi
  local template_dir="${PELAGO_SHARE_DIR}/systemd"
  [[ -d "${template_dir}" ]] || { echo "ERROR: Systemd template directory not found: ${template_dir}" >&2; return 1; }

  echo "=== Pool '${POOL_NAME}': Pre-flight Checks, Partitioning, Formatting & Mounting ==="
  local ext4_args=() entry slot disk_path label real_dev part_path existing_label existing_fs lsblk_fs lsblk_types
  read -r -a ext4_args <<< "${EXT4_MKFS_ARGS}"
  local disk_slots=()
  for entry in "${VAULT_DISKS[@]}"; do
    slot="${entry%%:*}"
    disk_path="${entry#*:}"
    label="${DISK_LABEL_PREFIX}${slot}"
    disk_slots+=("${slot}")
    [[ -b "${disk_path}" ]] || { echo "ERROR: Expected block device not found: ${disk_path}" >&2; return 1; }
    real_dev="$(readlink -f "${disk_path}")"
    lsblk_fs="$(lsblk -no FSTYPE "${real_dev}" 2>/dev/null || true)"
    if grep -qx "zfs_member" <<< "${lsblk_fs}"; then
      echo "ERROR: ${real_dev} contains a zfs_member signature! Aborting for safety." >&2
      return 1
    fi
    { smartctl -H "${real_dev}" || true; } | grep -E "SMART overall-health|SMART Health Status" || true
    part_path="$(pelago_resolve_part1_path "${disk_path}")"
    existing_label="$(blkid -s LABEL -o value "${part_path}" 2>/dev/null || true)"
    if [[ "${existing_label}" == "${label}" ]]; then
      echo "Partition ${part_path} already formatted with LABEL=${label}; skipping mkfs."
    else
      existing_fs="$(tr -d '[:space:]' <<< "${lsblk_fs}")"
      [[ -z "${existing_fs}" ]] || { echo "ERROR: ${real_dev} has unexpected existing filesystem '${existing_fs}'." >&2; return 1; }
      lsblk_types="$(lsblk -rno TYPE "${real_dev}" 2>/dev/null | grep -vx 'disk' || true)"
      [[ -z "${lsblk_types}" ]] || { echo "ERROR: ${real_dev} already contains partition entries (${lsblk_types//$'\n'/, })." >&2; return 1; }
      parted -s "${disk_path}" mklabel gpt mkpart primary ext4 1MiB 100%
      udevadm settle --timeout=10
      [[ -b "${part_path}" ]] || { partprobe "${real_dev}" || true; udevadm settle --timeout=10; }
      mkfs.ext4 -F "${ext4_args[@]}" -L "${label}" "${part_path}"
      udevadm settle --timeout=10
    fi
  done

  mkdir -p "${DISK_MOUNT_BASE}"
  for entry in "${VAULT_DISKS[@]}"; do
    slot="${entry%%:*}"
    disk_path="${entry#*:}"
    local disk_id mount_path unit_name disk_tpl
    disk_id="$(basename "${disk_path}")"
    label="${DISK_LABEL_PREFIX}${slot}"
    mount_path="${DISK_MOUNT_BASE}/disk${slot}"
    unit_name="$(systemd-escape -p --suffix=mount "${mount_path}")"
    mkdir -p "${mount_path}"
    if ! findmnt -rn "${mount_path}" >/dev/null 2>&1; then
      chattr -i "${mount_path}" 2>/dev/null || true
      [[ -z "$(ls -A "${mount_path}")" ]] || { echo "ERROR: Unmounted mountpoint ${mount_path} is not empty!" >&2; return 1; }
      chattr +i "${mount_path}"
    fi
    disk_tpl="$(<"${template_dir}/disk.mount.in")"
    disk_tpl="${disk_tpl//@VAULT_NAME@/pool:${POOL_NAME}}"
    disk_tpl="${disk_tpl//@SLOT@/${slot}}"
    disk_tpl="${disk_tpl//@DISK_ID@/${disk_id}}"
    disk_tpl="${disk_tpl//@LABEL@/${label}}"
    disk_tpl="${disk_tpl//@MOUNT_PATH@/${mount_path}}"
    printf '%s\n' "${disk_tpl}" > "/etc/systemd/system/${unit_name}"
    chmod 0644 "/etc/systemd/system/${unit_name}"
  done

  systemctl daemon-reload
  for slot in "${disk_slots[@]}"; do
    local mount_path="${DISK_MOUNT_BASE}/disk${slot}"
    local unit_name
    unit_name="$(systemd-escape -p --suffix=mount "${mount_path}")"
    systemctl enable --now "${unit_name}"
    findmnt -rn "${mount_path}" >/dev/null 2>&1 || { echo "ERROR: Failed to mount ${mount_path}" >&2; return 1; }
    chown root:root "${mount_path}"
    chmod 0755 "${mount_path}"
  done

  echo "Pool '${POOL_NAME}' physical drives ready (${#disk_slots[@]} disk(s) mounted at ${DISK_MOUNT_BASE})."
}
