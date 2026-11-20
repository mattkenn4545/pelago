#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# /usr/share/pelago/hooks/post-drain.d/10-chia-harvester.sh
# Post-migration hook (pelago-chia): active BladeBit guard + Chia harvester sync
# ==============================================================================

src_dir="${1:-${PELAGO_MIGRATE_SRC:-${PELAGO_SOURCE_DIR:-}}}"
src_dir="${src_dir%/}"
log_file="${PELAGO_LOG_FILE:-}"

[[ -n "${src_dir}" && -d "${src_dir}" ]] || exit 0

# Only run for Chia plot vaults (configured via PELAGO_* env vars from pelago.migrate)
include_glob="${PELAGO_INCLUDE_GLOB:-}"
ext_chia_bin="${PELAGO_EXT_CHIA_BIN:-}"
if [[ " ${include_glob} " != *" *.plot "* && -z "${ext_chia_bin}" ]]; then
  exit 0
fi

CHIA_BIN="${ext_chia_bin:-/opt/chia/resources/app.asar.unpacked/daemon/chia}"
VAULT_USER="${PELAGO_VAULT_USER:-${USER:-root}}"

hook_log() {
  local msg="[$(date '+%Y-%m-%d %H:%M:%S')] $*"
  if [[ -n "${log_file}" ]]; then
    echo "${msg}" | tee -a "${log_file}"
  else
    echo "${msg}"
  fi
}

bladebit_targets_dir() {
  local target="$1"
  local bb_lines=""
  bb_lines="$(pgrep -af bladebit 2>/dev/null || true)"
  [[ -n "${bb_lines}" ]] || return 1
  if grep -Fq " ${target} " <<< "${bb_lines} " || \
     grep -Fq " ${target}/" <<< "${bb_lines}" || \
     grep -Fq "=${target} " <<< "${bb_lines} " || \
     grep -Fq "=${target}/" <<< "${bb_lines}"; then
    return 0
  fi
  return 1
}

run_chia_remove() {
  if [[ "${EUID}" -eq 0 && "${VAULT_USER}" != "root" ]] && id "${VAULT_USER}" >/dev/null 2>&1 && command -v runuser >/dev/null 2>&1; then
    runuser -u "${VAULT_USER}" -- "${CHIA_BIN}" plots remove -d "${src_dir}"
  else
    "${CHIA_BIN}" plots remove -d "${src_dir}"
  fi
}

shopt -s nullglob
rem_plots=( "${src_dir}"/*.plot )
rem_tmps=( "${src_dir}"/*.tmp )
shopt -u nullglob

if (( ${#rem_plots[@]} == 0 && ${#rem_tmps[@]} == 0 )); then
  if bladebit_targets_dir "${src_dir}"; then
    hook_log "[CHIA-HOOK] Skipping 'chia plots remove -d ${src_dir}' because BladeBit is still targeting ${src_dir}."
    exit 0
  fi
  if [[ -x "${CHIA_BIN}" ]]; then
    hook_log "[CHIA-HOOK] ${src_dir} is empty; removing from Chia harvester plot_directories..."
    chia_rc=0
    if [[ -n "${log_file}" ]]; then
      run_chia_remove >>"${log_file}" 2>&1 || chia_rc=$?
    else
      run_chia_remove >/dev/null 2>&1 || chia_rc=$?
    fi
    if (( chia_rc == 0 )); then
      hook_log "[CHIA-HOOK] Removed ${src_dir} from Chia config.yaml."
    else
      hook_log "[CHIA-HOOK] Warning: '${CHIA_BIN} plots remove -d ${src_dir}' exited with code ${chia_rc}."
    fi
  fi
else
  hook_log "[CHIA-HOOK] Keeping ${src_dir} in Chia config (${#rem_plots[@]} .plot, ${#rem_tmps[@]} .tmp remain)."
fi
