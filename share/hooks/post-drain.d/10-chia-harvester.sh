#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# /usr/share/pelago/hooks/post-drain.d/10-chia-harvester.sh
# Post-migration hook (pelago-chia): active BladeBit guard + Chia harvester sync
# ==============================================================================

src_dir="${1:-${PELAGO_SOURCE_DIR:-}}"
conf_file="${PELAGO_CONF_FILE:-}"
log_file="${PELAGO_LOG_FILE:-}"

[[ -n "${src_dir}" && -d "${src_dir}" ]] || exit 0

if [[ -n "${conf_file}" && -f "${conf_file}" ]]; then
  # shellcheck source=/dev/null
  source "${conf_file}"
fi

# Only run for Chia plot vaults
if [[ "${INCLUDE_GLOB:-}" != "*.plot" && -z "${CHIA_BIN:-}" ]]; then
  exit 0
fi

CHIA_BIN="${CHIA_BIN:-/opt/chia/resources/app.asar.unpacked/daemon/chia}"

hook_log() {
  local msg="[$(date '+%Y-%m-%d %H:%M:%S')] $*"
  if [[ -n "${log_file}" ]]; then
    echo "${msg}" | tee -a "${log_file}"
  else
    echo "${msg}"
  fi
}

shopt -s nullglob
rem_plots=( "${src_dir}"/*.plot )
rem_tmps=( "${src_dir}"/*.tmp )
shopt -u nullglob

if (( ${#rem_plots[@]} == 0 && ${#rem_tmps[@]} == 0 )); then
  if pgrep -af bladebit 2>/dev/null | grep -Fq " ${src_dir}"; then
    hook_log "[CHIA-HOOK] Skipping 'chia plots remove -d ${src_dir}' because BladeBit is still targeting ${src_dir}."
    exit 0
  fi
  if [[ -x "${CHIA_BIN}" ]]; then
    hook_log "[CHIA-HOOK] ${src_dir} is empty; removing from Chia harvester plot_directories..."
    if [[ -n "${log_file}" ]]; then
      "${CHIA_BIN}" plots remove -d "${src_dir}" >>"${log_file}" 2>&1 || true
    else
      "${CHIA_BIN}" plots remove -d "${src_dir}" >/dev/null 2>&1 || true
    fi
    hook_log "[CHIA-HOOK] Removed ${src_dir} from Chia config.yaml."
  fi
else
  hook_log "[CHIA-HOOK] Keeping ${src_dir} in Chia config (${#rem_plots[@]} .plot, ${#rem_tmps[@]} .tmp remain)."
fi
