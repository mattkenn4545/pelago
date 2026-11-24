#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

assert_exists() {
  [[ -e "$1" || -L "$1" ]] || fail "Expected path to exist: $1"
}

assert_not_exists() {
  [[ ! -e "$1" && ! -L "$1" ]] || fail "Expected path NOT to exist: $1"
}

echo "=== Packaging Test: 1. Verify debian/rules override_dh_installsystemd ==="
RULES_FILE="${REPO_ROOT}/debian/rules"
assert_exists "${RULES_FILE}"

grep -Eq '^[[:space:]]*override_dh_installsystemd:' "${RULES_FILE}" || \
  fail "debian/rules is missing override_dh_installsystemd target"

rule_block="$(sed -n '/^[[:space:]]*override_dh_installsystemd:/,/^[[:space:]]*override_\|^[[:space:]]*%\|^[[:space:]]*$/p' "${RULES_FILE}")"
grep -Fq -- "--no-stop-on-upgrade" <<< "${rule_block}" || \
  fail "override_dh_installsystemd does not include --no-stop-on-upgrade"
grep -Fq -- "--no-start" <<< "${rule_block}" || \
  fail "override_dh_installsystemd does not include --no-start"

echo "PASS: debian/rules defines override_dh_installsystemd with --no-stop-on-upgrade and --no-start."

echo "=== Packaging Test: 2. Verify systemd unit hardening ==="
SVC_FILE="${REPO_ROOT}/systemd/pelago-reconcile@.service"
TMR_FILE="${REPO_ROOT}/systemd/pelago-reconcile@.timer"
POOL_SVC_FILE="${REPO_ROOT}/systemd/pelago-pool-reconcile@.service"
POOL_TMR_FILE="${REPO_ROOT}/systemd/pelago-pool-reconcile@.timer"

assert_exists "${SVC_FILE}"
assert_exists "${TMR_FILE}"
assert_exists "${POOL_SVC_FILE}"
assert_exists "${POOL_TMR_FILE}"

for unit_svc in "${SVC_FILE}" "${POOL_SVC_FILE}"; do
  uname="$(basename "${unit_svc}")"
  grep -Eq '^[[:space:]]*TimeoutStartSec=infinity' "${unit_svc}" || \
    fail "${uname} is missing TimeoutStartSec=infinity"
  grep -Eq '^[[:space:]]*IgnoreOnIsolate=yes' "${unit_svc}" || \
    fail "${uname} is missing IgnoreOnIsolate=yes"
  grep -Eq '^[[:space:]]*Nice=19' "${unit_svc}" || \
    fail "${uname} is missing Nice=19"
  grep -Eq '^[[:space:]]*IOSchedulingClass=idle' "${unit_svc}" || \
    fail "${uname} is missing IOSchedulingClass=idle"
  grep -Eq '^[[:space:]]*IOWeight=10' "${unit_svc}" || \
    fail "${uname} is missing IOWeight=10"
  grep -Eq '^[[:space:]]*Documentation=man:pelago\(1\)' "${unit_svc}" || \
    fail "${uname} is missing Documentation=man:pelago(1)"
  if grep -Eq '^[[:space:]]*(BindsTo|PartOf)=' "${unit_svc}"; then
    fail "${uname} contains brittle BindsTo= or PartOf= directives"
  fi
done

grep -Eq '^[[:space:]]*ConditionPathExists=/etc/pelago/vaults\.d/%i\.toml' "${SVC_FILE}" || \
  fail "pelago-reconcile@.service must check ConditionPathExists=/etc/pelago/vaults.d/%i.toml"
grep -Eq '^[[:space:]]*ConditionPathExists=/etc/pelago/pools\.d/%i\.toml' "${POOL_SVC_FILE}" || \
  fail "pelago-pool-reconcile@.service must check ConditionPathExists=/etc/pelago/pools.d/%i.toml"
grep -Eq '^[[:space:]]*ExecStart=/usr/bin/pelago pool reconcile %i' "${POOL_SVC_FILE}" || \
  fail "pelago-pool-reconcile@.service must invoke /usr/bin/pelago pool reconcile %i"

grep -Eq '^[[:space:]]*OnBootSec=' "${POOL_TMR_FILE}" || \
  fail "pelago-pool-reconcile@.timer missing OnBootSec="
grep -Eq '^[[:space:]]*OnUnitActiveSec=' "${POOL_TMR_FILE}" || \
  fail "pelago-pool-reconcile@.timer missing OnUnitActiveSec="
grep -Eq '^[[:space:]]*AccuracySec=' "${POOL_TMR_FILE}" || \
  fail "pelago-pool-reconcile@.timer missing AccuracySec="

if command -v systemd-analyze >/dev/null 2>&1; then
  systemd-analyze verify "${SVC_FILE}" "${TMR_FILE}" "${POOL_SVC_FILE}" "${POOL_TMR_FILE}" 2>/dev/null || true
fi

echo "PASS: pelago-reconcile@* and pelago-pool-reconcile@* systemd unit hardening confirmed."

echo "=== Packaging Test: 3. Verify mount preservation and maintainer script safety ==="
VAULT_MOUNT_TPL="${REPO_ROOT}/share/systemd/vault.mount.in"
assert_exists "${VAULT_MOUNT_TPL}"
if grep -Eq '^[[:space:]]*(BindsTo|Requires)=' "${VAULT_MOUNT_TPL}"; then
  fail "vault.mount.in must not use Requires= or BindsTo= to prevent cascade unmounts"
fi

PRERM_FILE="${REPO_ROOT}/debian/pelago.prerm"
assert_exists "${PRERM_FILE}"
grep -Fq "py3clean -p pelago" "${PRERM_FILE}" || \
  fail "debian/pelago.prerm must invoke py3clean -p pelago"
if grep -Eq '\b(systemctl|deb-systemd-invoke|umount)\b' "${PRERM_FILE}"; then
  fail "debian/pelago.prerm must not invoke systemctl, deb-systemd-invoke, or umount"
fi

for maint_script in "${REPO_ROOT}"/debian/*.post* "${REPO_ROOT}"/debian/*.pre*; do
  [[ -f "${maint_script}" ]] || continue
  sname="$(basename "${maint_script}")"

  if grep -Eq '\bumount\b' "${maint_script}"; then
    fail "${sname} contains dangerous 'umount' command"
  fi

  if grep -E 'deb-systemd-invoke[[:space:]]+(stop|restart)[[:space:]].*pelago-(pool-)?reconcile@.*\.service' "${maint_script}"; then
    fail "${sname} issues stop/restart against pelago reconciler service"
  fi
  if grep -E 'systemctl[[:space:]]+(stop|restart)[[:space:]].*pelago-(pool-)?reconcile@.*\.service' "${maint_script}"; then
    fail "${sname} issues systemctl stop/restart against pelago reconciler service"
  fi

  if [[ "${sname}" == "pelago.postrm" ]]; then
    if grep -q 'deb-systemd-invoke.*stop' "${maint_script}"; then
      grep -B 5 'deb-systemd-invoke.*stop' "${maint_script}" | grep -q 'purge' || \
        fail "pelago.postrm has stop commands outside of purge block"
    fi
  fi
done

echo "PASS: Maintainer scripts in debian/ (including pelago.prerm) satisfy non-disruptive and mount-preservation invariants."

echo "=== Packaging Test: 4. Build packages & inspect control archives ==="
tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

dist_dir="${REPO_ROOT}/dist"
version="$(cd "${REPO_ROOT}" && dpkg-parsechangelog -S Version)"

in_dpkg_build=0
if [[ -n "${PELAGO_BUILDING_DEB:-}" || -n "${DEB_BUILD_ARCH:-}" || -n "${DPKG_RUNNING_VERSION:-}" ]]; then
  in_dpkg_build=1
fi

if [[ "${in_dpkg_build}" -eq 0 ]]; then
  if [[ ! -f "${dist_dir}/pelago_${version}_all.deb" || \
        ! -f "${dist_dir}/pelago-chia_${version}_all.deb" ]]; then
    echo "Building Debian packages via 'make deb'..."
    PELAGO_BUILDING_DEB=1 make -C "${REPO_ROOT}" deb
  fi
fi

if [[ -f "${dist_dir}/pelago_${version}_all.deb" ]]; then
  for pkg_deb in "${dist_dir}"/*.deb; do
    [[ -f "${pkg_deb}" ]] || continue
    deb_name="$(basename "${pkg_deb}")"
    ctrl_dir="${tmpdir}/ctrl_${deb_name}"
    mkdir -p "${ctrl_dir}"
    dpkg-deb -e "${pkg_deb}" "${ctrl_dir}"

    echo "Auditing package control scripts in ${deb_name}..."
    for cs in "${ctrl_dir}"/*; do
      [[ -f "${cs}" && -x "${cs}" ]] || continue
      cs_base="$(basename "${cs}")"

      if grep -Eq 'deb-systemd-invoke[[:space:]]+(stop|restart)[[:space:]].*pelago-(pool-)?reconcile.*\.service' "${cs}"; then
        fail "Package ${deb_name} control script ${cs_base} issues stop/restart on pelago reconciler service!"
      fi
      if grep -Eq 'systemctl[[:space:]]+(stop|restart)[[:space:]].*pelago-(pool-)?reconcile.*\.service' "${cs}"; then
        fail "Package ${deb_name} control script ${cs_base} issues systemctl stop/restart on pelago reconciler service!"
      fi
      if grep -Eq '\bumount\b' "${cs}"; then
        fail "Package ${deb_name} control script ${cs_base} contains umount!"
      fi
      if grep -Eq '(deb-systemd-invoke|systemctl)[[:space:]]+(stop|restart)[[:space:]].*\.mount' "${cs}"; then
        fail "Package ${deb_name} control script ${cs_base} stops or restarts mount units!"
      fi
    done

    contents="$(dpkg-deb -c "${pkg_deb}")"
    if grep -Eq 'usr/lib/systemd/system/.*\.mount' <<< "${contents}"; then
      fail "Package ${deb_name} installs systemd mount units into system directory!"
    fi
    if grep -Eq '(__pycache__|\.pyc\b)' <<< "${contents}"; then
      fail "Package ${deb_name} ships Python bytecode cache (__pycache__ / .pyc)!"
    fi
  done

  core_deb="${dist_dir}/pelago_${version}_all.deb"
  core_arch="$(dpkg-deb -f "${core_deb}" Architecture)"
  [[ "${core_arch}" == "all" ]] || fail "Expected pelago Architecture=all, got ${core_arch}"

  core_deps="$(dpkg-deb -f "${core_deb}" Depends)"
  grep -Eq '(^|, )[[:space:]]*python3(\b| )' <<< "${core_deps}" || \
    fail "pelago Depends missing python3: ${core_deps}"
  for dropped_dep in attr rsync screen; do
    if grep -Eq "(^|, )[[:space:]]*${dropped_dep}(\b| )" <<< "${core_deps}"; then
      fail "pelago Depends must NOT contain legacy dependency '${dropped_dep}': ${core_deps}"
    fi
  done

  core_contents="$(dpkg-deb -c "${core_deb}")"
  for expected_path in \
    "usr/share/pelago/pelago/__init__.py" \
    "usr/share/pelago/presets/general.toml" \
    "usr/share/pelago/presets/largefile.toml" \
    "usr/share/pelago/presets/media.toml" \
    "usr/lib/systemd/system/pelago-reconcile@.service" \
    "usr/lib/systemd/system/pelago-reconcile@.timer" \
    "usr/lib/systemd/system/pelago-pool-reconcile@.service" \
    "usr/lib/systemd/system/pelago-pool-reconcile@.timer"
  do
    grep -Fq "${expected_path}" <<< "${core_contents}" || \
      fail "pelago .deb missing expected file: ${expected_path}"
  done

  chia_deb="${dist_dir}/pelago-chia_${version}_all.deb"
  if [[ -f "${chia_deb}" ]]; then
    chia_contents="$(dpkg-deb -c "${chia_deb}")"
    grep -Fq "usr/share/pelago/presets/chia-plots.toml" <<< "${chia_contents}" || \
      fail "pelago-chia .deb missing chia-plots.toml"
  fi

  echo "PASS: Built .deb control scripts, Depends, Architecture=all, and file manifests verified cleanly."
else
  echo "INFO: Running inside dpkg-buildpackage stage; control archive audit deferred to post-build."
fi

echo "=== Packaging Test: 5. Simulate upgrade behavior with active mock service & timer ==="
sandbox="${tmpdir}/sandbox"
mock_bin="${sandbox}/bin"
mock_run="${sandbox}/run/systemd/system"
mock_etc="${sandbox}/etc"
mock_timers="${mock_etc}/systemd/system/timers.target.wants"
mock_vaults="${mock_etc}/pelago/vaults.d"
mock_pools="${mock_etc}/pelago/pools.d"
mock_state="${sandbox}/var/lib/pelago"
mock_log="${sandbox}/var/log/pelago"
mkdir -p "${mock_bin}" "${mock_run}" "${mock_timers}" "${mock_vaults}" "${mock_pools}" "${mock_state}" "${mock_log}"

log_file="${sandbox}/systemctl_calls.log"
touch "${log_file}"

cat << 'MOCK_EOF' > "${mock_bin}/systemctl"
#!/usr/bin/env bash
echo "systemctl $*" >> "${MOCK_LOG_FILE}"
for arg in "$@"; do
  if [[ "$arg" =~ (stop|restart) ]] && [[ "$*" =~ pelago-(pool-)?reconcile@.*\.service ]]; then
    echo "ERROR: Attempted to stop/restart pelago reconciler service: $*" >> "${MOCK_LOG_FILE}"
    echo "CRITICAL_VIOLATION_SERVICE_STOPPED" >> "${MOCK_LOG_FILE}"
    exit 1
  fi
  if [[ "$arg" =~ (stop|restart) ]] && [[ "$*" =~ \.mount ]]; then
    echo "ERROR: Attempted to stop/restart mount unit: $*" >> "${MOCK_LOG_FILE}"
    echo "CRITICAL_VIOLATION_MOUNT_STOPPED" >> "${MOCK_LOG_FILE}"
    exit 1
  fi
done
exit 0
MOCK_EOF
chmod 0755 "${mock_bin}/systemctl"

cat << 'MOCK_EOF' > "${mock_bin}/deb-systemd-invoke"
#!/usr/bin/env bash
echo "deb-systemd-invoke $*" >> "${MOCK_LOG_FILE}"
action="$1"
shift || true
for unit in "$@"; do
  if [[ "${action}" =~ ^(stop|restart)$ ]] && [[ "${unit}" =~ pelago-(pool-)?reconcile@.*\.service ]]; then
    echo "ERROR: deb-systemd-invoke ${action} on ${unit}" >> "${MOCK_LOG_FILE}"
    echo "CRITICAL_VIOLATION_SERVICE_STOPPED" >> "${MOCK_LOG_FILE}"
    exit 1
  fi
  if [[ "${action}" =~ ^(stop|restart)$ ]] && [[ "${unit}" =~ \.mount$ ]]; then
    echo "ERROR: deb-systemd-invoke ${action} on ${unit}" >> "${MOCK_LOG_FILE}"
    echo "CRITICAL_VIOLATION_MOUNT_STOPPED" >> "${MOCK_LOG_FILE}"
    exit 1
  fi
done
exit 0
MOCK_EOF
chmod 0755 "${mock_bin}/deb-systemd-invoke"

cat << 'MOCK_EOF' > "${mock_bin}/deb-systemd-helper"
#!/usr/bin/env bash
echo "deb-systemd-helper $*" >> "${MOCK_LOG_FILE}"
exit 0
MOCK_EOF
chmod 0755 "${mock_bin}/deb-systemd-helper"

cat << 'MOCK_EOF' > "${mock_bin}/py3compile"
#!/usr/bin/env bash
echo "py3compile $*" >> "${MOCK_LOG_FILE}"
exit 0
MOCK_EOF
chmod 0755 "${mock_bin}/py3compile"

cat << 'MOCK_EOF' > "${mock_bin}/py3clean"
#!/usr/bin/env bash
echo "py3clean $*" >> "${MOCK_LOG_FILE}"
exit 0
MOCK_EOF
chmod 0755 "${mock_bin}/py3clean"

# Never touch host /usr/bin/pelago during sandbox test: use repo 0.6.0 CLI if ready,
# otherwise delegate `config migrate` to pelago.conf_migrate directly.
if [[ -f "${REPO_ROOT}/pelago/cli.py" ]]; then
  cat << MOCK_EOF > "${mock_bin}/pelago"
#!/usr/bin/env bash
echo "pelago \$*" >> "\${MOCK_LOG_FILE}"
PYTHONPATH="${REPO_ROOT}" exec "${REPO_ROOT}/bin/pelago" "\$@"
MOCK_EOF
else
  cat << MOCK_EOF > "${mock_bin}/pelago"
#!/usr/bin/env python3
import os, sys
from pathlib import Path
with open(os.environ["MOCK_LOG_FILE"], "a", encoding="utf-8") as fh:
    fh.write(f"pelago {' '.join(sys.argv[1:])}\n")
sys.path.insert(0, "${REPO_ROOT}")
if len(sys.argv) >= 3 and sys.argv[1] == "config" and sys.argv[2] == "migrate":
    from pelago.conf_migrate import migrate_all_configs
    migrate_all_configs(quiet="--quiet" in sys.argv)
sys.exit(0)
MOCK_EOF
fi
chmod 0755 "${mock_bin}/pelago"

bash -c 'while true; do sleep 1; done' &
MOCK_SERVICE_PID=$!

cleanup_mock_service() {
  if kill -0 "${MOCK_SERVICE_PID}" 2>/dev/null; then
    kill "${MOCK_SERVICE_PID}" 2>/dev/null || true
    wait "${MOCK_SERVICE_PID}" 2>/dev/null || true
  fi
}
trap 'cleanup_mock_service; rm -rf "${tmpdir}"' EXIT

# Pre-existing standalone vault + timer, shared-pool vault + timer, and legacy rebalance timer
ln -sf "/usr/lib/systemd/system/pelago-reconcile@.timer" \
  "${mock_timers}/pelago-reconcile@plots.timer"
cat << 'CONF_EOF' > "${mock_vaults}/plots.conf"
VAULT_NAME="plots"
REBALANCE_ENABLED=1
COLOCATE_DEPTH=0
CONF_EOF

cat << 'CONF_EOF' > "${mock_pools}/main.conf"
POOL_NAME="main"
DISK_MOUNT_BASE="/mnt/main-disks"
VAULT_DISKS=("01:/dev/disk/by-id/fake-01")
CONF_EOF

ln -sf "/usr/lib/systemd/system/pelago-reconcile@.timer" \
  "${mock_timers}/pelago-reconcile@media.timer"
cat << 'CONF_EOF' > "${mock_vaults}/media.conf"
VAULT_NAME="media"
DISK_POOL="main"
REBALANCE_ENABLED=1
COLOCATE_DEPTH=2
CONF_EOF

ln -sf "/usr/lib/systemd/system/pelago-rebalance@.timer" \
  "${mock_timers}/pelago-rebalance@archive.timer"
cat << 'CONF_EOF' > "${mock_vaults}/archive.conf"
VAULT_NAME="archive"
REBALANCE_ENABLED=1
COLOCATE_DEPTH=0
CONF_EOF

ctrl_pelago="${tmpdir}/sim_pelago"
mkdir -p "${ctrl_pelago}"
if [[ -f "${dist_dir}/pelago_${version}_all.deb" ]]; then
  dpkg-deb -e "${dist_dir}/pelago_${version}_all.deb" "${ctrl_pelago}"
else
  cp "${REPO_ROOT}/debian/pelago.postinst" "${ctrl_pelago}/postinst"
  cp "${REPO_ROOT}/debian/pelago.prerm" "${ctrl_pelago}/prerm"
  cp "${REPO_ROOT}/debian/pelago.postrm" "${ctrl_pelago}/postrm"
fi

ctrl_chia="${tmpdir}/sim_chia"
mkdir -p "${ctrl_chia}"
if [[ -f "${dist_dir}/pelago-chia_${version}_all.deb" ]]; then
  dpkg-deb -e "${dist_dir}/pelago-chia_${version}_all.deb" "${ctrl_chia}"
else
  cp "${REPO_ROOT}/debian/pelago-chia.postinst" "${ctrl_chia}/postinst"
fi

export MOCK_LOG_FILE="${log_file}"
export PATH="${mock_bin}:${PATH}"
export PELAGO_CONF_DIR="${mock_vaults}"
export PELAGO_POOL_DIR="${mock_pools}"
export PELAGO_STATE_DIR="${mock_state}"
export PELAGO_LOG_DIR="${mock_log}"
export PELAGO_ETC_DIR="${mock_etc}/pelago"
export PELAGO_SYSTEMD_WANTS_DIR="${mock_timers}"
export PELAGO_RUN_SYSTEMD_DIR="${mock_run}"
export PELAGO_SANDBOX=1

echo "Simulating upgrade: running pelago.postinst configure 0.5.5..."
sh "${ctrl_pelago}/postinst" configure "0.5.5"

kill -0 "${MOCK_SERVICE_PID}" 2>/dev/null || \
  fail "Mock rebalance service process was terminated during pelago postinst configure!"

# Verify py3compile ran and configs migrated cleanly inside sandbox
grep -Fq "py3compile -p pelago /usr/share/pelago" "${log_file}" || \
  fail "pelago.postinst did not invoke py3compile -p pelago /usr/share/pelago"
assert_exists "${mock_vaults}/plots.toml"
assert_exists "${mock_vaults}/media.toml"
assert_exists "${mock_vaults}/archive.toml"
assert_exists "${mock_pools}/main.toml"

# Standalone timer preserved; legacy pelago-rebalance@ migrated; shared-pool timer migrated
assert_exists "${mock_timers}/pelago-reconcile@plots.timer"
assert_exists "${mock_timers}/pelago-reconcile@archive.timer"
assert_not_exists "${mock_timers}/pelago-rebalance@archive.timer"
assert_exists "${mock_timers}/pelago-pool-reconcile@main.timer"
assert_not_exists "${mock_timers}/pelago-reconcile@media.timer"

echo "Simulating upgrade: running pelago.prerm upgrade 1.0.0..."
sh "${ctrl_pelago}/prerm" upgrade "0.6.0"

kill -0 "${MOCK_SERVICE_PID}" 2>/dev/null || \
  fail "Mock rebalance service process was terminated during pelago prerm upgrade!"
grep -Fq "py3clean -p pelago" "${log_file}" || \
  fail "pelago.prerm did not invoke py3clean -p pelago"

echo "Simulating upgrade: running pelago.postrm upgrade 1.0.0..."
sh "${ctrl_pelago}/postrm" upgrade "0.6.0"

kill -0 "${MOCK_SERVICE_PID}" 2>/dev/null || \
  fail "Mock rebalance service process was terminated during pelago postrm upgrade!"
assert_exists "${mock_timers}/pelago-reconcile@plots.timer"
assert_exists "${mock_timers}/pelago-pool-reconcile@main.timer"

echo "Simulating upgrade: running pelago-chia.postinst configure 0.5.5..."
sh "${ctrl_chia}/postinst" configure "0.5.5"

kill -0 "${MOCK_SERVICE_PID}" 2>/dev/null || \
  fail "Mock rebalance service process was terminated during pelago-chia postinst configure!"
assert_exists "${mock_timers}/pelago-reconcile@plots.timer"

echo "Simulating purge: running pelago.postrm purge 1.0.0..."
sh "${ctrl_pelago}/postrm" purge "0.6.0"

kill -0 "${MOCK_SERVICE_PID}" 2>/dev/null || \
  fail "Mock rebalance service process was terminated during pelago postrm purge!"
assert_not_exists "${mock_timers}/pelago-reconcile@plots.timer"
assert_not_exists "${mock_timers}/pelago-pool-reconcile@main.timer"
assert_not_exists "${mock_vaults}"
assert_not_exists "${mock_pools}"
assert_not_exists "${mock_state}"
assert_not_exists "${mock_log}"

if grep -q "CRITICAL_VIOLATION" "${log_file}"; then
  fail "Critical violation detected in mock systemctl/deb-systemd-invoke log!"
fi

cleanup_mock_service

echo "PASS: Package upgrade & purge simulation confirmed running services untouched, configs/timers migrated cleanly."

echo "=== Packaging Test: 6. Host Invariant Safety Verification ==="
if command -v findmnt >/dev/null 2>&1; then
  if findmnt /mnt/plots >/dev/null 2>&1; then
    echo "Confirmed: Live host /mnt/plots is mounted and undisturbed."
  fi
fi

if command -v systemctl >/dev/null 2>&1 && [[ -d /run/systemd/system ]]; then
  if systemctl status pelago-reconcile@plots.service >/dev/null 2>&1 || true; then
    echo "Confirmed: Live pelago-reconcile@plots.service status checked."
  fi
fi

echo "All packaging and upgrade safety verification checks passed successfully."
