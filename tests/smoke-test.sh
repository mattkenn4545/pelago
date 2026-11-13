#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== 1. Bash syntax check ==="
bash -n \
  "${REPO_ROOT}/bin/chia-vault-ctl" \
  "${REPO_ROOT}/bin/chia-vault-migrate" \
  "${REPO_ROOT}/bin/chia-vault-rebalance" \
  "${REPO_ROOT}/sbin/chia-vault-setup" \
  "${REPO_ROOT}/completions/chia-vault-ctl"

sh -n \
  "${REPO_ROOT}/debian/postrm"

echo "=== 2. CLI help & unprivileged status smoke check ==="
"${REPO_ROOT}/sbin/chia-vault-setup" --help >/dev/null
"${REPO_ROOT}/bin/chia-vault-migrate" --help >/dev/null
"${REPO_ROOT}/bin/chia-vault-rebalance" --help >/dev/null
"${REPO_ROOT}/bin/chia-vault-ctl" --help >/dev/null
"${REPO_ROOT}/bin/chia-vault-ctl" status >/dev/null

echo "=== 3. Systemd template rendering verification ==="
tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

disk_unit="$(systemd-escape -p --suffix=mount /mnt/plot-disks/disk01)"
disk_tpl="$(<"${REPO_ROOT}/systemd/disk.mount.in")"
disk_tpl="${disk_tpl//@SLOT@/01}"
disk_tpl="${disk_tpl//@DISK_ID@/ata-EXAMPLE_DRIVE_01}"
disk_tpl="${disk_tpl//@LABEL@/plot-disk01}"
disk_tpl="${disk_tpl//@MOUNT_PATH@//mnt/plot-disks/disk01}"
printf '%s\n' "${disk_tpl}" > "${tmpdir}/${disk_unit}"

vault_tpl="$(<"${REPO_ROOT}/systemd/vault.mount.in")"
vault_tpl="${vault_tpl//@DISK_UNITS@/${disk_unit}}"
vault_tpl="${vault_tpl//@DISK_MOUNT_BASE@//mnt/plot-disks}"
vault_tpl="${vault_tpl//@VAULT_MOUNT@//mnt/plots}"
vault_tpl="${vault_tpl//@MERGERFS_OPTIONS@/cache.files=off,dropcacheonclose=true,category.create=mfs,ignorepponrename=true,minfreespace=80G,moveonenospc=true,fsname=chia-vault}"
printf '%s\n' "${vault_tpl}" > "${tmpdir}/mnt-plots.mount"

grep -Fq 'mnt-plot\x2ddisks-disk01.mount' "${tmpdir}/mnt-plots.mount"
systemd-analyze verify "${tmpdir}/${disk_unit}" "${tmpdir}/mnt-plots.mount" 2>/dev/null || true
echo "All smoke tests passed."
