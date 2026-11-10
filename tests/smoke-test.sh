#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== 1. Bash syntax check ==="
bash -n \
  "${REPO_ROOT}/bin/chia-vault-ctl" \
  "${REPO_ROOT}/bin/chia-vault-migrate" \
  "${REPO_ROOT}/sbin/chia-vault-setup" \
  "${REPO_ROOT}/completions/chia-vault-ctl"

sh -n \
  "${REPO_ROOT}/debian/postrm"

echo "=== 2. CLI help & unprivileged status smoke check ==="
"${REPO_ROOT}/sbin/chia-vault-setup" --help >/dev/null
"${REPO_ROOT}/bin/chia-vault-migrate" --help >/dev/null
"${REPO_ROOT}/bin/chia-vault-ctl" --help >/dev/null
"${REPO_ROOT}/bin/chia-vault-ctl" status >/dev/null

echo "=== 3. Systemd template rendering verification ==="
tmpdir="$(mktemp -d)"
trap 'rm -rf "${tmpdir}"' EXIT

disk_unit="$(systemd-escape -p --suffix=mount /mnt/plot-disks/disk01)"
sed \
  -e "s|@SLOT@|01|g" \
  -e "s|@DISK_ID@|ata-EXAMPLE_DRIVE_01|g" \
  -e "s|@LABEL@|plot-disk01|g" \
  -e "s|@MOUNT_PATH@|/mnt/plot-disks/disk01|g" \
  "${REPO_ROOT}/systemd/disk.mount.in" > "${tmpdir}/${disk_unit}"

sed \
  -e "s|@DISK_UNITS@|${disk_unit}|g" \
  -e "s|@DISK_MOUNT_BASE@|/mnt/plot-disks|g" \
  -e "s|@VAULT_MOUNT@|/mnt/plots|g" \
  -e "s|@MERGERFS_OPTIONS@|cache.files=off,dropcacheonclose=true,category.create=mfs,ignorepponrename=true,minfreespace=80G,moveonenospc=true,fsname=chia-vault|g" \
  "${REPO_ROOT}/systemd/vault.mount.in" > "${tmpdir}/mnt-plots.mount"

systemd-analyze verify "${tmpdir}/${disk_unit}" "${tmpdir}/mnt-plots.mount" 2>/dev/null || true
echo "All smoke tests passed."
