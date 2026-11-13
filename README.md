# chia-plot-vault

Debian-packaged management, provisioning, and zero-downtime migration toolkit for a **non-redundant, single-namespace Chia plot vault** (`/mnt/plots`).

Each drive is formatted independently with plot-tuned `ext4` (`-m 0 -T largefile4`, <0.05% filesystem overhead) and pooled at the file level via `mergerfs` (`category.create=mfs`, `cache.files=off`, `minfreespace=80G`). Losing any single drive loses **only** the plots stored on that drive—surviving plots remain accessible and online across reboots.

## Package Contents

Installing the `.deb` deploys:

| Path | Description |
| :--- | :--- |
| `/etc/chia-plot-vault/vault.conf` | Conffile defining target drive IDs, mountpoints, `mergerfs` options, and legacy migration sources |
| `/usr/sbin/chia-vault-setup` | Hardware-verified drive partitioning/formatting, `chattr +i` root-pool protection, systemd `.mount` unit generation, and single-drive failure verification |
| `/usr/bin/chia-vault-migrate` | Unprivileged zero-downtime plot migration (`rsync` hidden temp files + atomic rename + `--remove-source-files`) with detached `screen` mode |
| `/usr/bin/chia-vault-rebalance` | Automatic free-space equalizer (`chia-vault-rebalance.timer`) that copies plots via `.rebalance.*.tmp` onto the least-full drive whenever drives become imbalanced |
| `/usr/bin/chia-vault-ctl` | Unified status inspector, `rebalance` summary, live `hot-add` / `hot-remove` branch controller, and post-migration ZFS cleanup (`reclaim-zfs`) |
| `/usr/share/chia-plot-vault/systemd/` | Templates (`disk.mount.in`, `vault.mount.in`) rendered by `chia-vault-setup` |
| `/usr/share/bash-completion/completions/chia-vault-ctl` | Bash tab-completion for `chia-vault-ctl` and `chia-vault-migrate` |

## Build & Install

```bash
cd ~/Projects/chia-plot-vault
make          # runs smoke tests, builds dist/chia-plot-vault_0.1.0_all.deb, and runs lintian
sudo apt install ./dist/chia-plot-vault_0.1.0_all.deb
```

## Workflow

### 1. Review Configuration (Optional)
Edit `/etc/chia-plot-vault/vault.conf` if adding or changing drives (`VAULT_DISKS`).

### 2. Initialize & Mount the Vault
```bash
sudo chia-vault-setup
```

### 3. Switch Active Plotter & Start Zero-Downtime Plot Migration
Point your Chia BladeBit plotting destination to `/mnt/plots`, then drain `/portable/plots` (1 sequential stream) and `/tank/bulk/plots` (2 parallel streams):

```bash
chia-vault-migrate --start-background
chia-vault-migrate --status
chia-vault-ctl status
```

### 4. Reclaim Empty Legacy ZFS Datasets (Post-Migration)
Once `chia-vault-ctl status` shows `0` `.plot` and `0` `.tmp` files remaining in `/portable/plots` and `/tank/bulk/plots`:

```bash
sudo chia-vault-ctl reclaim-zfs
```

### 5. Hot-Swapping or Adding Drives Later
- **Detach a dying/failed drive live without stopping Chia harvester**:
  ```bash
  sudo chia-vault-ctl hot-remove disk02
  ```
- **Attach a replacement or newly added drive live**:
  Add the new disk to `VAULT_DISKS` in `/etc/chia-plot-vault/vault.conf` and run `sudo chia-vault-setup --skip-fail-test` (or `sudo chia-vault-ctl hot-add disk02`).
