# pelago

Debian-packaged multi-vault JBOD union manager and **split-level free-space equalizer** backed by independent `ext4` filesystems pooled under `mergerfs`.

Losing any single physical drive loses **only** the data stored on that drive while surviving drives remain mounted and accessible across reboots.

## Packages

Building this repository (`make`) produces two `lintian`-clean Debian packages:

1. **`pelago`** (`dist/pelago_0.3.0_all.deb`): Workload-agnostic multi-vault manager (`/usr/bin/pelago`), presets (`media`, `largefile`, `general`), per-vault `pelago-rebalance@<vault>.timer`, live `hot-add` / `hot-remove`, zero-downtime `migrate`, and configurable **folder split-level co-location** (`COLOCATE_DEPTH` & `COLOCATE_RULES`).
2. **`pelago-chia`** (`dist/pelago-chia_0.3.0_all.deb`): Optional auxiliary Chia farming integration providing the `chia-plots` preset, active BladeBit plotter guard, Chia harvester `post-drain.d` hook, `pelago-chia-reclaim-zfs` helper, and zero-downtime upgrade migration from `chia-plot-vault`.

## Folder Split-Level Co-Location (`COLOCATE_DEPTH` & `COLOCATE_RULES`)

In `/etc/pelago/vaults.d/<vault>.conf`:

```bash
COLOCATE_DEPTH=2
COLOCATE_RULES=(
  "series:2"      # series/ spans drives; series/<showname> stays together on 1 drive
  "movies:2"      # movies/ spans drives; movies/<title> stays together on 1 drive
  # "music:3"     # music/ & music/<artist>/ span drives; music/<artist>/<album> stays on 1 drive
  # "downloads:0" # individual files land and rebalance independently
)
```

- **At write time**: `pelago` mirrors spanning directories (`depth < target_depth`, e.g. `series/`, `movies/`) across all active `RW` branches and uses `category.create=mspmfs`. Creating `series/Severance` selects the drive with the most free space across all drives, while subsequent `Season 01/`, `Season 02/`, subtitles, and artwork inside `series/Severance` remain locked onto that same drive.
- **At rebalance & migration time**: Directories shallower than the target depth are never moved as a block; directories at the target depth (`series/<showname>`) are moved and verified as indivisible atomic units, and split units are automatically consolidated onto a single drive.

## Build & Install

```bash
cd ~/Projects/pelago
make          # runs tests/smoke-test.sh, builds both .deb packages, and runs lintian
sudo apt install ./dist/pelago_0.3.0_all.deb               # core package
sudo apt install ./dist/pelago_0.3.0_all.deb ./dist/pelago-chia_0.3.0_all.deb  # with Chia support
```

## Quick Start (Media Vault Example)

```bash
sudo pelago init media --preset media --mount /mnt/media
# Edit /etc/pelago/vaults.d/media.conf and add VAULT_DISKS=("01:/dev/disk/by-id/...")
sudo pelago setup media
pelago status
pelago rebalance media --plan
```

## Legacy `chia-plot-vault` Upgrade Note

Installing `pelago` + `pelago-chia` replaces `chia-plot-vault` in-place, migrates `/etc/chia-plot-vault/vault.conf` to `/etc/pelago/vaults.d/plots.conf`, and hands off periodic balancing to `pelago-rebalance@plots.timer` without unmounting `/mnt/plots`. Note that `chia-plot-vault` (v0.2.1) remains in `dpkg` `rc` state after replacement; avoid running `apt purge chia-plot-vault` / `dpkg --purge chia-plot-vault` while `/mnt/plots` is actively mounted, as the legacy v0.2.1 `postrm` script stops and deletes `mnt-plots.mount` (if ever purged during a maintenance window, re-run `sudo pelago setup plots --skip-fail-test` to re-render the mount units).
