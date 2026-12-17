# Deploying GLHE on the server (cnc)

The app runs on **cnc-wsl**: the WSL Ubuntu of the standard Windows user `cnc` on the home PC (MVLGG), Linux user `general`, reached with `ssh general@cnc-wsl` over Tailscale. It moved there from gram (the admin account's WSL) on 2026-11-27; gram keeps Cockpit and an old copy of the data, with the GLHE services disabled. cnc's WSL only runs while `cnc` is signed in to Windows (locking is fine; **never sign `cnc` out**).

The app runs in a **rootless Podman container**, started by a **systemd user service**. The public reaches it at **https://glhe.venumuddula.com** through a **Cloudflare Tunnel**; Tailscale is only used for SSH and Cockpit.

| What | URL |
|---|---|
| GLHE app (public) | https://glhe.venumuddula.com |
| From cnc itself, or through `ssh -L 5006:127.0.0.1:5006 general@cnc-wsl` | http://localhost:5006/app |
| App usage (sessions, CPU, memory, logs; private mode only) | http://localhost:5006/admin (same SSH tunnel) |
| Machine + containers (Cockpit, tailnet only) | https://cockpit.venumuddula.com (redirects to https://gram-wsl.tailbc2832.ts.net) |

```
browser ──► Cloudflare ──tunnel──► cloudflared on cnc ──► 127.0.0.1:5006 ──► container "glhe" (panel serve)
                                                                     ├─ /data           ← ~/glhe-data (outputs, temp)
                                                                     ├─ .../LocalData   ← ~/glhe-data/LocalData (HydroLAKES, etc.)
                                                                     └─ CDSAPI_RC       ← ~/.cdsapirc (read-only)
```

## First-time setup

One-time root steps (already done on cnc): `apt install podman dbus-user-session uidmap` and `loginctl enable-linger general`.

The server runs from its own clean clone, `~/glhe-deploy`, so a work-in-progress checkout (`~/glhe`) never affects the live app.

```bash
git clone https://github.com/manishvenu/Global-Lake-Hydrology-Explorer.git ~/glhe-deploy
cd ~/glhe-deploy
deploy/run.sh                                        # build image, start service (first build: ~10 min)
```

Then put it online with the Cloudflare Tunnel (see "Custom domain" below).

API keys other than Copernicus go in `~/.config/glhe/secrets.env` (one `KEY=value` per line, `chmod 600`), for example `DAHITI_API_KEY=...` for DAHITI water levels. `run.sh` passes the file to the container if it exists; products whose key is missing are skipped.

Data lives in `~/glhe-data` (override with `GLHE_DATA`). `~/glhe-data/LocalData` must be filled by hand from the original sources; CLAY does not download it. The recipe is `docs/source/rebuild_localdata.md`.

## Updating

```bash
cd ~/glhe-deploy && git pull && deploy/run.sh
```

`deploy/run.sh --no-build` restarts without rebuilding. Settings are environment variables at the top of `run.sh` (`GLHE_PORT`, `GLHE_MEMORY`, `GLHE_ORIGIN`, ...).

## Day to day

```bash
systemctl --user status container-glhe        # running?
journalctl --user -u container-glhe -f        # live logs (app + CLAY runs)
podman stats glhe                             # CPU / memory of the container
systemctl --user restart container-glhe       # restart
systemctl --user stop container-glhe          # stop (until next boot or start)
du -sh ~/glhe-data/*                          # disk used by outputs and data
```

Rolling back: `git checkout <older commit> && deploy/run.sh`.

## Public mode

Public mode adds guards for strangers (see `GLHE/LIME/public.py`): each run stops after 45 min; lakes over 10,000 km² (or of unknown size) and lakes already processed cannot be run; each visitor gets one run per 10 min; only the visitor who started a run can cancel it; a "not validated" banner is shown; and the Panel `/admin` page is **off**.

```bash
mkdir -p ~/.config/glhe && echo GLHE_PUBLIC=1 > ~/.config/glhe/deploy.env   # remembered by run.sh
deploy/run.sh --no-build
```

Limits are set in the same `deploy.env` (`GLHE_MAX_RUN_MINUTES`, `GLHE_MAX_LAKE_AREA_KM2`, `GLHE_COOLDOWN_MINUTES`). To take the site offline: `systemctl --user stop cloudflared-glhe` (the app keeps running, reachable over SSH). To run it without the public guards, set `GLHE_PUBLIC=0` and `deploy/run.sh --no-build`, but only with the tunnel stopped. Big lakes for the public site: run them while private (or from `~/glhe-deploy` with `podman exec -w /data glhe /opt/conda/bin/python -m GLHE.LIME.run_clay <id>`); they then open for everyone from the cache.

**Never expose Cockpit (`:9090`) publicly** (no Funnel, no Cloudflare Tunnel route).

Cockpit's addresses: `tailscale serve` (tailnet only) publishes it at
`https://gram-wsl.tailbc2832.ts.net` (port 443) and `:9090`; both are listed in
`Origins` in `/etc/cockpit/cockpit.conf`. `https://cockpit.venumuddula.com` is
only a Cloudflare redirect rule (DNS record `cockpit` AAAA `100::`, proxied,
plus Rules → Redirect Rules: `http.host eq "cockpit.venumuddula.com"` → 302 to
the tailnet address). No Cockpit traffic goes through Cloudflare, so it still
works only on the tailnet.

## Custom domain (Cloudflare Tunnel)

https://glhe.venumuddula.com reaches the same app through a Cloudflare Tunnel:
`cloudflared` on cnc connects *out* to Cloudflare and Cloudflare sends visitors
down that connection to `http://127.0.0.1:5006` (no open ports, no public IP).
Tailscale Funnel is no longer used.

- Program: `~/.local/bin/cloudflared`; settings: `~/.cloudflared/config.yml`;
  the tunnel's secret: `~/.cloudflared/<id>.json` (never commit it).
- Service: `systemctl --user status cloudflared-glhe` (restart / stop the same way;
  logs: `journalctl --user -u cloudflared-glhe -f`).
- The app must allow the address: `GLHE_ORIGIN` in run.sh lists every public
  host, comma-separated.
- Set up with: `cloudflared tunnel login`, `cloudflared tunnel create glhe`,
  `cloudflared tunnel route dns glhe glhe.venumuddula.com`, then the config
  file and the user service above.

## Where the data lives on this server

Everything CLAY reads is on cnc's disk. GLHE does not serve this data to anyone and S3 is not used. To rebuild any of it from the original sources, follow `docs/source/rebuild_localdata.md` (sources, licences, credit lines, converter commands).

| What | On cnc | Inside the container | Size |
|---|---|---|---|
| HydroLAKES (search, outlines, every CLAY run) | `~/glhe-data/LocalData/HydroLAKES_polys_v10.parquet` | `/app/GLHE/CLAY/LocalData/HydroLAKES_polys_v10.parquet` | 0.9 GB |
| ERA5-Land monthly (tp, e, ro) | `~/glhe-data/LocalData/zarr/ERA5.zarr` | `/app/GLHE/CLAY/LocalData/zarr/ERA5.zarr` | 13 GB |
| CRU TS 4.07 (pre, pet) | `~/glhe-data/LocalData/zarr/CRUTS.zarr` | `/app/GLHE/CLAY/LocalData/zarr/CRUTS.zarr` | 0.4 GB |
| Lake tiles for the globe | `~/glhe-tiles/HydroLAKES_polys_v10.pmtiles` | `/tiles/...` (read-only) | 0.9 GB |
| CLAY results (one folder per lake) | `~/glhe-data/LakeOutputDirectory/` | `/data/LakeOutputDirectory/` | grows |

CLAY checks `LocalData/` first. `run.sh` mounts `~/glhe-data/LocalData` into the container.

### Turning off public data serving

By default `run.sh` still serves `zarr/` and `HydroLAKES/` publicly under `https://glhe.venumuddula.com/` (`GLHE_SERVE_DATA=1`). The author has decided to stop this. To do it (a documented step; run it when ready):

```bash
echo GLHE_SERVE_DATA=0 >> ~/.config/glhe/deploy.env
cd ~/glhe-deploy && deploy/run.sh --no-build
curl -sI https://glhe.venumuddula.com/zarr/ERA5.zarr/.zmetadata | head -1   # should no longer be 200
```

With it off, only the app and the lake tiles are served.

## Backups

The inputs can be rebuilt from their sources (`docs/source/rebuild_localdata.md`), but that is slow, and the ERA5-Land fix for the bad Sep 2022 to Feb 2024 months is expensive to redo. The lake outputs cannot be rebuilt without rerunning CLAY. `deploy/backup_chunks.sh` is a chunked, restartable `rsync` backup of `~/glhe-data/LocalData`, `~/glhe-data/LakeOutputDirectory` and `~/glhe-tiles`: each Zarr variable is copied in small time slabs, a finished chunk is recorded in `DEST/.backup-done`, and the script can be killed or lose its network at any point and simply be run again to resume. Progress goes to `DEST/.backup.log`.

```bash
# On the server: copy to a Windows drive (WSL path, e.g. D: is /mnt/d)
deploy/backup_chunks.sh local /mnt/d/glhe-backup

# On another machine: pull from the server over ssh (GLHE_BACKUP_HOST defaults to general@cnc-wsl)
deploy/backup_chunks.sh remote ~/glhe-backup
```

It prints `ALL DONE` when every chunk is copied. To resume after an interruption, run the same command again. To make a fresh full copy, delete `DEST/.backup-done`. Keep deploy secrets (`~/.config/glhe`, `~/.cloudflared`) out of ordinary backups, or back them up separately and encrypted.

## Lake tiles (every lake on the globe)

The globe draws all 1.4 million HydroLAKES lakes from one vector-tile file,
`HydroLAKES_polys_v10.pmtiles` (~0.9 GB, layer `lakes`). Build it (about 30
minutes) with `GLHE/CLAY/data_access/aws_zarr_templates/hydrolakes_to_pmtiles.py`.

The browser gets it from this server: if `~/glhe-tiles/HydroLAKES_polys_v10.pmtiles`
  exists and `GLHE_LAKE_TILES_URL` is not set, `run.sh` mounts just that file
  read-only and the app serves it at `/tiles/HydroLAKES_polys_v10.pmtiles`.

Without tiles (or with `GLHE_LAKE_TILES_URL=` empty) the globe works as before:
clicks look the lake up in HydroLAKES instead.

## Monitoring

- **Cockpit** (https://cockpit.venumuddula.com, tailnet only, log in as `manishrv`): CPU, memory, disk and network for gram only. GLHE now runs on cnc, so use `systemctl --user status container-glhe` and `podman stats glhe` there.
- **Panel admin** (`http://localhost:5006/admin` over `ssh -L 5006:127.0.0.1:5006 general@cnc-wsl`; private mode only): who is using the app right now, per-session CPU/memory, and app logs.
- **Disk**: Cockpit's *Storage* page shows the whole disk. Big GLHE files: see "Where the data lives on this server" (about 15 GB of inputs in `~/glhe-data/LocalData` plus the 0.9 GB tiles); `du -sh ~/glhe-data/* ~/glhe-data/LocalData/*`.
- **Tailscale admin console**: which devices are connected.

## Security

- Rootless: the container runs as your own unprivileged user (`--userns=keep-id`), with every Linux capability dropped and `no-new-privileges`.
- Read-only root file system; only `~/glhe-data` and `/tmp` are writable. The container cannot see the rest of your home directory.
- Memory capped (`GLHE_MEMORY`, default 5g) and at most 512 processes.
- The port is bound to `127.0.0.1`; the only way in from outside is the Cloudflare Tunnel (`glhe.venumuddula.com`). Tailscale does not serve the app (Funnel and serve for `:8443` are off).
- The ERA5 key is mounted read-only and other keys come from `secrets.env`; none are baked into the image.
