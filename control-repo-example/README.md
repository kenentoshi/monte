# Control Repo

The private configuration of one monte installation: its colos, each
host's deployment configs, and its prod strategies. Rules for changing it are
in [AGENTS.md](AGENTS.md); how strategies are version-controlled is in
[prod/README.md](prod/README.md).

This folder is monte's example of one. Its configs use placeholder
values (documentation addresses, a `your-org` repo URL, and
`rclone.conf.example`), which the deployment helper refuses, so nothing can be
deployed from it as it is.

## Set Up Your Own

1. Copy this folder into a new private repo, beside your monte
   checkout:

   ```sh
   cp -R monte/control-repo-example ~/git/monte-control
   cd ~/git/monte-control
   git init -b main
   git remote add origin git@github.com:<your-org>/monte-control.git
   ```

2. Point your shell at it, on every control host (laptop or sandbox):

   ```sh
   export MONTE_CONTROL_REPO=~/git/monte-control
   ```

3. List your colos in `deploy/colos.csv`. For consistency with the examples,
   use `fal` for Falkenstein, `tok` for Tokyo, `nova` for Northern Virginia
   and `lon` for London. Tardis fallback recognizes all four as replay
   destinations. Choose a distinct name for any other location and reserve `trds`
   for the Tardis archive.
4. For each host, rename or copy a folder under `deploy/hosts/` and replace
   its example values: `host`, `repo_url`, and the services config's `colo`
   and `recorders`. Copy `deploy/rclone.conf.example` to `deploy/rclone.conf`
   (git-ignored), fill it in, and point `local_rclone_config_path` at
   `../../rclone.conf`.
5. Validate and deploy from monte; see [AGENTS.md](AGENTS.md#deploying)
   and monte's `docs/operations/deployment.md`.
6. Commit and push. The deployment helper executes only committed configs.
