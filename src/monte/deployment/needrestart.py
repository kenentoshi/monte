"""Keep needrestart from restarting monte services or NATS after package
upgrades; see docs/operations/deployment.md#automatic-restarts."""

from __future__ import annotations

import shlex

NEEDRESTART_CONF_DIR = "/etc/needrestart/conf.d"
NEEDRESTART_DROPIN_PATH = f"{NEEDRESTART_CONF_DIR}/monte.conf"
# Ubuntu's unattended upgrades run needrestart, which restarts every service
# whose binary or libraries changed. A rebuild replaces the monte binaries
# in place, so the next upgrade window would restart every monte service:
# strategies come back up Stopped, and recorders split a window's segments.
# Mapping the units to 0 defers them; the operator restarts them instead.
NEEDRESTART_DROPIN = (
    "# Never restart monte services automatically after package upgrades.\n"
    "# Strategies come back up Stopped, and recording splits segments mid-window;\n"
    "# restart what a rebuild replaced yourself instead.\n"
    "$nrconf{override_rc}->{qr(^monte-)} = 0;\n"
)
# nats-server links libc, so a libc6 upgrade would restart it too.
NEEDRESTART_NATS_DROPIN = (
    "# Restarting NATS shuts down every live strategy.\n"
    "$nrconf{override_rc}->{qr(^nats-server)} = 0;\n"
)


def needrestart_exclusion_command(become: str, *, nats: bool) -> str:
    # Written on every run, since the file is ours alone, and only where
    # needrestart is installed.
    conf_dir = shlex.quote(NEEDRESTART_CONF_DIR)
    dropin = shlex.quote(NEEDRESTART_DROPIN_PATH)
    text = shlex.quote(NEEDRESTART_DROPIN + (NEEDRESTART_NATS_DROPIN if nats else ""))
    return (
        f"if [ -d {conf_dir} ]; then "
        f"printf %s {text} | {become}tee {dropin} >/dev/null; fi"
    )
