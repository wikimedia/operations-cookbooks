"""Gerrit Cookbooks"""
from cumin.transports import Command

__title__ = __doc__
__owner_team__ = "Collaboration Services"
GERRIT_DIR_PREFIX = '/srv/gerrit/'
GERRIT_BACKUP_PREFIX = '/srv/backup/'
GERRIT_DIRS = ['All-Users',
               'data',
               'git',
               'plugins',
               'replication']
TARGET_ALERTS = "GerritHAProxyServiceUnavailable|GerritHAProxyBackendUnavailable"
TARGET_ALERTS_MATCHERS = [{'name': 'alertname', 'value': TARGET_ALERTS, 'isRegex': True}]


def unit_property(host, prop: str) -> str:
    """Return a property of the gerrit.service unit as loaded by systemd on a single host."""
    result = next(host.run_sync(
        Command(f"systemctl show -p {prop} --value gerrit.service", timeout=60),
        is_safe=True,
        print_progress_bars=False,
        print_output=False,
    ), None)
    if result is None:
        raise RuntimeError(f"No output from systemctl show -p {prop} on {host}")
    return result[1].message().decode().strip()


def hiera_value(puppet_server, fqdn: str, key: str) -> str:
    """Return the value of a hiera key for a host, as the last line of a puppet lookup."""
    return puppet_server.hiera_lookup(fqdn, key).splitlines()[-1].strip()


def has_replica_flag(host) -> bool:
    """Whether the loaded gerrit.service definition starts Gerrit with --replica."""
    return " --replica" in unit_property(host, "ExecStart")


def check_unit_is_puppet_managed(host) -> None:
    """Refuse a gerrit.service that systemd loads from anything else than the unit file puppet manages.

    Puppet writes the unit in /lib/systemd/system. A manual failover as described on wikitech (`systemctl edit
    --full`, used during T439025) leaves a copy in /etc/systemd/system, and `systemctl edit` a drop-in in
    /etc/systemd/system/gerrit.service.d/. systemd prefers both, and puppet does not remove them when they differ
    from its unit, so puppet's --replica flag would be ignored and the host would keep starting as a primary
    whatever hiera says.
    """
    path = unit_property(host, "FragmentPath")
    dropins = unit_property(host, "DropInPaths")
    if not path:
        raise RuntimeError(f"gerrit.service has no unit file on {host}.")
    if path.startswith("/etc/") or dropins:
        extra = f" with the drop-ins {dropins}" if dropins else ""
        raise RuntimeError(
            f"gerrit.service on {host} is loaded from {path}{extra}, not only from the unit puppet manages in "
            "/lib/systemd/system. `systemctl revert gerrit.service` removes a local copy, drop-ins and a mask: check "
            "first that nothing in them must be kept (for a copy: diff -b -B /etc/systemd/system/gerrit.service "
            "/lib/systemd/system/gerrit.service)."
        )
