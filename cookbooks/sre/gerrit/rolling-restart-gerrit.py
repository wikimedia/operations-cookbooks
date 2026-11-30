"""Gerrit rolling restart cookbook."""

import logging
from datetime import timedelta

from cumin import nodeset
from spicerack.decorators import retry
from spicerack.remote import RemoteExecutionError, RemoteHosts
from wmflib.interactive import ensure_shell_is_durable

from cookbooks.sre import CookbookBase, CookbookRunnerBase
from cookbooks.sre.gerrit import hiera_value

logger = logging.getLogger(__name__)


class RollingRestart(CookbookBase):
    """Restart Gerrit on all the Gerrit hosts, the primary last.

    The cookbook runs sre.gerrit.restart-gerrit on each host of the A:gerrit alias, one at a time:
    the replicas first, then the primary (profile::gerrit::active_host in hiera). After each restart,
    it checks that Gerrit answers on the host, and stops if it does not.
    sre.gerrit.restart-gerrit asks for a confirmation before each host.

    Usage example:
        cookbook sre.gerrit.rolling-restart-gerrit
    """

    def get_runner(self, args):
        """Creates Spicerack runner."""
        return RollingRestartRunner(args, self.spicerack)


class RollingRestartRunner(CookbookRunnerBase):
    """Runner class for executing the Gerrit rolling restart."""

    max_concurrency = 1
    lock_ttl = 3600  # sre.gerrit.restart-gerrit waits for the operator before each host

    def __init__(self, args, spicerack) -> None:
        """Initialize runner."""
        ensure_shell_is_durable()

        self.spicerack = spicerack

        self.gerrit_hosts = spicerack.remote().query("A:gerrit")
        gerrit_fqdns = list(self.gerrit_hosts.hosts)
        primary_fqdn = hiera_value(spicerack.puppet_server(), gerrit_fqdns[0], "profile::gerrit::active_host")
        if primary_fqdn not in gerrit_fqdns:
            raise RuntimeError(f"The primary from hiera ({primary_fqdn}) is not in A:gerrit: {gerrit_fqdns}")

        # Replicas first: a restart problem stops the cookbook before it reaches the primary.
        self.ordered_fqdns = [fqdn for fqdn in gerrit_fqdns if fqdn != primary_fqdn] + [primary_fqdn]

    @property
    def runtime_description(self) -> str:
        """Returns a nicely formatted message describing what we're doing."""
        host_names = [fqdn.split(".")[0] for fqdn in self.ordered_fqdns]
        return f"on {', '.join(host_names[:-1])}, then {host_names[-1]} (primary)"

    @retry(
        tries=12,
        delay=timedelta(seconds=10),
        backoff_mode="constant",
        exceptions=(RemoteExecutionError,),
        failure_message="Gerrit does not answer yet",
    )
    def _check_gerrit_answers(self, remote_host: RemoteHosts) -> None:
        """Raise if Gerrit does not serve a Git fetch on the host."""
        remote_host.run_sync(
            "/usr/bin/curl -sSf --max-time 10 -o /dev/null "
            "'http://127.0.0.1:8080/r/test/gerrit-ping.git/info/refs?service=git-upload-pack'",
            is_safe=True,
            print_progress_bars=False,
            print_output=False,
        )

    def run(self) -> None:
        """Entrypoint to execute cookbook."""
        for fqdn in self.ordered_fqdns:
            host_name = fqdn.split(".")[0]
            self.spicerack.run_cookbook("sre.gerrit.restart-gerrit", ["--host", host_name], raises=True)
            try:
                self._check_gerrit_answers(self.gerrit_hosts.get_subset(nodeset(fqdn)))
            except RemoteExecutionError as e:
                raise RuntimeError(
                    f"Gerrit does not answer on {host_name} after its restart, so the cookbook stops before "
                    f"proceeding. Check journalctl -u gerrit on {host_name}."
                ) from e
