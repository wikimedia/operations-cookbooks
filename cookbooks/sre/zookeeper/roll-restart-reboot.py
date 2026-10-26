"""Zookeeper roll operations cookbook."""

import logging

from argparse import ArgumentParser
from datetime import timedelta

from spicerack.remote import RemoteExecutionError, RemoteHosts
from spicerack.decorators import retry
from cookbooks.sre import SREBatchBase, SREBatchRunnerBase

logger = logging.getLogger(__name__)

ALLOWED_ALIASES = [
    "zookeeper-main-eqiad",
    "zookeeper-main-codfw",
    "zookeeper-druid-public",
    "zookeeper-druid-analytics",
    "zookeeper-analytics",
    "zookeeper-flink-eqiad",
    "zookeeper-flink-codfw",
]

constant_retries = retry(
    tries=60,
    delay=timedelta(seconds=30),
    backoff_mode="constant",
    exceptions=(RemoteExecutionError,),
)


class ZookeeperRestartReboot(SREBatchBase):
    """Cookbook to perform a rolling reboot/restart ofzookeeper

    Usage example:
        cookbook sre.zookeeper.roll-restart-reboot \
           --reason "Rolling reboot to pick up new kernel" reboot

        cookbook sre.zookeeper.roll-restart-reboot \
        --reason "Rolling restart to pick new OpenSSL" restart_daemons

    """

    batch_default = 1
    grace_sleep = 120

    def argument_parser(self) -> ArgumentParser:
        """Parse arguments"""
        parser = super().argument_parser()
        for action in parser._actions:
            if action.dest == "alias":
                action.choices = ALLOWED_ALIASES
        return parser

    def get_runner(self, args):
        """As specified by Spicerack API."""
        return ZookeeperRestartRebootRunner(args, self.spicerack)


class ZookeeperRestartRebootRunner(SREBatchRunnerBase):
    """Roll reboot/restart a zookeeper ensemble"""

    @property
    def allowed_aliases(self):
        """Required by SREBatchRunnerBase"""
        return ALLOWED_ALIASES

    @property
    def restart_daemons(self):
        """Return a list of daemons to restart when using the restart action"""
        return ["zookeeper"]

    @property
    def pre_scripts(self) -> list:
        """Ensure that zookeeper is running and healthy"""
        return ["echo srvr | nc -q 1 localhost 2181 | grep Mode"]

    @constant_retries
    def pre_action(self, hosts: RemoteHosts) -> None:
        return super().pre_action(hosts=hosts)

    @property
    def post_scripts(self) -> list:
        """Ensure that zookeeper is running and healthy"""
        return ["echo srvr | nc -q 1 localhost 2181 | grep Mode"]

    @constant_retries
    def post_action(self, hosts: RemoteHosts) -> None:
        return super().post_action(hosts=hosts)
