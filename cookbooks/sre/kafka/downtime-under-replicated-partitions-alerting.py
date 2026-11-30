"""Ensure the monitor alerting for under-replicated-partitions for a given cluster is downtimed"""

import logging
import os
import platform

from argparse import Namespace
from datetime import timedelta

from spicerack import Spicerack
from spicerack.administrative import Reason
from spicerack.cookbook import CookbookBase, CookbookRunnerBase

from . import CLUSTER_CHOICES, downtime_under_replicated_partition_monitor

logger = logging.getLogger(__name__)


class UnderReplicatedPartitionMonitorDowntime(CookbookBase):
    """Set a downtime on the KafkaUnderReplicatedPartitions monitor for a particular kafka cluster"""

    argument_reason_required = True
    argument_task_required = True

    def argument_parser(self):
        """As specified by Spicerack API."""
        parser = super().argument_parser()
        parser.add_argument("--cluster", help="The name of the Kafka cluster to work on.", choices=CLUSTER_CHOICES)
        parser.add_argument("--duration", help="Duration (in hours) for the downtime", default=4)
        return parser

    def get_runner(self, args):
        """As specified by Spicerack API."""
        return UnderReplicatedPartitionMonitorDowntimeRunner(args, self.spicerack)


class UnderReplicatedPartitionMonitorDowntimeRunner(CookbookRunnerBase):
    """Downtime cookbook runner class."""

    def __init__(self, args: Namespace, spicerack: Spicerack) -> None:
        """Set things up"""
        self.cluster = args.cluster
        self.reason = Reason(reason=args.reason, username=os.getlogin(), hostname=platform.node(), task_id=args.task_id)
        self.duration = args.duration
        self.spicerack = spicerack

    def run(self):
        """Create the downtime"""
        downtime_under_replicated_partition_monitor(
            alertmanager=self.spicerack.alertmanager(),
            cluster=self.cluster,
            duration=timedelta(hours=self.duration),
            reason=self.reason,
        )
