"""Kubernetes cluster operations."""
import json
import logging
import re
from abc import ABCMeta
from argparse import ArgumentParser, Namespace
from collections import defaultdict
from math import ceil
from typing import Union

from cumin import NodeSet
from kubernetes.client.models import V1Taint
from packaging.version import InvalidVersion, Version
from spicerack import Spicerack
from spicerack.cookbook import LockArgs
from spicerack.k8s import KubernetesApiError, KubernetesNode
from spicerack.netbox import NetboxServer
from spicerack.remote import RemoteExecutionError, RemoteHosts
from wmflib.interactive import ask_confirmation

from cookbooks.sre import (PHABRICATOR_BOT_CONFIG_FILE, SREBatchBase,
                           SREBatchRunnerBase)
from cookbooks.sre.hosts import OS_VERSIONS

__owner_team__ = "ServiceOps"

logger = logging.getLogger(__name__)

# Prometheus matchers to properly downtime a k8s cluster.
# If we downtime only the hosts we may end up in alerts firing when
# we upgrade, for example due to Calico etc..
PROMETHEUS_MATCHERS: dict[str, list[dict[str, Union[str, int, float, bool]]]] = {
    "staging-codfw": [
        {
            "name": "site",
            "value": "codfw",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-staging",
            "isRegex": False
        }
    ],
    "staging-eqiad": [
        {
            "name": "site",
            "value": "eqiad",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-staging",
            "isRegex": False
        }
    ],
    "wikikube-codfw": [
        {
            "name": "site",
            "value": "codfw",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s",
            "isRegex": False
        }
    ],
    "wikikube-eqiad": [
        {
            "name": "site",
            "value": "eqiad",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s",
            "isRegex": False
        }
    ],
    "ml-serve-eqiad": [
        {
            "name": "site",
            "value": "eqiad",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-mlserve",
            "isRegex": False
        }
    ],
    "ml-serve-codfw": [
        {
            "name": "site",
            "value": "codfw",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-mlserve",
            "isRegex": False
        }
    ],
    "ml-staging-codfw": [
        {
            "name": "site",
            "value": "codfw",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-mlstaging",
            "isRegex": False
        }
    ],
    "dse-codfw": [
        {
            "name": "site",
            "value": "codfw",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-dse",
            "isRegex": False
        }
    ],
    "dse-eqiad": [
        {
            "name": "site",
            "value": "eqiad",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-dse",
            "isRegex": False
        }
    ],
    "aux-eqiad": [
        {
            "name": "site",
            "value": "eqiad",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-aux",
            "isRegex": False
        }
    ],
    "aux-codfw": [
        {
            "name": "site",
            "value": "codfw",
            "isRegex": False
        },
        {
            "name": "prometheus",
            "value": "k8s-aux",
            "isRegex": False
        }
    ]
}

# Note: The k8s-group field is retrievable in hieradata/kubernetes.yaml
ALLOWED_CUMIN_ALIASES = {
    "staging-codfw": {
        "k8s-group": "main",
        "k8s-cluster": "staging-codfw",
        "etcd": "wikikube-staging-etcd-codfw",
        "control-plane": "wikikube-staging-master-codfw",
        "workers": "wikikube-staging-worker-codfw"
    },
    "staging-eqiad": {
        "k8s-group": "main",
        "k8s-cluster": "staging-eqiad",
        "etcd": "wikikube-staging-etcd-eqiad",
        "control-plane": "wikikube-staging-master-eqiad",
        "workers": "wikikube-staging-worker-eqiad"
    },
    "wikikube-codfw": {
        "k8s-group": "main",
        "k8s-cluster": "codfw",
        "etcd": "wikikube-etcd-codfw",
        "control-plane": "wikikube-master-codfw",
        "workers": "wikikube-worker-codfw"
    },
    "wikikube-eqiad": {
        "k8s-group": "main",
        "k8s-cluster": "eqiad",
        "etcd": "wikikube-etcd-eqiad",
        "control-plane": "wikikube-master-eqiad",
        "workers": "wikikube-worker-eqiad"
    },
    "ml-serve-eqiad": {
        "k8s-group": "ml-serve",
        "k8s-cluster": "ml-serve-eqiad",
        "etcd": "ml-serve-etcd-eqiad",
        "control-plane": "ml-serve-master-eqiad",
        "workers": "ml-serve-worker-eqiad"
    },
    "ml-serve-codfw": {
        "k8s-group": "ml-serve",
        "k8s-cluster": "ml-serve-codfw",
        "etcd": "ml-serve-etcd-codfw",
        "control-plane": "ml-serve-master-codfw",
        "workers": "ml-serve-worker-codfw"
    },
    "ml-staging-codfw": {
        "k8s-group": "ml-serve",
        "k8s-cluster": "ml-staging-codfw",
        "etcd": "ml-staging-etcd",
        "control-plane": "ml-staging-master",
        "workers": "ml-staging-worker"
    },
    "dse-codfw": {
        "k8s-group": "dse-k8s",
        "k8s-cluster": "dse-k8s-codfw",
        "etcd": "dse-k8s-etcd-codfw",
        "control-plane": "dse-k8s-master-codfw",
        "workers": "dse-k8s-worker-codfw"
    },
    "dse-eqiad": {
        "k8s-group": "dse-k8s",
        "k8s-cluster": "dse-k8s-eqiad",
        "etcd": "dse-k8s-etcd-eqiad",
        "control-plane": "dse-k8s-master-eqiad",
        "workers": "dse-k8s-worker-eqiad"
    },
    "aux-eqiad": {
        "k8s-group": "aux-k8s",
        "k8s-cluster": "aux-k8s-eqiad",
        "etcd": "aux-etcd-eqiad",
        "control-plane": "aux-master-eqiad",
        "workers": "aux-worker-eqiad"
    },
    "aux-codfw": {
        "k8s-group": "aux-k8s",
        "k8s-cluster": "aux-k8s-codfw",
        "etcd": "aux-etcd-codfw",
        "control-plane": "aux-master-codfw",
        "workers": "aux-worker-codfw"
    },
}


def conftool_cluster_name(k8s_cluster: str) -> str:
    """Return the conftool cluster name for a given k8s cluster name.

    This is required since the Kubernetes cluster names in hiera
    (kubernetes::clusters) do not match conftool cluster names (service.yaml).
    """
    if k8s_cluster.startswith("ml-serve"):
        return "ml_serve"
    if k8s_cluster.startswith("ml-staging"):
        return "ml_staging"
    if k8s_cluster.startswith("staging"):
        return "kubernetes-staging"
    if k8s_cluster in ("wikikube-codfw", "wikikube-eqiad"):
        return "kubernetes"
    if k8s_cluster.startswith("aux"):
        return "aux-k8s"
    if k8s_cluster.startswith("dse"):
        return "dse-k8s"

    raise RuntimeError(f"Unable to find conftool cluster for {k8s_cluster}.")


def flatten_taints(taints: list[V1Taint]) -> str:
    """Flatten a taints structure (as returned by Kubernetes API) into a string

    This is used to group nodes by taints, making sure the order in which they are
    returned by the API does not matter.
    """
    return ";".join(
        [f"{t.key}={t.value}:{t.effect}" for t in sorted(taints, key=lambda a: str(a.key))]
    )


def etcdctl(command: str) -> str:
    """Prepend the API v3 environment variable and endpoints to an etcdctl command"""
    return f"ETCDCTL_API=3 /usr/bin/etcdctl --endpoints https://$(hostname -f):2379 {command}"


def etcd_cluster_healthy(remote: RemoteHosts) -> bool:
    """Check if the etcd cluster is healthy, logs the status of each member and returns a boolean"""
    cmd = etcdctl("-w json endpoint health --cluster")
    is_healthy = True
    result = None
    try:
        result = remote.run_sync(
            cmd,
            is_safe=True,
            print_progress_bars=False,
            print_output=False,
        )
    except RemoteExecutionError as exc:
        # etcdctl will return exitcode != 0 if the cluster is unhealthy
        # but JSON output will still be printed, so we try to parse it anyway
        logger.warning(
            "Command '%s' on %s returned exitcode != 0. Error: %s",
            cmd,
            remote.hosts[0],
            exc,
        )
        # We already know the cluster is unhealthy
        is_healthy = False
    if not result:
        raise RuntimeError(
            f"etcdctl command '{cmd}' on {remote.hosts[0]} failed to run or returned no output."
        )
    _, output = next(result)
    # Stdout and stderr are merged in the output but etcdctl always prints JSON
    # before everything else, so we can just parse the first line.
    cluster_health = json.loads(next(output.lines()))
    logger.info("etcd clusters health:")
    for member in cluster_health:
        state = "healthy" if member["health"] else "unhealthy"
        logger.info("%s, %s", member["endpoint"], state)
        # Consider the cluster not healthy if any member is unhealthy
        if not member["health"]:
            is_healthy = False
    # Consider the cluster not healthy if it has less than 3 members
    if len(cluster_health) < 3:
        logger.error(
            "etcd cluster health check failed. "
            "Expected at least 3 members, got: %s",
            len(cluster_health),
        )
        is_healthy = False
    return is_healthy


def kubectl_version(ctrl_node: RemoteHosts) -> dict[str, dict[str, str]]:
    """Return kubectl version output from a control plane as a dict."""
    # Spicerack RemoteHosts.run_sync joins stdout and stderr so we need to
    # redirect stderr to /dev/null to avoid kubectl warnings/errors cluttering
    # the JSON output.
    result = ctrl_node.run_sync(
        "/usr/bin/kubectl version -o=json 2>/dev/null",
        print_progress_bars=False,
        is_safe=True,
        print_output=False,
    )
    _, output = next(result)
    message = output.message()
    try:
        version_info = json.loads(message)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Failed to parse kubectl version output: '{message}' with {exc}") from exc
    return version_info


def ensure_k8s_services_active(hosts: RemoteHosts) -> bool:
    """Ensure that all k8s services are active."""
    command = "/usr/bin/systemctl list-units 'kube*.service' --output=json"
    for subhosts, output in hosts.run_sync(
        command,
        is_safe=True,
        print_progress_bars=False,
        print_output=False,
    ):
        try:
            units = json.loads(output.message())
        except json.JSONDecodeError as exc:
            ask_confirmation(
                f"Failed to parse systemctl output for {subhosts}: {exc}. "
                "Please verify the services state manually using the following command or type 'go' to retry."
                f"\n{command}"
            )
            return False
        for unit in units:
            if unit["active"] != "active":
                ask_confirmation(
                    f"Unit {unit['unit']} on {subhosts} is not active. "
                    "Please check the logs and fix the issue. Type 'go' to recheck."
                )
                # Return right away without checking the rest of the units
                # to get fresh data about them on the next iteration.
                return False
    return True


# This regex matches VLANs which require BGP peering with the core routers
re_old_topology_vlan = re.compile(r"private1-[a-z]-(eqiad|codfw)")
# This regex matches VLANs which require BGP peering with the ToR switches
re_new_topology_vlan = re.compile(r"private1-[a-z]\d-(eqiad|codfw)")
# This regex matches VLANs trunked on any of the LVS physical NICs
re_l2_adjacent_vlan = re.compile(r"private1-(([a-d]\d{0,1}-(codfw|eqiad))|([e,f])\d-eqiad)")


def host_expected_bgp_session_count(netbox_server: NetboxServer) -> int:
    """Check how many BGP sessions are expected for this host (new and old topology)."""
    host = netbox_server.fqdn
    if netbox_server.virtual:
        # Ganeti VMs always peer with the core routers like the old VLANs
        logger.debug("%s: Virtual machine, need 4 Established BGP sessions", host)
        return 4

    vlan = netbox_server.access_vlan
    session_count = 0
    # Old-topology vlans only identify the row, not the rack
    # e.g private1-a-eqiad
    if re_old_topology_vlan.match(vlan):
        logger.debug("%s: Old vlan %s, need 4 Established BGP sessions", host, vlan)
        session_count = 4
    # New-topology vlans identify the row and the rack
    # e.g private1-a1-eqiad
    elif re_new_topology_vlan.match(vlan):
        logger.debug("%s: New vlan %s, need 2 Established BGP sessions", host, vlan)
        session_count = 2
    else:
        raise RuntimeError(f"Unknown vlan {vlan} for host {host}")
    return session_count


def parse_k8s_version(version: str) -> Version:
    """Parse a Kubernetes version string (e.g. 'v1.31.4' or '1.31.4-1') into a Version object."""
    try:
        return Version(version)
    except InvalidVersion as e:
        raise RuntimeError(f"Unable to parse Kubernetes version '{version}'") from e


class K8sBatchBase(SREBatchBase, metaclass=ABCMeta):
    """Common Kubernetes batch actions CookbookBase class."""

    # Leave a 2 sec sleep still as it's a good time for ^C
    grace_sleep = 2

    def argument_parser(self) -> ArgumentParser:
        """Parse arguments"""
        parser = super().argument_parser()

        parser.add_argument(
            '--k8s-cluster', required=True,
            help='K8s cluster to use as a sanity check and for Cumin aliases.',
            choices=ALLOWED_CUMIN_ALIASES.keys())

        parser.add_argument(
            "--exclude",
            help="List of hosts that should be skipped, in NodeSet notation",
            default="",
        )

        parser.add_argument(
            "--exclude-os",
            choices=OS_VERSIONS,
            help="exclude hosts that are already running this OS version.",
            default=None,
        )

        parser.add_argument(
            "--minimal-cordon",
            action="store_true",
            help="Only cordon the nodes that are to be rebooted, not all nodes in the taint group",
        )

        parser.add_argument(
            "--force-batchsize",
            action="store_true",
            help=(
                "Do not dynamically adjust the batch size. This is useful if you operate on a subsets of nodes in a "
                "cluster since the size of the subset determines the dynamic batch size"
            ),
        )

        return parser


class K8sBatchRunnerBase(SREBatchRunnerBase, metaclass=ABCMeta):
    """k8s version of SREBatchRunnerBase. To be used with SREBatchBase."""

    def __init__(self, args: Namespace, spicerack: Spicerack) -> None:
        """Initialize the runner.

        k8s_metadata: dict with k8s-group, k8s-cluster
        """
        # Init k8s_client early, as it is used in _hosts() which will be called by super().__init__
        # The cluster name expected here might be different from the one in the cumin alias
        # wikikube is an example of this as we call it wikikube-eqiad in cumin, but eqiad in k8s config
        self.k8s_metadata = ALLOWED_CUMIN_ALIASES[args.k8s_cluster]
        self.k8s_cli = spicerack.kubernetes(
            group=self.k8s_metadata["k8s-group"],
            cluster=self.k8s_metadata["k8s-cluster"],
        )
        # Dictionary containing KubernetesNode instances for all hosts
        self._all_k8s_nodes: dict[str, KubernetesNode] = {}
        self.exclude = args.exclude
        self.exclude_os = args.exclude_os
        super().__init__(args, spicerack)

        # _host_group_idx stores the index of the host group currently in progress
        self._host_group_idx = 0
        # _first_batch is used to detect the fist batch run in each host_group
        self._first_batch = True
        # minimal_cordon skips cordoning all nodes in the taint group, only cordoning the nodes that are to be rebooted
        self._minimal_cordon = args.minimal_cordon

        self.phabricator = spicerack.phabricator(PHABRICATOR_BOT_CONFIG_FILE)
        self.phabricator.task_comment(
            args.task_id,
            (
                f"Roll-{args.action} of nodes in {args.k8s_cluster} cluster started by {spicerack.username}:\n"
                + "\n".join([f"* {group}" for group in self.host_groups])
            ),
        )

    @property
    def allowed_aliases(self) -> list:
        """Return a list of allowed aliases for this cookbook"""
        return [self.k8s_metadata["control-plane"], self.k8s_metadata["workers"]]

    @property
    def lock_args(self) -> LockArgs:
        """Make the cookbook concurrency a small number per cluster."""
        return LockArgs(suffix=self._args.k8s_cluster, concurrency=5, ttl=1800)

    # TODO lock per node and taint group! -- override run()
    # We use Spicerack locking in addition to checking cordoned status in the k8s API, as cordoning
    # can happen fairly late in a potential parallel cookbook run, and it is better UX and
    # sometimes also safer to error out early.

    def _hosts(self) -> list[RemoteHosts]:
        """Groups hosts by taint. Excludes hosts in self.exclude."""
        all_hosts = super()._hosts()[0]
        to_exclude = NodeSet(self.exclude)
        if len(to_exclude) > 0:
            self.logger.info("Excluding %s nodes: %s", len(to_exclude), to_exclude)

        working_hosts = all_hosts.hosts - to_exclude

        # All host names grouped by their taints
        taint_groups = defaultdict(list)
        for node_name in working_hosts:
            try:
                k8s_node = self._get_node_cli(node_name)
                _node = k8s_node._node  # pylint: disable=W0212
                # TODO: Add os_image property to KubernetesNode in spicerack
                if (
                    self.exclude_os
                    and _node.status
                    and _node.status.node_info
                    and _node.status.node_info.os_image
                    and self.exclude_os in _node.status.node_info.os_image
                ):
                    self.logger.info(
                        "Excluding node %s as it is already running the target OS version %s",
                        node_name,
                        self.exclude_os,
                    )
                    continue
                # Error out if a node is cordoned as we can't tell what cordoned it and why
                if not k8s_node.is_schedulable():
                    raise RuntimeError(
                        f"Node {node_name} is cordoned. Only run this cookbook with all nodes uncordoned."
                    )
                flat_taints = flatten_taints(k8s_node.taints)
            except KubernetesApiError:
                # This node is not registered in kubernetes API.
                # Create a dedicated taint group for those as we probably want to operate on them anyways.
                flat_taints = "HasNotJoinedK8sCluster"

            taint_groups[flat_taints].append(node_name)

        self.logger.info(
            "Got %s nodes in %s taint-group(s) %s",
            len(working_hosts),
            len(taint_groups),
            [len(g) for g in taint_groups.values()],
        )

        # Build a list of RemoteHosts instances to return
        hosts = []
        for host_names in taint_groups.values():
            hosts.append(self._spicerack.remote().query(",".join(host_names)))
        return hosts

    def _get_node_cli(self, nodename):
        """Throws KubernetesApiError when the node isn't known to k8s."""
        # not using setdefault because we want lazy eval
        if nodename not in self._all_k8s_nodes:
            self._all_k8s_nodes[nodename] = self.k8s_cli.get_node(nodename)
        return self._all_k8s_nodes[nodename]

    def _k8s_node_action(self, node_name: str, action: str) -> None:
        """Call the function action on a KubernetesNode instance for a given node_name"""
        node = self._get_node_cli(node_name)
        if node is not None:
            getattr(node, action)()

    def _cordon(self, node_name: str) -> None:
        """Cordon a kubernetes node"""
        self._k8s_node_action(node_name, "cordon")

    def _uncordon(self, node_name: str) -> None:
        """Uncordon a kubernetes node"""
        self._k8s_node_action(node_name, "uncordon")

    def _batchsize(self, number_of_hosts: int) -> int:
        """Adjust the batch size to be no more than 20% of the selected hosts in each node/taint group

        FIXME: The batch size calculation should use the number of all hosts in a node/taint group
               instead of just the selected ones. Unfortunately we don't have access to the
               node/taint group when this method is called.
        """
        orig_batchsize = super()._batchsize(number_of_hosts)
        batchsize = ceil(min(20 * number_of_hosts / 100, orig_batchsize))
        if batchsize != orig_batchsize:
            if self._args.force_batchsize:
                self.logger.warning(
                    ("Skipping reduction of batchsize to %s due to small host group (%s hosts) "
                     "since --force-batchsize is set"),
                    batchsize,
                    number_of_hosts,
                )
                return orig_batchsize

            self.logger.warning(
                "Using reduced batchsize of %s due to small host group (%s hosts)",
                batchsize,
                number_of_hosts,
            )
        return batchsize

    def group_action(self, host_group_idx, number_of_batches: int) -> None:
        """Action to perform once for every host group, right before working on the first batch

        Arguments:
            host_group_idx (`int`): the index of the current host group in self.host_groups
            number_of_batches (`int`): the total number of batches in this host group

        """
        self._host_group_idx = host_group_idx
        self._first_batch = True

    def pre_action(self, hosts: RemoteHosts) -> None:
        """Cordon, drain, and depool all nodes in this batch"""
        # The node(s) will be drained prior to being depooled. Not ideal but okay for now.
        depool_args = ["--k8s-cluster", self._args.k8s_cluster, "--force", "depool", f"{str(hosts)}"]
        self._spicerack.run_cookbook('sre.k8s.pool-depool-node', depool_args)

    def post_action(self, hosts: RemoteHosts) -> None:
        """Uncordon and repool all nodes in this batch and cordon all nodes in this taint group that still need reboots

        Cordoning all remaining (to be processed) nodes of this taint group prevents evicted Pods to be
        scheduled there (and evicted again).
        """
        failed_hosts = NodeSet()
        for node_name in hosts.hosts:
            if self._spicerack.actions[node_name].has_failures:
                self.logger.warning("Leaving host %s cordoned and depooled due to reimage failure", node_name)
                failed_hosts.add(node_name)
        pool_args = [
            "--k8s-cluster",
            self._args.k8s_cluster,
            "--force",
            "pool",
            f"{str(hosts.hosts - failed_hosts)}"
        ]
        self._spicerack.run_cookbook('sre.k8s.pool-depool-node', pool_args)

        # If this was the first batch in the host group, cordon all nodes that still need work
        # to prevent evicted Pod's from being scheduled there.
        # If minimal_cordon is set, we only cordon the nodes that are to be rebooted.
        if self._first_batch:
            self._first_batch = False
            if self._minimal_cordon:
                self.logger.info("minimal_cordon is set, not cordoning remaining hosts in host group")
            else:
                remaining_hosts = self.host_groups[self._host_group_idx].hosts - hosts.hosts
                self.logger.info(
                    "Cordoning remaining hosts in host group: %s", remaining_hosts
                )
                for node_name in remaining_hosts:
                    self._cordon(node_name)
