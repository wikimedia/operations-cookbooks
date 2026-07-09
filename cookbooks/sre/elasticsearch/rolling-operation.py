"""Perform rolling operations on elasticsearch servers"""
import logging
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from enum import Enum, auto
from time import sleep

from spicerack.cookbook import CookbookBase, CookbookRunnerBase
from spicerack.elasticsearch_cluster import ElasticsearchClusterCheckError, OperationType
from wmflib.constants import CORE_DATACENTERS
from wmflib.interactive import ask_confirmation

from cookbooks.sre.elasticsearch import CLUSTERGROUPS, valid_datetime_type

logger = logging.getLogger(__name__)


class Operation(Enum):
    """Perform one of the following operations against the cluster."""

    RESTART = auto()
    REBOOT = auto()
    UPGRADE = auto()
    REIMAGE = auto()


class RollingOperation(CookbookBase):
    """Perform a rolling operation on a CirrusSearch Elasticsearch cluster.

    Will perform Elasticsearch service restarts by default.
    Optionally perform a full reboot instead of just service restarts,
    or perform a reimage of the cluster instead,
    and additionally can optionally perform a plugin upgrade in addition to the restart/reboot/reimage.

    Usage examples:
        (Perform a rolling restart of eqiad)
        cookbook sre.elasticsearch.rolling-operation search_eqiad "eqiad cluster restart" \
                --restart --nodes-per-run 3 --start-datetime 2021-03-24T23:55:35 --task-id T274204

        (Perform a rolling reboot of codfw)
        cookbook sre.elasticsearch.rolling-operation search_codfw "codfw cluster reboot" \
                --reboot --nodes-per-run 3 --start-datetime 2021-03-24T23:55:35 --task-id T274204

        (Perform a rolling reimage of cloudelastic)
        cookbook sre.elasticsearch.rolling-operation cloudelastic "cloudelastic cluster reimage" \
                --reimage --nodes-per-run 2 --start-datetime 2021-03-24T23:55:35 --task-id T274204

        (Perform a rolling reimage of codfw)
        cookbook sre.elasticsearch.rolling-operation search_codfw "codfw cluster reimage" \
                --reimage --nodes-per-run 3 --start-datetime 2021-03-24T23:55:35 --task-id T274204

        (Perform a plugin upgrade followed by rolling restart of relforge)
        cookbook sre.elasticsearch.rolling-operation relforge "relforge elasticsearch and plugin upgrade" \
                --upgrade --without-lvs --nodes-per-run 1 --start-datetime 2021-03-24T23:55:35 --task-id T274204

        (Perform an elasticsearch upgrade followed by rolling restart of relforge)
        cookbook sre.elasticsearch.rolling-operation relforge "relforge elasticsearch and plugin upgrade" \
                --upgrade --allow-yellow --without-lvs --nodes-per-run 1 \
                --start-datetime 2021-03-24T23:55:35 --task-id T274204
    """

    # FIXME: turn --upgrade and --reboot into a single --operation or positional argument
    def argument_parser(self):
        """Parse the command line arguments for a rolling operation (restart/reboot/upgrade).

        Todo:
            Remove ``--without-lvs`` for a better implementation as this was introduced because
            relforge cluster does not have lvs enabled.

        """
        parser = super().argument_parser()
        parser.add_argument('clustergroup', choices=CLUSTERGROUPS,
                            help='Name of clustergroup. One of: %(choices)s.')
        parser.add_argument('admin_reason', help='Administrative Reason')
        parser.add_argument('--start-datetime', type=valid_datetime_type,
                            help='start datetime in ISO 8601 format e.g 2018-09-15T15:53:00')
        parser.add_argument('--task-id', help='task_id for the change')
        parser.add_argument('--nodes-per-run', default=1, type=int, help='Number of nodes per run.')
        parser.add_argument('--without-lvs', action='store_false', dest='with_lvs',
                            help='This cluster does not use LVS.')
        parser.add_argument('--no-wait-for-green', action='store_false', dest='wait_for_green',
                            help='Don\'t wait for green before starting the operation (still wait at the end).')
        parser.add_argument('--allow-yellow', action='store_true', dest='allow_yellow',
                            help='Allow proceeding with yellow status if there\'s no relocating|unassigned shards,'
                                 ' on the second node group only.')
        parser.add_argument('--upgrade', action='store_true',
                            help='Upgrade Elasticsearch and its plugins')
        parser.add_argument('--reboot', action='store_true',
                            help='Perform a full reboot [rather than only service restarts]')
        parser.add_argument('--restart', action='store_true',
                            help='Restart Elasticsearch services')
        parser.add_argument('--reimage', action='store_true',
                            help='Reimage Elasticsearch host. All data will be lost!')
        parser.add_argument('--write-queue-datacenters', choices=CORE_DATACENTERS, default=CORE_DATACENTERS, nargs='+',
                            help='Manually specify a list of specific datacenters to check the '
                                 'cirrus write queue rather than checking all core datacenters (default)')
        parser.add_argument('--wait-for-confirmation', action='store_true',
                            help='Wait before manual confirmation before running the action on the next batch of nodes')
        parser.add_argument('--ignore-active-reindex', action='store_true',
                            help='Proceed even if an active reindex task or a 0-replica index is detected. '
                                 'Restarting nodes during a reindex kills the copy and can make the '
                                 '0-replica build index red.')

        return parser

    def get_runner(self, args):
        """Orchestrates cluster operations"""
        if args.start_datetime is None:
            args.start_datetime = datetime.now(timezone.utc)

        clustergroup = args.clustergroup
        write_queue_datacenters = args.write_queue_datacenters
        elasticsearch_clusters = self.spicerack.elasticsearch_clusters(
            clustergroup, write_queue_datacenters)

        reason = self.spicerack.admin_reason(args.admin_reason, task_id=args.task_id)
        start_datetime = args.start_datetime
        nodes_per_run = args.nodes_per_run

        if clustergroup == "relforge" and nodes_per_run > 1:
            raise RuntimeError("--nodes-per-run cannot be > 1 on relforge, as the cluster has 2 nodes")

        with_lvs = args.with_lvs
        wait_for_green = args.wait_for_green
        allow_yellow = args.allow_yellow
        if args.upgrade:
            operation = Operation.UPGRADE
        elif args.reboot:
            operation = Operation.REBOOT
        elif args.restart:
            operation = Operation.RESTART
        elif args.reimage:
            operation = Operation.REIMAGE
        else:
            raise RuntimeError("Please specify a valid operation.")

        return RollingOperationRunner(
            spicerack=self.spicerack,
            task_id=args.task_id,
            elasticsearch_clusters=elasticsearch_clusters,
            clustergroup=clustergroup,
            reason=reason,
            start_datetime=start_datetime,
            nodes_per_run=nodes_per_run,
            with_lvs=with_lvs,
            wait_for_green=wait_for_green,
            allow_yellow=allow_yellow,
            operation=operation,
            wait_for_confirmation=args.wait_for_confirmation,
            ignore_active_reindex=args.ignore_active_reindex
        )


class RollingOperationRunner(CookbookRunnerBase):
    """Apply rolling operation to cluster."""

    # pylint: disable=too-many-arguments
    def __init__(self, *, spicerack, task_id, elasticsearch_clusters, clustergroup, reason, start_datetime,
                 nodes_per_run, with_lvs, wait_for_green, allow_yellow, operation, wait_for_confirmation,
                 ignore_active_reindex):
        """Create rolling operation for cluster."""
        self.spicerack = spicerack
        self.task_id = task_id

        self.elasticsearch_clusters = elasticsearch_clusters
        self.clustergroup = clustergroup
        self.reason = reason

        self.start_datetime = start_datetime
        self.with_lvs = with_lvs
        self.wait_for_green = wait_for_green
        self.allow_yellow = allow_yellow
        self.nodes_per_run = nodes_per_run

        self.operation = operation
        self.wait_for_confirmation = wait_for_confirmation
        self.ignore_active_reindex = ignore_active_reindex

    @property
    def runtime_description(self):
        """Return a string that represents which operation will be performed as well as the target cluster + reason."""
        batch_size = "{} nodes at a time".format(self.nodes_per_run)
        return "{} ({}) for ElasticSearch cluster {}: {}".format(
            self.operation, batch_size, self.clustergroup, self.reason)

    def run(self):
        """Required by Spicerack API."""
        groups_restarted = 0
        while True:
            if self.wait_for_green:
                # temporarily disable 'groups_restarted' for the OpenSearch migration, see T388610
                # if self.allow_yellow and groups_restarted == 1:
                if self.allow_yellow:
                    self.elasticsearch_clusters.wait_for_yellow_w_no_moving_shards()
                else:
                    self.elasticsearch_clusters.wait_for_green()

            logger.info('(Group %d) Fetch %d node(s) from %s to perform the %s operation',
                        groups_restarted, self.nodes_per_run, self.clustergroup, self.operation)
            operation_type = OperationType.REBOOT if self.operation is Operation.REBOOT else OperationType.RESTART
            nodes = self.elasticsearch_clusters.get_next_clusters_nodes(
                self.start_datetime, self.nodes_per_run, operation=operation_type
            )
            if nodes is None:
                break

            puppet = self.spicerack.puppet(nodes.remote_hosts)

            self.preflight_checks(puppet)

            logger.info('Starting work on the next batch of nodes (%s).', nodes)
            logger.info('#### Please don\'t kill this cookbook now. ####')

            if self.wait_for_confirmation:
                ask_confirmation('Ready to proceed?')

            with self.spicerack.alerting_hosts(nodes.remote_hosts.hosts).downtimed(
                    self.reason, duration=timedelta(minutes=60)):
                with puppet.disabled(self.reason):
                    with ExitStack() as stack:
                        if self.operation is not Operation.REIMAGE:
                            logger.info('Stopping elasticsearch replication in a safe way on %s', self.clustergroup)
                            stack.enter_context(self.elasticsearch_clusters.stopped_replication())
                        self.elasticsearch_clusters.flush_markers()

                        # TODO: remove this condition when a better implementation is found.
                        if self.with_lvs:
                            nodes.depool_nodes()
                            sleep(20)

                        nodes.stop_elasticsearch()

                        self.rolling_operation(nodes)

                        nodes.wait_for_elasticsearch_up(timedelta(minutes=10))

                        # let's wait a bit to make sure everything has time to settle down
                        sleep(20)

                        # TODO: remove this condition when a better implementation is found.
                        # NOTE: we repool nodes before re-enabling replication since they
                        #       can already serve traffic at this point.
                        if self.with_lvs:
                            nodes.pool_nodes()

                    logger.info('Wait for green on all clusters before proceeding')
                    logger.info('#### This cookbook can be safely killed now. ####')
                    try:
                        self.elasticsearch_clusters.wait_for_green(timedelta(minutes=5))
                    except ElasticsearchClusterCheckError:
                        logger.info('Cluster not yet green, continuing to wait for green')

            groups_restarted += 1

            # Run puppet an extra time for good measure
            puppet.run()

            logger.info('Wait for green in %s before fetching next set of nodes', self.clustergroup)
            self.elasticsearch_clusters.wait_for_green()

    def preflight_checks(self, puppet):
        """Run safety checks before touching the batch.

        Puppet must already be enabled: disable-puppet keeps a pre-existing lock message,
        so the enable-puppet at the end of the batch would fail on message mismatch and
        abort the cookbook after the operation already ran.
        """
        puppet.check_enabled()

        if self.ignore_active_reindex:
            return
        if signals := self.active_reindex_signals():
            raise RuntimeError(
                'A reindex appears to be in progress: {}. Restarting nodes now would kill the reindex '
                'task and/or make the 0-replica build index red. Coordinate with the reindex operator, '
                'or rerun with --ignore-active-reindex.'.format('; '.join(signals)))

    def active_reindex_signals(self):
        """Look for signs of an in-progress reindex on every cluster in the group.

        There are two warning signs that a reindex is running:
        (1) an active server-side reindex task. This exists only while documents
            are being copied.
        (2) an open index with zero replicas. The reindexer creates the new index
            with number_of_replicas=0 and auto_expand_replicas=false, and only
            restores replicas after the copy completes, so this sign appears before
            the task and outlasts it.
        """
        signals = []
        # TODO: this iteration belongs behind a public spicerack accessor
        for cluster in self.elasticsearch_clusters._clusters:  # pylint: disable=protected-access
            tasks = cluster.make_api_call(
                route='/_tasks', params={'actions': '*reindex*'}, http_method='GET', body={}, timeout=30)
            task_count = sum(len(node['tasks']) for node in tasks.get('nodes', {}).values())
            if task_count:
                signals.append('{} active reindex task(s) on {}'.format(task_count, cluster))

            indices = cluster.make_api_call(
                route='/_cat/indices', params={'h': 'index,rep,status'}, http_method='GET', body={}, timeout=30)
            zero_replica = sorted(row['index'] for row in indices
                                  if row['status'] == 'open' and row['rep'] == '0')
            if zero_replica:
                signals.append('0-replica indices on {}: {}'.format(cluster, ', '.join(zero_replica)))
        return signals

    def rolling_operation(self, nodes):
        """Performs rolling Opensearch service restarts across the cluster.

        Optionally upgrade Opensearch plugins before proceeding to restart/reboot.
        Optionally performs a full reboot as opposed to just restarting services.
        """
        start_time = datetime.now(timezone.utc)
        logger.info("Starting rolling_operation %s on %s at time %s", self.operation, nodes, start_time)

        if self.operation is Operation.UPGRADE:
            # Stop all opensearch units (we're mainly concerned with the old version)
            logger.info("Trying to stop opensearch units before proceeding with upgrade")

            stop_cmd = 'systemctl list-units opensearch_* --plain --no-legend --all | ' + \
                'awk \' { print $1 } \' | xargs systemctl stop'
            nodes.remote_hosts.run_sync(stop_cmd)

            upgrade_cmd = 'DEBIAN_FRONTEND=noninteractive apt-get {options} install {packages}'.format(
                          options='-y -o Dpkg::Options::="--force-confdef" -o Dpkg::Options::="--force-confold"',
                          packages=' '.join(['opensearch', 'wmf-opensearch-search-plugins']))

            nodes.remote_hosts.run_sync('chown -R opensearch /etc/opensearch/*')
            nodes.remote_hosts.run_sync(upgrade_cmd)
            nodes.start_elasticsearch()
            # FIXME: implement polling per comment at
            # https://gerrit.wikimedia.org/r/c/operations/cookbooks/+/769109/comment/91b26217_5f2fd4bb/
            sleep(120)  # Sleep during restart of opensearch services (b/c systemctl returns asynchronously)
            # Restarting the service will write a keystore file that requires opensearch to be owner. See:
            # https://www.elastic.co/guide/en/opensearch/reference/7.17/opensearch-keystore.html#keystore-upgrade
            nodes.remote_hosts.run_sync('chown -R root /etc/opensearch/*')

        if self.operation is Operation.REBOOT:
            nodes.remote_hosts.reboot(batch_size=self.nodes_per_run)
            nodes.remote_hosts.wait_reboot_since(start_time)

        if self.operation is Operation.RESTART:
            nodes.start_elasticsearch()

        if self.operation is Operation.REIMAGE:
            def run_arbitrary_cookbook(name, args, hostname):
                print(f"Running cookbook {name} with args={args} on {hostname}")
                ret_val = self.spicerack.run_cookbook(name, args)
                if ret_val != 0:
                    logger.warning("Got non-zero exit code of %d for reimage cookbook on host %s\n"
                                   "Letting the cookbook keep doing its thing, operator can decide what to do later",
                                   ret_val, hostname)

            nodeset = nodes.remote_hosts.hosts
            for node in nodeset:
                hostname = node.split('.')[0]
                new_hostname = "cirrussearch{}".format(hostname.split('elastic')[1])
                # sre.hosts.rename -t T388610 elastic2055 cirrussearch2055
                run_arbitrary_cookbook('sre.hosts.rename', ['-t', self.task_id,
                                       hostname, new_hostname], new_hostname)

                # decide if we're codfw or eqiad
                fqdn_suffix = ""
                if "cirrussearch2" in new_hostname:
                    fqdn_suffix = ".codfw.wmnet"
                elif "cirrussearch1" in new_hostname:
                    fqdn_suffix = ".eqiad.wmnet"
                else:
                    raise RuntimeError("Couldn't figure out fqdn_suffix, are we neither in eqiad nor codfw?")
                run_arbitrary_cookbook('sre.dns.wipe-cache', [new_hostname + fqdn_suffix], new_hostname)

                # Add new, http and move-vlan arguments temporarily to facilitate OpenSearch migration (T388610)
                run_arbitrary_cookbook(
                    'sre.hosts.reimage', ['--os', 'bullseye', '-t', self.task_id, new_hostname,
                                          '--new', '--move-vlan'], new_hostname
                )

                # TODO: run puppet on host an additional time

            # TODO: Restart ferm across elastic fleet to account for DNS changes (required if renaming)
