"""Sync BGP sessions from network devices to Netbox"""

import logging

from ipaddress import IPv4Address, IPv6Address, ip_interface

from typing import Union

from pynetbox.core.query import RequestError
from spicerack.cookbook import CookbookBase, CookbookRunnerBase
from wmflib.interactive import ask_confirmation

from cookbooks.sre.network import get_junos_bgp_details

IPAddress = Union[IPv4Address, IPv6Address]

logger = logging.getLogger(__name__)


def _ip_sort_key(ip: IPAddress) -> tuple[int, IPAddress]:
    # Sort on version first: IPv4 and IPv6 objects can't be ordered against each other.
    return ip.version, ip


class SyncBgpNetbox(CookbookBase):
    """Sync BGP sessions from network devices to Netbox

    Cookbook to help with the project to document BGP sessions in Netbox.
    Not all types of sessions (groups, etc) are supported for now.

    Cookbook is idempotent and prompts the user before any intrusive change.

    Usage example:
        cookbook sre.network.sync-bgp-netbox --group Transit4 show cr3-ulsfo
        cookbook sre.network.sync-bgp-netbox sync cr3-ulsfo
        cookbook sre.network.sync-bgp-netbox --instance next sync cr3-ulsfo

    """

    def argument_parser(self):
        """As specified by Spicerack API."""
        parser = super().argument_parser()
        parser.add_argument("action", help="Action to perform", choices=["show", "sync"])
        parser.add_argument("device", help="Short hostname.")
        parser.add_argument("--group", type=str, help="BGP group (IX4, Transit6...)")
        # No choices: Spicerack validates the instance name against its config.
        # The default mirrors spicerack.netbox(), which connects to production when no instance is given.
        parser.add_argument(
            "--instance",
            default="production",
            help="Netbox instance to use, e.g. production or next (default: %(default)s)",
        )
        return parser

    def get_runner(self, args):
        """As required by Spicerack API."""
        return SyncBgpNetboxRunner(args, self.spicerack)


class SyncBgpNetboxRunner(CookbookRunnerBase):
    """As required by Spicerack API."""

    def __init__(self, args, spicerack):
        """Initialize the runner."""
        self.args = args
        self.device = args.device
        self.dry_run = spicerack.dry_run
        logger.info("Connecting to the Netbox %s instance.", args.instance)
        self.netbox = spicerack.netbox(instance=args.instance, read_write=True)
        self.remote = spicerack.remote()

        self.netbox_device = self.netbox.api.dcim.devices.get(name=self.device)
        if not self.netbox_device:
            raise RuntimeError(f"{self.device}: device not in Netbox.")
        if self.netbox_device.role.slug != "cr":
            raise RuntimeError(f"{self.device}: Only core routers are supported.")
        try:
            self.device_fqdn = self.netbox_device.primary_ip.dns_name
        except AttributeError as exc:
            raise RuntimeError(f"{self.device}: Missing primary IP in Netbox.") from exc
        if not self.device_fqdn:
            raise RuntimeError(f"{self.device}: Missing DNS name (FQDN) on primary IP in Netbox.")

        remote_host = self.remote.query("D{" + self.device_fqdn + "}")
        junos_bgp_sessions = get_junos_bgp_details(remote_host)

        # TODO move to spicerack if we're going to use it long term
        sessions_filters = {"device": args.device}
        if args.group:
            junos_bgp_sessions = {
                peer_ip: session
                for peer_ip, session in junos_bgp_sessions.items()
                if session.get("peer-group") == args.group
            }
            # Required in our netbox-bgp version, to be removed once we upgrade
            # in favor of passing the group name directly in bgpsession.filter()
            group = self.netbox.api.plugins.bgp.bgppeergroup.get(name=args.group)
            if group:
                sessions_filters["peer_group"] = group.id
            else:
                raise RuntimeError(f"{args.group}: not a valid Netbox BGP peer group.")

        nb_bgp_sessions: dict = {}
        for bgp_session in self.netbox.api.plugins.bgp.bgpsession.filter(**sessions_filters):
            nb_bgp_sessions[ip_interface(bgp_session.remote_address.address).ip] = dict(bgp_session)

        self.to_add = [
            {"peer-address": ip, **junos_bgp_sessions[ip]}
            for ip in sorted(junos_bgp_sessions.keys() - nb_bgp_sessions.keys(), key=_ip_sort_key)
        ]
        self.to_remove = [
            nb_bgp_sessions[ip] for ip in sorted(nb_bgp_sessions.keys() - junos_bgp_sessions.keys(), key=_ip_sort_key)
        ]
        if self.to_add:
            logger.info(
                "Sessions to add to Netbox:\n%s",
                "\n".join(f"{s['peer-address']} AS{s['peer-as']} {s['description']}" for s in self.to_add),
            )
        if self.to_remove:
            logger.info("Sessions to remove from Netbox:\n%s", "\n".join(s["display"] for s in self.to_remove))

        # Check that both sides ASN are present in Netbox
        stop_cookbook = False
        present_asn: set[int] = set()  # small optimisation to lower the amount of Netbox queries
        present_ips: set[int] = set()  # small optimisation to lower the amount of Netbox queries
        # Store all the peer groups names at once as there are not many of them
        self.nb_peer_groups: dict[str, dict[str, str]] = {
            pg.name: {
                "import_policies": pg.import_policies[0].name if pg.import_policies else "",
                "export_policies": pg.export_policies[0].name if pg.export_policies else "",
            }
            for pg in self.netbox.api.plugins.bgp.bgppeergroup.all()
        }
        self.nb_policies: dict[str, int] = {rp.name: rp.id for rp in self.netbox.api.plugins.bgp.routing_policy.all()}
        for bgp_session in self.to_add:
            if bgp_session["peer-group"] not in self.nb_peer_groups:
                stop_cookbook = True
                logger.error("Missing BGP group in Netbox: %s", bgp_session["peer-group"])
            for policy_name in ("import-policy", "export-policy"):
                if bgp_session[policy_name] not in self.nb_policies:
                    stop_cookbook = True
                    logger.error("Missing BGP policy in Netbox: %s", bgp_session[policy_name])
            for asn in ("peer-as", "local-as"):
                if bgp_session[asn] in present_asn:
                    continue
                if not self.netbox.api.ipam.asns.get(asn=bgp_session[asn]):
                    stop_cookbook = True
                    logger.error("Missing AS# in Netbox: %s", bgp_session[asn])
                present_asn.add(bgp_session[asn])
            for address in ("local-address", "peer-address"):
                if bgp_session[address] in present_ips:
                    continue
                if not self.netbox.api.ipam.ip_addresses.get(address=bgp_session[address]):
                    stop_cookbook = True
                    logger.error("Missing IP in Netbox: %s", bgp_session[address])
                present_ips.add(bgp_session[address])
        if stop_cookbook:
            raise RuntimeError(f"{self.device}: Please fix the above issues then retry.")

    def run(self):
        """Required by Spicerack API."""
        if not self.to_add and not self.to_remove:
            logger.info("%s: Netbox is in sync with the device.", self.args.device)
            return
        # log the diff
        if self.args.action == "show":
            return
        ask_confirmation("Apply the above changes?")

        for bgp_session in self.to_remove:
            logger.info(
                "%s: removing BGP session to %s (%s)",
                bgp_session["device"]["name"],
                bgp_session["remote_address"]["address"],
                bgp_session["peer-group"],
            )
            if self.dry_run:
                logger.info("Skipping the actual .delete() because of DRY-RUN")
                continue
            self.netbox.api.plugins.bgp.bgpsession.get(bgp_session["id"]).delete()

        for bgp_session in self.to_add:
            bgp_session_nb_format = {
                "device": self.netbox_device.id,
                # Name is not required through the API but required in the UI until we upgrade Netbox-BGP
                "name": bgp_session["description"] if bgp_session["description"] else "",
                # Related objects must be referenced by numeric ID or by dictionary of attributes.
                "local_as": {"asn": bgp_session["local-as"]},
                "remote_as": {"asn": bgp_session["peer-as"]},
                "peer_group": {"name": bgp_session["peer-group"]},
                # Even if the IP is without netmask, as the interfaces IPs are unique in Netbox, it finds them.
                "local_address": self.netbox.api.ipam.ip_addresses.get(address=bgp_session["local-address"]).id,
                "remote_address": self.netbox.api.ipam.ip_addresses.get(address=bgp_session["peer-address"]).id,
                "custom_fields": {"bfd": bgp_session.get("bfd-configuration-state", False)},
            }
            # because of https://github.com/netbox-community/netbox-bgp/issues/241 we can't store policies
            # as individual entries, so the current workaround is to store them as a space separated string,
            # Only add specific import/export policy if the policy is different from the peer_group policy
            if bgp_session["import-policy"] != self.nb_peer_groups[bgp_session["peer-group"]]["import_policies"]:
                bgp_session_nb_format["import_policies"] = [self.nb_policies[bgp_session["import-policy"]]]

            if bgp_session["export-policy"] != self.nb_peer_groups[bgp_session["peer-group"]]["export_policies"]:
                bgp_session_nb_format["export_policies"] = [self.nb_policies[bgp_session["export-policy"]]]

            logger.info(
                "%s: creating BGP session between %s and %s (%s and %s)",
                self.netbox_device.name,
                bgp_session["local-address"],
                bgp_session["peer-address"],
                bgp_session["local-as"],
                bgp_session["peer-as"],
            )
            if self.dry_run:
                logger.info("Skipping the actual .create() because of DRY-RUN")
                continue
            try:
                self.netbox.api.plugins.bgp.bgpsession.create(**bgp_session_nb_format)
            except RequestError as err:
                logger.error("Error while creating the session: %s", err.message)
                # As each sessions are independant, we continue if we have an issue creating a session
                continue
