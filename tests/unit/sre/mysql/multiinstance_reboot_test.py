"""
Unit tests for sre.mysql.multiinstance_reboot

Test using:
tox -e py313-lint_unit -- tests/unit/sre/mysql/multiinstance_reboot_test.py -vv
"""

import logging
from argparse import Namespace
from datetime import UTC, datetime
from typing import cast
from unittest import mock
from unittest.mock import MagicMock

from cookbooks.sre.mysql.multiinstance_reboot import MultiinstanceRebootRunner
from pytest import fixture
from spicerack.apt import AptGetHosts
from spicerack.mysql import Instance

log = logging.getLogger(__name__)


def mock_run_sync(*args, **kwargs):
    cmd = args[0] if args else ""
    log.info(f"Mock-running '{cmd}'")
    return iter([(MagicMock(), MagicMock())])


def mock_update_objects(changes, objects):
    log.info(f"Mock-running 'confctl update_objects {changes},{objects}'")


def mock_icinga_hosts(hosts):
    m = MagicMock()
    m.wait_for_optimal.side_effect = lambda: log.info(
        f"Mock-running 'icinga_hosts.wait_for_optimal {hosts}'"
    )
    return m


@fixture(autouse=True)
def set_logging(caplog):
    caplog.set_level(logging.INFO)
    caplog.handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))


@fixture(autouse=True)
def m_cursor():
    with mock.patch("spicerack.mysql.Instance.cursor") as m:
        m.return_value.__enter__.return_value = (mock.MagicMock(), mock.MagicMock())
        yield


@fixture(autouse=True)
def m_datetime():
    with mock.patch("cookbooks.sre.mysql.multiinstance_reboot.datetime") as m:
        m.now.return_value = datetime(2026, 5, 22, 0, 0, 0, tzinfo=UTC)
        yield m


def test_run_clouddb_multiinstance(caplog, mocker):
    m_sr = mocker.patch("spicerack.Spicerack", autospec=True)
    mocker.patch("cookbooks.sre.mysql.multiinstance_reboot.step")

    mock_host = MagicMock()
    mock_host.hosts = ["clouddb1001.eqiad.wmnet"]
    cast(MagicMock, mock_host.__str__).return_value = "clouddb1001.eqiad.wmnet"
    m_sr.remote.return_value.query.return_value = [mock_host]

    mock_host.run_sync.side_effect = mock_run_sync

    m_sr.apt_get.return_value = AptGetHosts(mock_host)
    # Ignore Spicerack's own apt logging, we already log it with mock_run_sync
    logging.getLogger("spicerack.apt").setLevel(logging.WARNING)

    mock_mysql_dbs = MagicMock()
    mock_instance_s1 = Instance(mock_host, name="s1")
    mock_instance_s2 = Instance(mock_host, name="s2")
    mock_mysql_dbs.list_hosts_instances.return_value = [
        mock_instance_s1,
        mock_instance_s2,
    ]
    m_sr.mysql.return_value.get_dbs.return_value = mock_mysql_dbs

    m_confctl = m_sr.confctl.return_value

    def mock_filter_objects(tags, name):
        class FilterOut:
            def __repr__(self) -> str:
                return f'name="{name}"'

        return [FilterOut()]

    m_confctl.filter_objects.side_effect = mock_filter_objects
    m_confctl.update_objects.side_effect = mock_update_objects

    m_sr.icinga_hosts.side_effect = mock_icinga_hosts

    args = Namespace(
        query="clouddb*",
        repool=True,
        skip_safety_checks=True,
        upgrade=True,
        task_id="T12345",
        reason="Rebooting",
    )
    runner = MultiinstanceRebootRunner(args, m_sr)
    runner.run()

    exp = """\
INFO Excluding the following: A:db-section-ms1,A:db-section-ms2,A:db-section-ms3,A:db-section-pc1,A:db-section-pc2,A:db-section-pc3,A:db-section-pc4,A:db-section-pc5,A:db-section-pc6,A:db-section-pc7,A:db-section-pc8
INFO Mock-running 'confctl update_objects {'pooled': 'no'},[name="clouddb1001.eqiad.wmnet"]'
INFO Mock-running '/usr/local/bin/mysql --socket /run/mysqld/mysqld.s1.sock --batch --execute "STOP SLAVE"'
INFO Mock-running '/usr/bin/systemctl stop mariadb@s1.service'
INFO Mock-running '/usr/local/bin/mysql --socket /run/mysqld/mysqld.s2.sock --batch --execute "STOP SLAVE"'
INFO Mock-running '/usr/bin/systemctl stop mariadb@s2.service'
INFO Mock-running 'DEBIAN_FRONTEND=noninteractive /usr/bin/apt-get --quiet --yes --option Dpkg::Options::="--force-confdef" --option Dpkg::Options::="--force-confold" dist-upgrade'
INFO Mock-running 'mountpoint /srv'
INFO Mock-running 'umount /srv'
INFO Mock-running 'swapoff -a'
INFO Mock-running '/usr/bin/systemctl set-environment MYSQLD_OPTS="--skip-slave-start"'
INFO Mock-running '/usr/bin/systemctl start mariadb@s1.service'
INFO Mock-running '$(readlink -f /usr/local/bin/mysql_upgrade) --socket /run/mysqld/mysqld.s1.sock --force'
INFO Mock-running '/usr/bin/systemctl restart mariadb@s1.service'
INFO Mock-running '/usr/local/bin/mysql --socket /run/mysqld/mysqld.s1.sock --batch --execute "START SLAVE"'
INFO Mock-running 'systemctl restart prometheus-mysqld-exporter@s1.service'
INFO Mock-running '/usr/bin/systemctl start mariadb@s2.service'
INFO Mock-running '$(readlink -f /usr/local/bin/mysql_upgrade) --socket /run/mysqld/mysqld.s2.sock --force'
INFO Mock-running '/usr/bin/systemctl restart mariadb@s2.service'
INFO Mock-running '/usr/local/bin/mysql --socket /run/mysqld/mysqld.s2.sock --batch --execute "START SLAVE"'
INFO Mock-running 'systemctl restart prometheus-mysqld-exporter@s2.service'
INFO Mock-running 'icinga_hosts.wait_for_optimal ['clouddb1001.eqiad.wmnet']'
INFO Mock-running 'confctl update_objects {'pooled': 'yes'},[name="clouddb1001.eqiad.wmnet"]'
"""
    assert caplog.text == exp
