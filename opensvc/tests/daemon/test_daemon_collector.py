import pytest

from daemon.collector import Collector
from utilities.storage import Storage


@pytest.fixture(scope='function')
def collector(mocker):
    thr = Collector()
    thr.log = mocker.MagicMock()
    mocker.patch.object(thr, 'get_data', return_value=None)
    return thr


@pytest.mark.ci
class TestRunCollector:
    @staticmethod
    def test_sends_nothing_while_the_local_monitor_is_in_init(collector, mocker):
        """
        While the monitor has not yet evaluated the status of the local
        objects, a daemon status would miss some, and the collector would
        purge their instances.
        """
        mocker.patch.object(collector, 'get_node_monitor', return_value=Storage({"status": "init"}))
        collector.run_collector()
        collector.get_data.assert_not_called()

    @staticmethod
    @pytest.mark.parametrize('status', ['rejoin', 'idle'])
    def test_collects_once_the_local_monitor_is_out_of_init(collector, mocker, status):
        mocker.patch.object(collector, 'get_node_monitor', return_value=Storage({"status": status}))
        collector.run_collector()
        collector.get_data.assert_called_once()
