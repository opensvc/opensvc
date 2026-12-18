"""
Collector Thread
"""
import glob
import json
import os
import logging
import time
from copy import deepcopy
from socket import socket, AF_INET, SOCK_STREAM

import daemon.shared as shared
import core.oc3path as oc3path
from env import Env
from utilities.lazy import lazy, unset_lazy
from utilities.naming import svc_pathvar, split_path
from utilities.semver import Semver

MAX_QUEUED = 1000
RESCAN_OC3_VERSION_INTERVAL = 24 * 60 * 60
REPLAY_OC3_INTERVAL = 5 * 60


class Collector(shared.OsvcThread):
    name = "collector"
    last_oc3_replay = time.time() - REPLAY_OC3_INTERVAL

    def reset(self):
        self.last_comm = None
        self.last_config = {}
        self.last_status = {}
        self.last_status_changed = set()

        # force oc3 replay on collector startup or reset
        self.last_oc3_replay = time.time() - REPLAY_OC3_INTERVAL

    def run(self):
        self.set_tid()
        self.log = logging.LoggerAdapter(logging.getLogger(Env.nodename+".osvcd.collector"), {"node": Env.nodename, "component": self.name})
        self.log.info("collector started")
        previous_interval_signature = ""
        previous_oc3_version = shared.NODE.oc3_version()
        last_scan_oc3 = time.time()
        self.reset()
        self.log.info("collector oc3 detected version: %s", self.oc3_version)

        while True:
            if self.stopped():
                self.exit()
            try:

                if time.time() - last_scan_oc3 > RESCAN_OC3_VERSION_INTERVAL:
                    unset_lazy(self, "oc3_version")
                if previous_oc3_version != self.oc3_version:
                    self.log.info("collector oc3 refresh version file %s: %s -> %s",
                                  Env.paths.oc3_version, previous_oc3_version, self.oc3_version)
                    previous_oc3_version = self.oc3_version
                    with open(Env.paths.oc3_version, 'w') as f:
                        json.dump({"version": str(self.oc3_version)}, f)

                self.do()
                self.update_status()
                interval_signature = "%d-%d-%d" % (self.db_update_interval, self.db_min_update_interval, self.db_min_ping_interval)
                if interval_signature != previous_interval_signature:
                    self.log.info("collector thread config: update_interval=%d, min_update_interval=%d, min_ping_interval=%d",
                                  self.db_update_interval, self.db_min_update_interval, self.db_min_ping_interval)
                    previous_interval_signature = interval_signature
            except Exception as exc:
                self.log.exception(exc)
                time.sleep(1)

    def get_last_status(self, data):
        """
        Identify changes in data
        """
        last_status = {}
        last_status_changed = set()

        def add_parents(_path, done=None):
            """
            Propagate change to the service parents
            """
            if done is None:
                done = []
            if _path in done:
                # break recursion loop
                return
            for nodename, ndata in data["nodes"].items():
                for path, sdata in ndata.get("services", {}).get("status", {}).items():
                    slaves = sdata.get("slaves", []) + sdata.get("scaler_slaves", [])
                    if _path not in slaves:
                        continue
                    if path in last_status_changed:
                        continue
                    last_status_changed.add(path)
                    add_parents(path, done=done+[_path])

        for path, nodename in self.last_status:
            if path is None:
                # node disappeared
                if data["nodes"].get(nodename) is None:
                    last_status_changed.add("@"+nodename)
            else:
                # instance disappeared
                if data["nodes"].get(nodename, {}).get("services", {}).get("status", {}).get(path) is None:
                    last_status_changed |= set([path, path+"@"+nodename])


        def hb_state_signature(node_hb_data):
            return " ".join(
                [
                    ",".join(
                        [
                            "%s:%s:%s:%s" % (hb_id, hb_data.get("state", ""), peer_name, peer_data.get("beating", ""))
                            for peer_name, peer_data in hb_data.get("peers", {}).items()
                        ])
                    for hb_id, hb_data in node_hb_data.items()
                ]
            )

        for nodename, ndata in data["nodes"].items():
            # detect node frozen, or hb changes
            node_frozen = ndata.get("frozen")
            node_hb = hb_state_signature(ndata.get("hb", {}))
            last_node_frozen = self.last_status.get((None, nodename), {"frozen": 0}).get("frozen", 0)
            last_node_hb = self.last_status.get((None, nodename), {"hb": ""}).get("hb", "")
            if node_frozen != last_node_frozen or node_hb != last_node_hb:
                last_status_changed.add("@"+nodename)
            last_status[(None, nodename)] = {"frozen": node_frozen, "hb": node_hb}

            # detect instances status changes
            for path, sdata in ndata.get("services", {}).get("status", {}).items():
                status_csum = sdata.get("csum", "") + \
                    str(sdata.get("monitor", {}).get("status_updated")) + \
                    str(sdata.get("monitor", {}).get("global_status_updated"))
                prev_status_csum = self.last_status.get((path, nodename))
                if status_csum != prev_status_csum:
                    last_status_changed.add(path+"@"+nodename)
                    if path not in last_status_changed:
                        last_status_changed.add(path)
                        add_parents(path)
                last_status[(path, nodename)] = status_csum

        return last_status, last_status_changed

    def config_sent_file(self, path):
        return os.path.join(svc_pathvar(path), "config_sent.json")

    def load_config_sent(self, path):
        p = self.config_sent_file(path)
        with open(p, "r") as f:
            return json.load(f)

    def dump_config_sent(self, path, csum):
        p = self.config_sent_file(path)
        with open(p, "w") as f:
            json.dump({
                "sent": time.time(),
                "csum": csum,
            }, f)

    def purge_configs_sent(self, paths):
        for p in paths:
            self.purge_config_sent(p)

    def purge_config_sent(self, path):
        self.log.info("purging sent config %s", path)
        p = self.config_sent_file(path)
        try:
            os.unlink(p)
        except:
            pass
        try:
            del self.last_config[path]
        except KeyError:
            pass

    def changed_config(self, data):
        """
        returns {"<path>": "csum", ...} where path is defined into daemondata nodes.<localhost>.services.config
        and where the config csum differ from the value detected during last changed_config function call.

        It uses config cache: self.last_config (dict {"<path>": "csum", ...}) to detect changes since last call.
        self.last_config is refreshed on each call.

        Already sent path:csum is not expected to be returned again, so during daemon startup, so we populate the
        self.last_config from the object's config_sent.json file. This file is updated when send_service_config succeed,
        so if send_service_config fails, same path:csum will be returned again during next daemon startup.

        To force a path:csum to be returned again, we have to remove its object's config_sent.json file and delete the
        live cache value self.last_config[path].
        """
        last_config = {}
        last_config_changed = {}
        for path, sdata in data["nodes"].get(Env.nodename, {}).get("services", {}).get("config", {}).items():
            _, _, kind = split_path(path)
            if kind in ("sec", "cfg", "ccfg", "usr"):
                # the collector drops updates for these kinds, so save the calls
                continue
            if path not in self.last_config:
                # first time we see this path, try populating our cache from the object's config_sent.json
                try:
                    self.last_config[path] = self.load_config_sent(path)["csum"]
                except Exception as exc:
                    self.last_config[path] = "force_send"
            config_csum = sdata.get("csum", 0)
            prev_config_csum = self.last_config.get(path, 0)
            if prev_config_csum and config_csum != prev_config_csum:
                # don't send all configs on daemon start
                last_config_changed[path] = config_csum
            last_config[path] = config_csum
        self.last_config = last_config
        return last_config_changed

    def init_collector(self):
        if shared.NODE.collector.reinit():
            self.log.info("the collector is reachable")
            self.reset()

    def do(self):
        self.reload_config()
        self.init_collector()
        if shared.NODE.collector_env.uuid == "":
            # don't even queue
            pass
        else:
            if shared.NODE.collector_env.has_oc2:
                if shared.NODE.collector.disabled():
                    self.queue_limit()
                else:
                    self.run_collector()
                    self.unqueue_xmlrpc()
                    self.oc3_replay()
            elif shared.NODE.collector_env.has_oc3:
                # no oc2 to unqueue the xmlrpc calls to, keep the queue bounded
                self.queue_limit()
                if self.oc3_version >= Semver(1, 0, 4):
                    self.run_collector()
                    self.oc3_replay()
                else:
                    # without oc2, the daemon status and ping need the oc3
                    # feeder api. retry the version detection on next loop.
                    unset_lazy(self, "oc3_version")
        if not self.stopped():
            with shared.COLLECTOR_TICKER:
                shared.COLLECTOR_TICKER.wait(self.db_update_interval)

    def queue_limit(self):
        overlimit = len(shared.COLLECTOR_XMLRPC_QUEUE) - MAX_QUEUED
        if overlimit > 0:
            #self.log.warning("drop %d queued messages", overlimit)
            for _ in range(overlimit):
                shared.COLLECTOR_XMLRPC_QUEUE.pop()

    def unqueue_xmlrpc(self):
        while True:
            if self.stopped():
                return
            try:
                args, kwargs = shared.COLLECTOR_XMLRPC_QUEUE.pop()
            except IndexError:
                break
            if len(args) == 0:
                continue
            try:
                #self.log.info("call %s", args[0])
                shared.NODE.collector.call(*args, **kwargs)
            except Exception as exc:
                self.log.error("call %s: %s", args[0], exc)
                time.sleep(0.2)
                shared.NODE.collector.disable()

    def send_containerinfo(self, path):
        if self.stopped():
            return
        if not shared.NODE.collector_env.has_oc2:
            # push_containerinfo has no oc3 implementation
            return

        with shared.SERVICES_LOCK:
            if path not in shared.SERVICES:
                return
            service = shared.SERVICES[path]
            if not service.has_encap_resources:
                return
            containers = [container.send_containerinfo_arg()
                          for container in service.get_resources('container')]

        if len(containers) == 0:
            return

        self.log.info("send service %s container info", path)
        try:
            shared.NODE.collector.call("push_containerinfo", path, containers)
        except Exception as exc:
            self.log.error("call push_containerinfo %s: %s", path, exc)
            shared.NODE.collector.disable()

    def send_service_config(self, path, csum):
        if self.stopped():
            return

        if self.oc3_version >= Semver(1, 0, 3):
            with shared.SERVICES_LOCK:
                if path not in shared.SERVICES:
                    return
                try:
                    data = shared.SERVICES[path].oc3_object_config_body()
                except Exception as err:
                    self.log.info("skip send service %s config: %s",path, str(err))
                    return
        elif not shared.NODE.collector_env.has_oc2:
            # no collector to push the config to, don't mark it sent
            return
        else:
            with shared.SERVICES_LOCK:
                if path not in shared.SERVICES:
                    return
                data = shared.SERVICES[path].send_service_config_args()

        sent = False
        try:
            if self.oc3_version >= Semver(1, 0, 3):
                begin = time.time()
                api_verb = "POST"
                api_path = oc3path.FEED_OBJECT_CONFIG
                headers = {"Accept": "application/json", "Content-Type": "application/json"}
                self.log.info("%s %s object config %s", api_verb, api_path, path)
                status_code, _ = shared.NODE.oc3_request_feed(api_verb, api_path, data=data, headers=headers)
                if status_code != 202:
                    self.log.warning("%s %s unexpected status code %d for object %s completed in %0.3f",
                                     api_verb, api_path, status_code, path, time.time() - begin)
                else:
                    sent = True
            else:
                self.log.info("send service %s config", path)
                shared.NODE.collector.call("push_config", data)
                sent = True
        except Exception as exc:
            self.log.error("call push_config %s: %s", path, exc)
            if self.oc3_version < Semver(1, 0, 3):
                shared.NODE.collector.disable()
            sent = False

        if sent:
            try:
                self.dump_config_sent(path, csum)
            except Exception as exc:
                self.log.warning("writing config sent persistent cache file: %s", exc)

    def send_daemon_status(self, data):
        if self.last_status_changed:
            self.log.debug("send daemon status, %d changes", len(self.last_status_changed))
        else:
            self.log.debug("send daemon status, resync")
        try:
            if self.oc3_version >= Semver(1, 0, 4):
                begin = time.time()
                api_verb = "POST"
                api_path = oc3path.FEED_DAEMON_STATUS
                body = {
                    "version": "2.1",
                    "data": data,
                    "changes": list(self.last_status_changed)
                }
                status_code, response_body = shared.NODE.oc3_request_feed(api_verb, api_path, data=body)
                if status_code != 202:
                    self.log.warning("collector %s %s unexpected status code %d %0.3f", api_verb, api_path, status_code, time.time() - begin)
                else:
                    self.log.debug("collector %s %s status code %d %0.3f", api_verb, api_path, status_code, time.time() - begin)
                    object_without_config = response_body.get("object_without_config", [])
                    if len(object_without_config) > 0:
                        # purge configs sent of object_without_config
                        # => next run will send service config to collector
                        self.purge_configs_sent(object_without_config)
                    nodes_with_action_queued = response_body.get("node_with_action_queued", [])
                    if nodes_with_action_queued is not None and len(nodes_with_action_queued) > 0:
                        for nodename in nodes_with_action_queued:
                            self.queue_actions(nodename)
            else:
                shared.NODE.collector.call("push_daemon_status", data, list(self.last_status_changed))
        except Exception as exc:
            self.log.error("call push_daemon_status: %s", exc)
            if self.oc3_version < Semver(1, 0, 4):
                shared.NODE.collector.disable()
        self.last_comm = time.time()

    def ping(self, data):
        if self.stopped():
            return
        self.log.debug("ping the collector")
        try:
            if self.oc3_version >= Semver(1, 0, 4):
                begin = time.time()
                api_verb = "POST"
                api_path = oc3path.FEED_DAEMON_PING
                body = {
                    "version": "2.1",
                    "nodes": list(data.get("nodes", {}).keys()),
                    "objects": list(data.get("services", {}).keys()),
                }
                self.log.debug("%s %s %s", api_verb, api_path, body)
                status_code, response_body = shared.NODE.oc3_request_feed(api_verb, api_path, data=body)
                self.log.debug("%s %s %d %0.3f", api_verb, api_path, status_code, time.time() - begin)
                if status_code == 202:
                    object_without_config = response_body.get("object_without_config", [])
                    if len(object_without_config) > 0:
                        # purge configs sent of object_without_config
                        # => next run will send service config to collector
                        self.purge_configs_sent(object_without_config)
                    nodes_with_action_queued = response_body.get("node_with_action_queued", [])
                    if nodes_with_action_queued is not None and len(nodes_with_action_queued) > 0:
                        for nodename in nodes_with_action_queued:
                            self.queue_actions(nodename)
                elif status_code == 204:
                    self.log.debug("ping rejected, collector ask for resync")
                    self.send_daemon_status(data)
                else:
                    self.log.warning("%s %s unexpected status code %d completed in %0.3f", api_verb, api_path, status_code, time.time() - begin)
            else:
                result = shared.NODE.collector.call("daemon_ping")
                if result and result.get("info") == "resync":
                    self.log.info("ping rejected, collector ask for resync")
                    self.send_daemon_status(data)
        except Exception as exc:
            self.log.error("call daemon_ping: %s", exc)
            if self.oc3_version < Semver(1, 0, 4):
                shared.NODE.collector.disable()
        self.last_comm = time.time()

    def get_data(self):
        """
        Get a copy of the monitor thread, expunged from encap services,
        to avoid missing changes happening during our work
        """
        if "monitor" not in shared.THREADS:
            # the monitor thread is not started
            return
        data = self.daemon_status_data.get_copy(["monitor"])
        _data = {
            "cluster_id": self.cluster_id,
            "cluster_name": self.cluster_name,
            "nodes": {},
            "services": {},
        }
        for key in data:
            if key not in _data:
                _data[key] = data[key]

        for nodename in data["nodes"]:
            try:
                instances_status = data["nodes"][nodename]["services"]["status"]
                instances_config = data["nodes"][nodename]["services"]["config"]
                node_frozen = data["nodes"][nodename]["frozen"]
            except (TypeError, KeyError):
                continue
            if instances_status is None:
                continue
            if instances_config is None:
                continue
            for path in list(instances_status.keys()):
                if path not in instances_config:
                    # deleted object instance
                    continue
                if path not in data["services"]:
                    # deleted object
                    continue
                if not instances_status[path]:
                    continue
                if instances_status[path].get("encap") is True:
                    continue
                if nodename not in _data["nodes"]:
                    _data["nodes"][nodename] = {
                        "services": {
                            "config": {},
                            "status": {},
                        },
                    }
                _data["nodes"][nodename]["frozen"] = node_frozen
                _data["nodes"][nodename]["services"]["status"][path] = instances_status[path]
                _data["nodes"][nodename]["services"]["config"][path] = instances_config[path]
                _data["nodes"][nodename]["hb"] = deepcopy(data["nodes"][nodename]["hb"])
                _data["services"][path] = data["services"][path]
        return _data

    def run_collector(self):
        if self.get_node_monitor().status == "init":
            return
        data = self.get_data()
        if data is None:
            return
        if len(data["services"]) == 0:
            #self.log.debug("no service")
            return

        # TODO: move send service config to speaker block, this require first:
        #  1- send_service_config should support non local objects.
        #  2- changed_config should also return the non local objects.
        #  3- send_containerinfo should be removed (its tasks should be done
        #     during send_daemon_status) should be sufficient
        #  This will allow speaker to use the "object_without_config" oc3 response
        #  and force collector object config deleted to be pushed again.
        #  Until this, we can only fix a collector object config deleted that exists
        #  on the collector speaker.
        changed_config = self.changed_config(data)
        for path, csum in changed_config.items():
            self.send_service_config(path, csum)
            self.send_containerinfo(path)

        if self.speaker():
            last_status, last_status_changed = self.get_last_status(data)
            now = time.time()
            self.last_status_changed |= last_status_changed
            if self.last_comm is None:
                self.send_daemon_status(data)
            elif self.last_status_changed:
                if self.last_comm <= now - self.db_min_update_interval:
                    self.send_daemon_status(data)
                    self.last_status_changed = set()
                else:
                    # avoid storming the collector with daemon status updates
                    pass
            elif self.last_comm <= now - self.db_min_ping_interval:
                self.ping(data)
            self.last_status = last_status

    def oc3_replay(self):
        if time.time() - self.last_oc3_replay < REPLAY_OC3_INTERVAL:
            return
        elif self.oc3_version < Semver(1, 0, 11):
            self.last_oc3_replay = time.time()
            return

        self.last_oc3_replay = time.time()

        replay_dir = os.path.join(Env.paths.pathtmpv, "oc3_replay")
        os.makedirs(replay_dir, exist_ok=True)

        for f in glob.glob(os.path.join(replay_dir, "oc3_feed_instance_action_*.json")):
            self.log.debug("replaying %s", f)
            try:
                data = json.load(open(f))
                path = data.get("path", "")
                if path == "":
                    self.log.debug("replaying %s: unexpected empty path found", f)
                    continue
                begin = time.time()
                api_verb = "PUT"
                api_path = oc3path.FEED_INSTANCE_ACTION
                headers = {"Accept": "application/json", "Content-Type": "application/json"}

                self.log.debug("replay: %s %s instance action %s", api_verb, api_path, path)
                status_code, _ = shared.NODE.oc3_request_feed(api_verb, api_path, data=data, headers=headers, timeout=2)
                if status_code in [202, 400]:
                    self.log.debug("replay: %s %s status code %d for object %s completed in %0.3f",
                                  api_verb, api_path, status_code, path, time.time() - begin)
                    try:
                        os.unlink(f)
                    except Exception as exc:
                        self.log.debug("replaying %s unable to remove %s",f, str(exc))
                else:
                    self.log.debug("replay: %s %s unexpected status code %d for object %s completed in %0.3f",
                                   api_verb, api_path, status_code, path, time.time() - begin)
            except Exception as exc:
                self.log.debug("replaying %s failed: %s", f, str(exc))

    @lazy
    def oc3_version(self):
        """
        returns the oc3 feeder api version

        returned values:
            status code 200 => version from body
            status code 404 => null version 0.0.0
            else fallback to previous cached version value (that may be version 0.0.0 if no previous cache)
        """
        null_version = Semver(0, 0, 0)
        version = shared.NODE.oc3_version()
        api_verb = "GET"
        api_path = oc3path.FEED_VERSION
        try:
            if not shared.NODE.collector_env.feeder:
                return null_version
            status_code, schema = shared.NODE.oc3_request_feed(api_verb, api_path)
            if status_code == 200:
                if isinstance(schema, dict):
                    s = schema.get("version", "0.0.0")
                    version = Semver.parse(s)
            elif status_code in [404]:
                if version != Semver():
                    # collector has no anymore oc3 configured, reset to null
                    self.log.warning("oc3 version skip cache (%s %s http status code %d)", api_verb, api_path, status_code)
                version = null_version
            else:
                # 502 Bad Gateway, 503 Service Unavailable: oc3 is not yet ready
                self.log.warning("oc3 version preserve cache (%s %s http status code %d)", api_verb, api_path, status_code)
        except Exception as err:
            if version > null_version:
                self.log.warning("oc3 version preserve cache (%s %s error: %s)", api_verb, api_path, str(err))
        return version

    def queue_actions(self, nodename):
        # TODO improve nodename and port detection
        self.log.info("send dequeue_actions to node %s...", nodename)
        sock = socket(AF_INET, SOCK_STREAM)
        sock.settimeout(1)
        sock.connect((nodename, 1214))
        sock.send(b"dequeue_actions")
        sock.close()
