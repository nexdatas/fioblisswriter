#!/usr/bin/env python
#   This file is part of nexdatas - Tango Server for FIO blissdata writer
#
#    Copyright (C) 2026 DESY, Jan Kotanski <jkotan@mail.desy.de>
#
#    nexdatas is free software: you can redistribute it and/or modify
#    it under the terms of the GNU General Public License as published by
#    the Free Software Foundation, either version 3 of the License, or
#    (at your option) any later version.
#
#    nexdatas is distributed in the hope that it will be useful,
#    but WITHOUT ANY WARRANTY; without even the implied warranty of
#    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#    GNU General Public License for more details.
#
#    You should have received a copy of the GNU General Public License
#    along with nexdatas.  If not, see <http://www.gnu.org/licenses/>.
#

""" Provides the access to a database with NDTS configuration files """

import collections
import time

import weakref
import threading
from blissdata.redis_engine.store import DataStore
from blissdata.redis_engine.scan import ScanState
try:
    # blissdata >= 2 (blissdata.redis_engine.exceptions is removed in 3)
    from blissdata.exceptions import EndOfStream
    from blissdata.exceptions import NoScanAvailable
except ImportError:
    from blissdata.redis_engine.exceptions import EndOfStream
    from blissdata.redis_engine.exceptions import NoScanAvailable

from .FIOFile import create_fio_file, saving_requested
from .StreamSet import StreamSet


class FIOWriterService:

    #: (:obj:`int`) number of the last scan keys kept to avoid writing
    #  scans twice
    MAX_WRITTEN_KEYS = 1000

    def __init__(self, redis_url, session, next_scan_timeout,
                 skip_final_parameters=False, max_string_parameter_size=300,
                 snapshot_blacklist=None, point_sleep_time=0.01, server=None,
                 datastore=None, requested_scans_only=False):
        """ constructor

        :param redis_url: blissdata redis url
        :type redis_url: :obj:`str`
        :param session: blissdata session name
        :type session: :obj:`str`
        :param next_scan_timeout: timeout  between the scans in seconds
        :type next_scan_timeout: :obj:`int`
        :param skip_final_parameters: skip final parameters
        :type skip_final_parameters: :obj:`bool`
        :param max_string_parameter_size: maximal string parameter size
        :type max_string_parameter_size: :obj:`int`
        :param snapshotblacklist: snapshot blacklist
        :type snapshotblacklist: :obj:`list` <:obj:`str`>
        :param point_sleep_time: sleep time between write point calls
        :type point_sleep_time: :obj:`float`
        :param server: NXSConfigServer instance
        :type server: :class:`tango.LatestDeviceImpl`
        :param datastore: blissdata datastore instance. When provided it is
                          used instead of creating one from ``redis_url``.
                          It allows injecting a mocked blissdata datastore
                          in tests.
        :type datastore: :class:`blissdata.redis_engine.store.DataStore`
        :param requested_scans_only: write only scans requested with
                                     :meth:`save_scan`, i.e. do not write
                                     the scans of the session
        :type requested_scans_only: :obj:`bool`
        """
        #: (:class:`StreamSet` or :class:`tango.LatestDeviceImpl`) stream set
        self._streams = StreamSet(weakref.ref(server) if server else None)
        #: (:obj:`bool`) service running flag
        self.__running = False
        #: (:obj:`bool`) service error flag
        self.__error = False
        #: (:obj:`int`) scan timeout in seconds
        self.__next_scan_timeout = next_scan_timeout
        self.__skip_final_parameters = skip_final_parameters
        self.__max_string_parameter_size = max_string_parameter_size
        self.__snapshot_blacklist = snapshot_blacklist
        self.__point_sleep_time = point_sleep_time

        #: (:obj:`str`) session name
        self.__session = session
        #: (:obj:`str`) blissdata redis url
        self.__redis_url = redis_url
        #: (:class:`blissdata.redis_engine.store.DataStore`) datastore.
        #  When not injected it is created lazily on start() so that the
        #  service (and the Tango device embedding it) can be built without
        #  a live redis connection.
        self.__datastore = datastore
        #: (:obj:`list`<:obj:`str`>) error list
        self.__errors = []
        #: (:class:`threading.Lock`) threading lock
        self.__error_lock = threading.Lock()
        #: (:obj:`dict`<:obj:`str`, :class:`ScanWriter`>) scan writers
        self.__sws = {}
        #: (:obj:`bool`) write only scans requested with save_scan
        self.__requested_scans_only = requested_scans_only
        #: (:class:`collections.deque` <:obj:`str`>) keys of the last
        #  scans which are written, i.e. which are not written again
        self.__written_keys = collections.deque(maxlen=self.MAX_WRITTEN_KEYS)
        #: (:class:`threading.Lock`) lock of the scan writers
        self.__sws_lock = threading.Lock()
        #: (:class:`threading.Lock`) lock of the datastore creation
        self.__datastore_lock = threading.Lock()

    def start(self):
        """ start writer service
        """
        self.__running = True
        timestamp = None
        self.__error = False
        self.__errors = []

        try:
            self.__get_datastore()
        except Exception as e:
            self.__error = True
            with self.__error_lock:
                self.__errors.append(str(e))
            self.__running = False
            return

        while self.__running:
            try:
                try:
                    timestamp, key = self.__datastore.get_next_scan(
                        since=timestamp, timeout=self.__next_scan_timeout
                    )
                except NoScanAvailable:
                    continue
                if self.__requested_scans_only:
                    continue
                scan = self.__datastore.load_scan(key)
                if self.__session in [scan.session, "__all__"]:
                    self.__write_scan(key, scan)
            except Exception as e:
                self.__error = True
                with self.__error_lock:
                    self.__errors.append(str(e))

    def __get_datastore(self):
        """ provides the blissdata datastore, created on the first call

        :returns: blissdata datastore
        :rtype: :class:`blissdata.redis_engine.store.DataStore`
        """
        with self.__datastore_lock:
            if self.__datastore is None:
                self.__datastore = DataStore(self.__redis_url)
            return self.__datastore

    def __write_scan(self, key, scan):
        """ starts a scan writer unless the scan is already written

        :param key: blissdata scan key
        :type key: :obj:`str`
        :param scan: blissdata scan
        :type scan: :class:`Scan`
        :returns: True if a new scan writer is started
        :rtype: :obj:`bool`
        """
        self.join_scans()
        with self.__sws_lock:
            if key in self.__written_keys:
                return False
            self.__written_keys.append(key)
            sw = ScanWriter(
                scan, self._streams, self.__next_scan_timeout,
                self.__skip_final_parameters,
                self.__max_string_parameter_size,
                self.__snapshot_blacklist, self.__point_sleep_time
            )
            self.__sws[key] = sw
            sw.start()
        return True

    def save_scan(self, key):
        """ requests writing of the given scan, e.g. by a Sardana scan saver

        The scan is accepted when it is or will be written. The scan info
        may be complete only when the scan is prepared, so a scan is refused
        only if its current info sets ``save`` to false. The scan writer
        skips the scan when saving is not requested by the prepared scan.

        :param key: blissdata scan key
        :type key: :obj:`str`
        :returns: True if the scan is accepted
        :rtype: :obj:`bool`
        """
        if not self.__running:
            self._streams.warn(
                "FIOWriterService::save_scan %s refused: "
                "the service is not running" % key)
            return False
        try:
            scan = self.__get_datastore().load_scan(key)
        except Exception as e:
            with self.__error_lock:
                self.__errors.append(str(e))
            self._streams.error(
                "FIOWriterService::save_scan cannot load %s: %s" % (key, e))
            return False
        info = scan.info or {}
        if "save" in info and not info["save"]:
            self._streams.info(
                "FIOWriterService::save_scan %s refused: "
                "saving not requested" % key)
            return False
        self.__write_scan(key, scan)
        return True

    def join_scans(self, stop=False):
        """ join scans  which are stopped

        :param stop: stop all scans flag
        :type stop: :obj:`bool`
        """
        stopped = []
        with self.__sws_lock:
            for key in list(self.__sws.keys()):
                sw = self.__sws[key]
                if stop:
                    sw.running = False
                if not sw.running:
                    stopped.append(self.__sws.pop(key))
        for sw in stopped:
            if sw.error:
                with self.__error_lock:
                    self.__errors.extend(sw.errors[:])
            sw.join()

    def get_status(self):
        """ get writer service status
        """
        if self.__error:
            status = "is FAILED"
        else:
            status = "is RUNNING" if self.__running else "is STOPPED"
        return "FIOBlissWriter %s" % status

    def stop(self):
        """ stop writer service
        """
        self.__running = False
        self.join_scans(stop=True)

    def errors(self):
        """ list of errors
        """
        errors = []
        with self.__error_lock:
            errors = self.__errors[:]
        return errors


class ScanWriter(threading.Thread):

    def __init__(self, scan, streams, next_scan_timeout,
                 skip_final_parameters=False, max_string_parameter_size=300,
                 snapshot_blacklist=None, point_sleep_time=0.01):
        """ constructor

        :param scan: blissdata redis url
        :type scan: :class:`Scan`
        :param streams: tango streams
        :type streams: :class:`StreamSet` or :class:`tango.LatestDeviceImpl`
        :param next_scan_timeout: timeout  between the scans in seconds
        :type next_scan_timeout: :obj:`int`
        :param skip_final_parameters: skip final parameters
        :type skip_final_parameters: :obj:`bool`
        :param max_string_parameter_size: maximal string parameter size
        :type max_string_parameter_size: :obj:`int`
        :param snapshotblacklist: snapshot blacklist
        :type snapshotblacklist: :obj:`list` <:obj:`str`>
        :param point_sleep_time: sleep time between write point calls
        :type point_sleep_time: :obj:`float`
        :param server: NXSConfigServer instance
        :type server: :class:`tango.LatestDeviceImpl`
        """
        threading.Thread.__init__(self)
        #: (:class:`Scan`) blissdata scan
        self._scan = scan
        #: (:class:`StreamSet` or :class:`tango.LatestDeviceImpl`) stream set
        self._streams = streams
        #: (:obj:`bool`) service running flag
        self.running = True
        #: (:obj:`bool`) service error flag
        self.error = False
        #: (:obj:`int`) scan timeout in seconds
        self.__next_scan_timeout = next_scan_timeout
        self.__skip_final_parameters = skip_final_parameters
        self.__max_string_parameter_size = max_string_parameter_size
        self.__snapshot_blacklist = snapshot_blacklist
        self.__point_sleep_time = point_sleep_time

        #: (:obj:`list`<:obj:`str`>) error list
        self.errors = []
        #: (:class:`threading.Lock`) threading lock
        self.error_lock = threading.Lock()

    def run(self):
        """ write scan data
        """
        self.running = True
        fiofl = None
        try:
            while self._scan.state < ScanState.PREPARED and self.running:
                time.sleep(self.__point_sleep_time)
                self._scan.update()
            if not saving_requested(self._scan.info):
                self._streams.info(
                    "FIOWriterService::write_scan SKIP: %s "
                    "(saving not requested)" % self._scan.number)
                return
            self._streams.info(
                "FIOWriterService::write_scan CREATE FILE: %s"
                % self._scan.number)

            fiofl = create_fio_file(
                self._scan,
                self._streams,
                self.__skip_final_parameters,
                self.__max_string_parameter_size,
                self.__snapshot_blacklist
            )

            if fiofl is None:
                return

            self._streams.info(
                "FIOWriterService::write_scan INIT: %s" % self._scan.number)
            fiofl.write_init_snapshot()

            fiofl.prepareChannels()

            while self.running:
                try:
                    self._scan.update(block=False)
                    self._streams.debug(
                        "FIOWriterService::write_scan SCAN POINT: %s"
                        % self._scan.number)
                    fiofl.write_scan_points()
                    time.sleep(self.__point_sleep_time)
                except EndOfStream:
                    break
                except Exception:
                    break

            counter = 0
            while self._scan.state < ScanState.CLOSED and self.running:
                counter += 1
                time.sleep(self.__point_sleep_time)
                self._scan.update(timeout=self.__next_scan_timeout)
                if counter > 30:
                    self._streams.error(
                        "FIOWriterService::write_scan scan.info not CLOSED: %s"
                        % self._scan.number)
                    self.running = False

            self._streams.info(
                "FIOWriterService::write_scan FINAL: %s" % self._scan.number)
            fiofl.write_final_snapshot()
        except Exception as e:
            self.error = True
            with self.error_lock:
                self.errors.append(str(e))
            self._streams.error("FIOWriterService::error %s" % str(e))
        finally:
            try:
                if fiofl is not None:
                    fiofl.close()
            except Exception as e:
                self.error = True
                with self.error_lock:
                    self.errors.append(str(e))
                self._streams.error("FIOWriterService::error %s" % str(e))
            self.running = False


def main():
    """ main function
    """

    import argparse

    parser = argparse.ArgumentParser(
        description="Start a Tango server for saving data from blisdata"
        "in FIO file"
    )
    parser.add_argument(
        "--redis-url", "-u",
        type=str,
        dest="redis_url",
        default="redis://localhost:6380",
        help="Blissdata redis url ('redis://localhost:6380' by default)",
    )
    parser.add_argument(
        "--session", "-s",
        type=str,
        dest="session",
        default="",
        help="Blissdata session name ('' by default)",
    )
    parser.add_argument(
        "--scan-timeout", "-t",
        type=int,
        dest="scan_timeout",
        default=0,
        help="Scan timeout (0 by default)",
    )

    args = parser.parse_args()
    FIOWriterService(args.redis_url, args.session, args.scan_timeout).start()


if __name__ == "__main__":
    main()
