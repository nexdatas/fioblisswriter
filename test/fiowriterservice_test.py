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
# \package test nexdatas
# \file fiowriterservice_test.py
# unittests for the FIOWriterService API with a mocked blissdata datastore
#
import unittest
import sys
import time

from blissdata.redis_engine.scan import ScanState

import fioblisswriter.FIOWriterService as FIOWriterServiceModule
from fioblisswriter.FIOWriterService import FIOWriterService, ScanWriter
from fioblisswriter.FIOFile import saving_requested
from fioblisswriter.StreamSet import StreamSet


if sys.version_info > (3,):
    unicode = str
    long = int


# a mocked blissdata scan exposing only the attributes used by the service
class MockScan(object):

    # constructor
    # \param session scan session name
    def __init__(self, session="mock_session"):
        #: (:obj:`str`) scan session
        self.session = session


# a mocked prepared blissdata scan with scan info
class MockPreparedScan(object):

    # constructor
    # \param info scan info
    def __init__(self, info):
        #: (:obj:`dict`) scan info
        self.info = info
        #: (:obj:`int`) scan number
        self.number = 12
        #: (:class:`ScanState`) scan state
        self.state = ScanState.PREPARED
        #: (:obj:`str`) scan session
        self.session = "mock_session"

    # mocked update
    def update(self, *args, **kwargs):
        pass


# a mocked blissdata datastore replacing
# :class:`blissdata.redis_engine.store.DataStore`.
# It never connects to redis so it can be injected in tests.
class MockDataStore(object):

    # constructor
    def __init__(self):
        #: (:obj:`int`) number of get_next_scan calls
        self.get_next_scan_calls = 0
        #: (:obj:`list` <:obj:`str`>) loaded scan keys
        self.loaded_keys = []
        #: (:class:`FIOWriterService`) service to stop after the first scan
        self.service = None
        #: (:class:`MockScan`) scan returned by load_scan
        self.scan = MockScan()

    # mocked get_next_scan
    # \param since last timestamp
    # \param timeout scan timeout
    def get_next_scan(self, since=None, timeout=None):
        self.get_next_scan_calls += 1
        # stop the service loop after the first iteration
        if self.service is not None:
            self.service._FIOWriterService__running = False
        return (123, "scankey")

    # mocked load_scan
    # \param key scan key
    def load_scan(self, key):
        self.loaded_keys.append(key)
        return self.scan


# test fixture
class FIOWriterServiceTest(unittest.TestCase):

    # constructor
    # \param methodName name of the test method
    def __init__(self, methodName):
        unittest.TestCase.__init__(self, methodName)

        self.seed = long(time.time() * 256)  # use fractional seconds

        #: (:obj:`str`) dummy redis url - never used with the mock datastore
        self.__url = "redis://localhost:6380"

    # test starter
    # \brief Common set up
    def setUp(self):
        print("\nsetting up...")
        print("SEED = %s" % self.seed)

    # test closer
    # \brief Common tear down
    def tearDown(self):
        print("tearing down ...")

    # Exception tester
    # \param exception expected exception
    # \param method called method
    # \param args list with method arguments
    # \param kwargs dictionary with method arguments
    def myAssertRaise(self, exception, method, *args, **kwargs):
        try:
            error = False
            method(*args, **kwargs)
        except Exception:
            error = True
        self.assertEqual(error, True)

    # helper creating a service with an injected mocked datastore
    # \param session blissdata session name
    # \returns (service, mocked datastore) tuple
    def __service(self, session="__all__", requested_scans_only=False):
        ds = MockDataStore()
        svc = FIOWriterService(
            self.__url, session, 0, datastore=ds,
            requested_scans_only=requested_scans_only)
        ds.service = svc
        return svc, ds

    # helper replacing create_fio_file by a recorder of the created scans
    # \returns list of the created scans
    def __record_created(self):
        created = []

        def create_fio_file(scan, *args, **kwargs):
            created.append(scan)

        orig = FIOWriterServiceModule.create_fio_file
        FIOWriterServiceModule.create_fio_file = create_fio_file
        self.addCleanup(
            setattr, FIOWriterServiceModule, "create_fio_file", orig)
        return created

    # constructor test
    # \brief It tests that the mocked datastore is injected
    def test_constructor(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        # the injected datastore is used instead of a real one
        self.assertTrue(svc._FIOWriterService__datastore is ds)
        # a freshly built service is stopped and error free
        self.assertEqual(svc.get_status(), "FIOBlissWriter is STOPPED")
        self.assertEqual(svc.errors(), [])

    # get_status test
    # \brief It tests the three service status strings
    def test_get_status(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, _ = self.__service()
        self.assertEqual(svc.get_status(), "FIOBlissWriter is STOPPED")

        svc._FIOWriterService__running = True
        self.assertEqual(svc.get_status(), "FIOBlissWriter is RUNNING")

        svc._FIOWriterService__error = True
        self.assertEqual(svc.get_status(), "FIOBlissWriter is FAILED")

    # errors test
    # \brief It tests that errors() returns a copy of the error list
    def test_errors(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, _ = self.__service()
        self.assertEqual(svc.errors(), [])

        svc._FIOWriterService__errors.append("boom")
        errs = svc.errors()
        self.assertEqual(errs, ["boom"])
        # a copy is returned - mutating it does not affect the service
        self.assertTrue(errs is not svc._FIOWriterService__errors)
        errs.append("other")
        self.assertEqual(svc.errors(), ["boom"])

    # join_scans test
    # \brief It tests join_scans with no running scan writers
    def test_join_scans_empty(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, _ = self.__service()
        # with no scan writers join_scans is a no-op and does not raise
        svc.join_scans()
        svc.join_scans(stop=True)
        self.assertEqual(svc.errors(), [])

    # start test
    # \brief It tests one start() iteration with a mocked datastore
    def test_start_skips_other_session(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        # the service session differs from the scan session so no
        # ScanWriter is spawned and start() returns after one iteration
        svc, ds = self.__service(session="my_session")
        ds.scan = MockScan(session="other_session")

        svc.start()

        self.assertEqual(ds.get_next_scan_calls, 1)
        self.assertEqual(ds.loaded_keys, ["scankey"])
        self.assertEqual(svc.get_status(), "FIOBlissWriter is STOPPED")
        self.assertEqual(svc.errors(), [])

    # saving_requested test
    # \brief It tests which scans are saved
    def test_saving_requested(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        self.assertTrue(saving_requested({"filename": "/tmp/a.nxs"}))
        self.assertTrue(
            saving_requested({"save": True, "filename": "/tmp/a.nxs"}))
        self.assertFalse(
            saving_requested({"save": False, "filename": "/tmp/a.nxs"}))
        self.assertFalse(
            saving_requested({"save": None, "filename": "/tmp/a.nxs"}))
        self.assertFalse(saving_requested({"save": True, "filename": None}))
        self.assertFalse(saving_requested({"save": True}))
        self.assertFalse(saving_requested({}))

    # ScanWriter test
    # \brief It tests that scans without requested saving are skipped
    def test_scan_writer_skips_unsaved_scans(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        for info in [
                {"save": False, "filename": "/tmp/fiobw_skip.nxs"},
                {"save": True, "filename": None},
                {"save": True}]:
            sw = ScanWriter(MockPreparedScan(info), StreamSet(None), 0)
            sw.run()
            self.assertEqual(created, [])
            self.assertFalse(sw.running)
            self.assertFalse(sw.error)
            self.assertEqual(sw.errors, [])

        # a scan to save reaches the file creation
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/fiobw_skip.nxs"})
        sw = ScanWriter(scan, StreamSet(None), 0)
        sw.run()
        self.assertEqual(created, [scan])
        self.assertFalse(sw.running)
        self.assertEqual(sw.errors, [])

    # ScanWriter test
    # \brief It tests that errors of the scan writer are reported
    def test_scan_writer_reports_errors(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        def create_fio_file(scan, *args, **kwargs):
            raise RuntimeError("cannot create the file")

        orig = FIOWriterServiceModule.create_fio_file
        FIOWriterServiceModule.create_fio_file = create_fio_file
        self.addCleanup(
            setattr, FIOWriterServiceModule, "create_fio_file", orig)
        svc, ds = self.__service()
        ds.scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/fiobw_error.nxs"})
        svc._FIOWriterService__running = True

        self.assertTrue(svc.save_scan("scankey"))
        svc.join_scans(stop=True)

        self.assertEqual(svc.errors(), ["cannot create the file"])

    # SaveScan test
    # \brief It tests that requested scans are written once
    def test_save_scan(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service(session="other_session")
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/fiobw_save.nxs"})
        ds.scan = scan

        # the service is not running
        self.assertFalse(svc.save_scan("scankey"))
        self.assertEqual(ds.loaded_keys, [])

        svc._FIOWriterService__running = True
        # scans of other sessions are written when requested
        self.assertTrue(svc.save_scan("scankey"))
        # a scan requested again is accepted but not written twice
        self.assertTrue(svc.save_scan("scankey"))
        svc.join_scans(stop=True)
        self.assertEqual(created, [scan])
        self.assertEqual(ds.loaded_keys, ["scankey", "scankey"])
        self.assertEqual(svc.errors(), [])

    # SaveScan test
    # \brief It tests that scans with saving switched off are refused
    def test_save_scan_refused(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service()
        svc._FIOWriterService__running = True
        ds.scan = MockPreparedScan(
            {"save": False, "filename": "/tmp/fiobw_save.nxs"})

        self.assertFalse(svc.save_scan("scankey"))

        # the scan info is complete only when the scan is prepared, i.e.
        # scans without save are accepted and skipped by the scan writer
        ds.scan = MockPreparedScan({})
        self.assertTrue(svc.save_scan("scankey2"))
        svc.join_scans(stop=True)
        self.assertEqual(created, [])
        self.assertEqual(svc.errors(), [])

    # SaveScan test
    # \brief It tests that unknown scans are refused
    def test_save_scan_unknown(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        svc._FIOWriterService__running = True

        def load_scan(key):
            raise KeyError(key)

        ds.load_scan = load_scan

        self.assertFalse(svc.save_scan("unknown"))
        self.assertEqual(len(svc.errors()), 1)

    # start test
    # \brief It tests that requested scans are not written again
    def test_start_skips_requested_scan(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service()
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/fiobw_save.nxs"})
        ds.scan = scan
        svc._FIOWriterService__running = True
        self.assertTrue(svc.save_scan("scankey"))

        # the session listener gets the same scan
        svc.start()
        svc.join_scans(stop=True)

        self.assertEqual(created, [scan])
        self.assertEqual(svc.errors(), [])

    # start test
    # \brief It tests that session scans are not written in the
    #  requested scans only mode
    def test_start_requested_scans_only(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service(requested_scans_only=True)
        ds.scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/fiobw_save.nxs"})

        svc.start()
        svc.join_scans(stop=True)

        self.assertEqual(ds.get_next_scan_calls, 1)
        self.assertEqual(ds.loaded_keys, [])
        self.assertEqual(created, [])

    # join_scans test
    # \brief It tests that running scan writers are kept
    def test_join_scans_keeps_running_writers(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        sws = svc._FIOWriterService__sws

        class Writer(object):

            def __init__(self, running):
                self.running = running
                self.error = False
                self.joined = False

            def join(self):
                self.joined = True

        running, stopped = Writer(True), Writer(False)
        sws.update({"running": running, "stopped": stopped})

        svc.join_scans()
        self.assertEqual(list(sws.keys()), ["running"])
        self.assertTrue(stopped.joined)
        self.assertFalse(running.joined)

        svc.join_scans(stop=True)
        self.assertEqual(sws, {})
        self.assertTrue(running.joined)
        self.assertFalse(running.running)


if __name__ == '__main__':
    unittest.main()
