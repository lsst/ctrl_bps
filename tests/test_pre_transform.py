# This file is part of ctrl_bps.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This software is dual licensed under the GNU General Public License and also
# under a 3-clause BSD license. Recipients may choose which of these licenses
# to use; please see the files gpl-3.0.txt and/or bsd_license.txt,
# respectively.  If you choose the GPL option then the following text applies
# (but note that there is still no warranty even if you opt for BSD instead):
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.
import errno
import logging
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

from qg_test_utils import make_test_quantum_graph

from lsst.ctrl.bps import BpsConfig, BpsSubprocessError, ClusteredQuantumGraph, pre_transform
from lsst.pipe.base import QuantumGraph
from lsst.pipe.base.quantum_graph import PredictedQuantumGraph
from lsst.pipe.base.tests.mocks import InMemoryRepo

TESTDIR = os.path.abspath(os.path.dirname(__file__))
_LOG = logging.getLogger(__name__)


class TestExecute(unittest.TestCase):
    """Test execution."""

    def setUp(self):
        self.file = tempfile.NamedTemporaryFile("w+")
        self.logger = logging.getLogger("lsst.ctrl.bps")

    def tearDown(self):
        self.file.close()

    def testSuccessfulExecution(self):
        """Test exit status if command succeeded."""
        content = "Successful execution"
        command = f"{sys.executable} -c 'print(\"{content}\")'"
        with self.assertLogs(logger=self.logger, level="INFO") as cm:
            status = pre_transform.execute(command, self.file.name)
        self.assertIn(content, cm.output[0])
        self.file.seek(0)
        file_contents = self.file.read()
        self.assertIn(command, file_contents)
        self.assertIn(content, file_contents)
        self.assertEqual(status, 0)

    def testFailingExecution(self):
        """Test exit status if command failed."""
        status = pre_transform.execute("false", self.file.name)
        self.assertIn("false", self.file.read())
        self.assertNotEqual(status, 0)

    def testMultiByteCharacters(self):
        """Test output with characters that do not fit in one read."""
        command = f"{sys.executable} -c 'print(\"x\" + 5000 * chr(181))'"
        status = pre_transform.execute(command, self.file.name)
        self.assertEqual(status, 0)
        self.assertEqual(self.file.read().count(chr(181)), 5000)


class TestCreatingQuantumGraph(unittest.TestCase):
    """Test quantum graph creation."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(dir=TESTDIR)
        self.settings = {
            "createQuantumGraph": "touch {qgraphFile}",
            "submitPath": self.tmpdir,
            "whenSaveJobQgraph": "NEVER",
            "uniqProcName": "my_test",
            "qgraphFileTemplate": "{uniqProcName}.qg",
        }
        self.logger = logging.getLogger("lsst.ctrl.bps")

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def testSuccess(self):
        """Test if a new quantum graph was created successfully."""
        config = BpsConfig(self.settings, search_order=[])
        with self.assertLogs(logger=self.logger, level="INFO") as cm:
            qgraph_filename = pre_transform.create_quantum_graph(config, self.tmpdir)
        _, command = config.search("createQuantumGraph", opt={"curvals": {"qgraphFile": qgraph_filename}})
        self.assertIn(command, cm.output[0])
        self.assertTrue(os.path.exists(qgraph_filename))

    def testCommandMissing(self):
        """Test if error is caught when the command is missing."""
        del self.settings["createQuantumGraph"]
        config = BpsConfig(self.settings, search_order=[])
        with self.assertRaisesRegex(KeyError, "command.*not found"):
            pre_transform.create_quantum_graph(config, self.tmpdir)

    def testFailure(self):
        """Test if error is caught when the quantum graph creation fails."""
        self.settings["createQuantumGraph"] = "bash -c  'exit 2'"
        config = BpsConfig(self.settings, search_order=[])
        with self.assertRaises(BpsSubprocessError) as cm:
            pre_transform.create_quantum_graph(config, self.tmpdir)
        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.assertIn("non-zero exit code", str(cm.exception))


class TestUpdatingQuantumGraph(unittest.TestCase):
    """Test quantum graph update."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(dir=TESTDIR)
        self.settings = {
            "updateQuantumGraph": "bash -c 'echo foo > {qgraphFile}'",
            "submitPath": self.tmpdir,
            "whenSaveJobQgraph": "NEVER",
            "uniqProcName": "my_test",
            "qgraphFileTemplate": "{uniqProcName}.qg",
            "inputQgraphFile": f"{self.tmpdir}/src.qg",
        }
        self.logger = logging.getLogger("lsst.ctrl.bps")

        # Create a file in the temporary directory that will serve as
        # the file with a quantum graph that needs updating.
        self.src = Path(self.settings["inputQgraphFile"])
        self.src.write_text("foo\n")

        self.backup = Path(f"{self.src.parent}/{self.src.stem}_orig{self.src.suffix}")

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def testSuccess(self):
        """Test if the quantum graph was updated."""
        config = BpsConfig(self.settings, search_order=[])
        with self.assertLogs(logger=self.logger, level="INFO") as cm:
            pre_transform.update_quantum_graph(config, str(self.src), self.tmpdir)
        _, command = config.search("updateQuantumGraph", opt={"curvals": {"qgraphFile": str(self.src)}})
        self.assertIn("backing up", cm.output[0].lower())
        self.assertIn("completed", cm.output[1].lower())
        self.assertIn(command, cm.output[2])
        self.assertTrue(self.src.read_text(), "bar\n")
        self.assertTrue(self.backup.is_file())
        self.assertTrue(self.backup.read_text(), "foo\n")

    def testSuccessInPlace(self):
        """Test if a quantum graph was updated inplace."""
        config = BpsConfig(self.settings, search_order=[])
        with self.assertLogs(logger=self.logger, level="INFO") as cm:
            pre_transform.update_quantum_graph(config, str(self.src), self.tmpdir, inplace=True)
        _, command = config.search("updateQuantumGraph", opt={"curvals": {"qgraphFile": str(self.src)}})
        self.assertIn(command, cm.output[0])
        self.assertTrue(self.src.read_text(), "bar\n")
        self.assertFalse(self.backup.is_file())

    def testCommandMissing(self):
        """Test if error is caught when the command is missing."""
        del self.settings["updateQuantumGraph"]
        config = BpsConfig(self.settings, search_order=[])
        with self.assertRaisesRegex(KeyError, "command.*not found"):
            pre_transform.update_quantum_graph(config, str(self.src), self.tmpdir)

    def testFailure(self):
        """Test if error is caught when the command fails."""
        self.settings["updateQuantumGraph"] = "bash -c  'exit 2'"
        config = BpsConfig(self.settings, search_order=[])
        with self.assertRaises(BpsSubprocessError) as cm:
            pre_transform.update_quantum_graph(config, str(self.src), self.tmpdir)
        self.assertEqual(cm.exception.errno, errno.ENOENT)
        self.assertRegex(str(cm.exception), "non-zero exit code")


class TestReadQuantumGraph(unittest.TestCase):
    """Test read_quantum_graph method."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(dir=TESTDIR)
        self.logger = logging.getLogger("lsst.ctrl.bps")

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def testBadExtension(self):
        with self.assertRaisesRegex(ValueError, "Unrecognized extension for quantum graph file"):
            _ = pre_transform.read_quantum_graph("mygraph.badext")

    def testReadQG(self):
        filename = f"{self.tmpdir}/testQG.qg"
        self.qg = make_test_quantum_graph("test_read", save_filename=filename)
        self.assertTrue(os.path.exists(filename))

        qg = pre_transform.read_quantum_graph(filename)
        self.assertEqual(len(qg), 18)

    @unittest.mock.patch.object(QuantumGraph, "loadUri")
    @unittest.mock.patch.object(PredictedQuantumGraph, "from_old_quantum_graph")
    def testReadOldQG(self, mock_from, mock_load):
        # Instead of maintaining old format in ctrl_bps, just make sure bps
        # function calls methods to read old format and convert old format.
        # This test will fail if from_old_quantum_graph or QuantumGraph are
        # removed.  Those calls should also be removed from read_quantum_graph.
        mock_from.return_value = "quantum_graph"
        mock_load.return_value = "quantum_graph"
        filename = f"{self.tmpdir}/testQG.qgraph"
        _ = pre_transform.read_quantum_graph(filename)
        mock_load.assert_called_once()
        mock_from.assert_called_once()


class TestAcquireQuantumGraph(unittest.TestCase):
    """Test acquire_quantum_graph method."""

    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(dir=TESTDIR)
        self.logger = logging.getLogger("lsst.ctrl.bps")

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    @unittest.mock.patch("lsst.ctrl.bps.pre_transform.create_quantum_graph")
    def testCreateGraph(self, mock_create):
        qgraph_filename = f"{self.tmpdir}/created.qg"
        mock_create.return_value = qgraph_filename
        results = pre_transform.acquire_quantum_graph(BpsConfig({}), out_prefix=self.tmpdir)
        self.assertEqual(results, qgraph_filename)
        mock_create.assert_called_once()

    @unittest.mock.patch("lsst.ctrl.bps.pre_transform.update_quantum_graph")
    def testExistingGraphNoCopy(self, mock_update):
        filename = "original.qg"
        config = BpsConfig({"qgraphFile": filename, "finalJob": {"dummy_var": "dummy_val"}})

        results = pre_transform.acquire_quantum_graph(config, out_prefix=None)
        self.assertEqual(results, filename)
        mock_update.assert_called_once()

    @unittest.mock.patch("lsst.ctrl.bps.pre_transform.update_quantum_graph")
    def testExistingGraphNoCopyNoUpdate(self, mock_update):
        filename = "original.qg"
        config = BpsConfig({"qgraphFile": filename})

        results = pre_transform.acquire_quantum_graph(config, out_prefix=None)
        self.assertEqual(results, filename)
        mock_update.assert_not_called()

    @unittest.mock.patch("lsst.ctrl.bps.pre_transform.update_quantum_graph")
    def testExistingGraphCopy(self, mock_update):
        filename = Path(self.tmpdir) / "original.qg"
        with open(filename, "w") as fh:
            fh.write("test file")
        path = Path(self.tmpdir) / "run_dir"
        path.mkdir(parents=True, exist_ok=True)

        config = BpsConfig({"qgraphFile": str(filename), "finalJob": {"dummy_var": "dummy_val"}})

        results = pre_transform.acquire_quantum_graph(config, out_prefix=path)
        self.assertEqual(results, str(path / filename.name))
        self.assertTrue(Path(results).exists())
        mock_update.assert_called_once()


class TestClusterQuanta(unittest.TestCase):
    """Test cluster_quanta method.  Other tests cover functions
    cluster_quanta calls so mocking them here.
    """

    @unittest.mock.patch.object(ClusteredQuantumGraph, "validate")
    def testValidate(self, mock_validate):
        """Test that actually calls validate per config."""
        mock_validate.side_effect = RuntimeError("Fake error")
        settings = {
            "clusterAlgorithm": "lsst.ctrl.bps.quantum_clustering_funcs.single_quantum_clustering",
            "uniqProcName": "my_test",
            "validateClusteredQgraph": True,
        }
        config = BpsConfig(settings, search_order=[])
        with InMemoryRepo() as repo:
            qgraph = repo.make_quantum_graph()
        with self.assertRaisesRegex(RuntimeError, "Fake error"):
            _ = pre_transform.cluster_quanta(config, qgraph, "a_name")

    @unittest.mock.patch.object(ClusteredQuantumGraph, "validate")
    def testNoValidate(self, mock_validate):
        """Test that doesn't call validate per config."""
        mock_validate.side_effect = RuntimeError("Fake error")
        settings = {
            "clusterAlgorithm": "lsst.ctrl.bps.quantum_clustering_funcs.single_quantum_clustering",
            "uniqProcName": "my_test",
            "validateClusteredQgraph": False,
        }
        config = BpsConfig(settings, search_order=[])
        with InMemoryRepo() as repo:
            qgraph = repo.make_quantum_graph()
        _ = pre_transform.cluster_quanta(config, qgraph, "a_name")


if __name__ == "__main__":
    unittest.main()
