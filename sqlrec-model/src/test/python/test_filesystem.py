"""Regression tests for local and fsspec-backed model artifacts."""

import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from common import filesystem


class FilesystemTest(unittest.TestCase):
    def setUp(self):
        self.base = f"memory://{uuid.uuid4().hex}/model"
        self.fs, _ = filesystem.url_to_fs(self.base)
        self.addCleanup(self._remove_remote_files)

    def _remove_remote_files(self):
        if self.fs.exists(self.base):
            self.fs.rm(self.base, recursive=True)

    def test_remote_parquet_glob_and_nested_download(self):
        files = {}
        for name, value in (("first.parquet", 1.0), ("nested/second.parquet", 2.0)):
            path = f"{self.base}/{name}"
            with self.fs.open(path, "wb") as stream:
                pq.write_table(pa.table({"feature": [value]}), stream)
            files[name] = filesystem.read_binary(path)
        filesystem.write_text(f"{self.base}/notes.txt", "ignore me")

        expected = [{"feature": 1.0}, {"feature": 2.0}]
        inputs = (
            self.base,
            f"{self.base}/**/*.parquet",
            [f"{self.base}/{name}" for name in files],
            ",".join(f"{self.base}/{name}" for name in files),
        )
        for paths in inputs:
            with self.subTest(paths=paths):
                rows = filesystem.read_parquet_table(paths).to_pylist()
                self.assertEqual(sorted(rows, key=lambda row: row["feature"]), expected)

        with tempfile.TemporaryDirectory() as local_dir:
            filesystem.download_dir(self.base, local_dir)
            for name, contents in files.items():
                self.assertEqual((Path(local_dir) / name).read_bytes(), contents)
            self.assertEqual((Path(local_dir) / "notes.txt").read_text(), "ignore me")

    def test_missing_parquet_data_reports_the_path(self):
        with self.assertRaisesRegex(ValueError, "No training data paths"):
            filesystem.read_parquet_table([])
        with self.assertRaisesRegex(FileNotFoundError, "missing"):
            filesystem.read_parquet_table(f"{self.base}/missing/*.parquet")

    def test_parquet_projection_reports_incompatible_required_columns(self):
        first = f"{self.base}/first.parquet"
        second = f"{self.base}/second.parquet"
        columns = ["score", "label"]
        good = pa.table({"score": [0.25], "label": [1]})
        with self.fs.open(first, "wb") as stream:
            pq.write_table(good, stream)

        for table, error in (
            (good.drop(["score"]), r"second\.parquet.*missing required columns: \['score'\]"),
            (good.drop(["label"]), r"second\.parquet.*missing required columns: \['label'\]"),
            (pa.table({"score": ["wrong type"], "label": [1]}),
             r"second\.parquet.*incompatible column 'score'.*double.*string"),
        ):
            with self.subTest(error=error):
                with self.fs.open(second, "wb") as stream:
                    pq.write_table(table, stream)
                with self.assertRaisesRegex(ValueError, error):
                    filesystem.read_parquet_table([first, second], columns=columns)

    def test_writes_text_and_binary_to_new_parent_directories(self):
        with tempfile.TemporaryDirectory() as local_dir:
            text_path = str(Path(local_dir) / "text" / "notes.txt")
            binary_path = str(Path(local_dir) / "binary" / "model.bin")

            filesystem.write_text(text_path, "模型")
            filesystem.write_binary(binary_path, b"\x00\xff")

            self.assertEqual(filesystem.read_text(text_path), "模型")
            self.assertEqual(filesystem.read_binary(binary_path), b"\x00\xff")

    def test_copy_file_between_local_and_remote_storage(self):
        contents = b"\x00model\xff" * 1024
        with tempfile.TemporaryDirectory() as local_dir:
            source = Path(local_dir) / "source.bin"
            destination = Path(local_dir) / "nested/destination.bin"
            source.write_bytes(contents)
            remote = f"{self.base}/nested/model.bin"

            filesystem.copy_file(str(source), remote)
            self.assertEqual(filesystem.read_binary(remote), contents)
            filesystem.copy_file(remote, str(destination))
            self.assertEqual(destination.read_bytes(), contents)

    def test_temporary_file_can_be_reopened_and_is_removed_after_use(self):
        with filesystem.temporary_file(".ubj") as path:
            temporary = Path(path)
            self.assertTrue(temporary.is_file())
            self.assertEqual(temporary.suffix, ".ubj")
            temporary.write_bytes(b"model")
            self.assertEqual(temporary.read_bytes(), b"model")
        self.assertFalse(temporary.exists())

    def test_temporary_file_is_removed_when_the_operation_fails(self):
        failure = RuntimeError("model loading failed")
        with self.assertRaises(RuntimeError) as raised:
            with filesystem.temporary_file(".cbm") as path:
                raise failure
        self.assertIs(raised.exception, failure)
        self.assertFalse(Path(path).exists())

    def test_download_rejects_files_outside_remote_directory(self):
        class RemoteFS:
            @staticmethod
            def _strip_protocol(path):
                return path.removeprefix("memory://bucket")

            @staticmethod
            def find(path):
                return ["/other/file"]

            @staticmethod
            def isfile(path):
                return True

        with (
            tempfile.TemporaryDirectory() as local_dir,
            patch.object(filesystem, "url_to_fs",
                         return_value=(RemoteFS(), "memory://bucket/model")),
        ):
            with self.assertRaisesRegex(ValueError, "outside model directory"):
                filesystem.download_dir("memory://bucket/model", local_dir)

    def test_url_resolution_does_not_reuse_other_remote(self):
        first, second = object(), object()
        with patch.object(filesystem.fsspec.core, "url_to_fs",
                          side_effect=[(first, ""), (second, "")]) as resolve:
            self.assertIs(filesystem.url_to_fs("custom://first/file")[0], first)
            self.assertIs(filesystem.url_to_fs("custom://second/file")[0], second)
            self.assertEqual(resolve.call_count, 2)

    def test_glob_keeps_remote_host_and_port(self):
        class RemoteFS:
            @staticmethod
            def _strip_protocol(path):
                return path.removeprefix("hdfs://host:8020")

            @staticmethod
            def glob(pattern, **kwargs):
                return ["/data/model.parquet"]

        with patch.object(filesystem, "url_to_fs",
                          return_value=(RemoteFS(), "hdfs://host:8020/data/*.parquet")):
            self.assertEqual(
                filesystem._patched_glob("hdfs://host:8020/data/*.parquet"),
                ["hdfs://host:8020/data/model.parquet"],
            )

    def test_directory_glob_normalizes_arrow_pattern_and_excludes_files(self):
        class ArrowFS:
            @staticmethod
            def _strip_protocol(path):
                return path.removeprefix("hdfs://host:8020")

            @staticmethod
            def glob(pattern, **kwargs):
                # Reproduce Arrow/HDFS: a directory glob ending in / is empty.
                if pattern.endswith("/"):
                    return []
                return ["/model/model.ckpt-1000", "/model/model.ckpt-2000", "/model/model.ckpt-notes"]

            @staticmethod
            def isdir(path):
                return not path.endswith("notes")

        pattern = "hdfs://host:8020/model/model.ckpt-*/"
        with patch.object(filesystem, "url_to_fs", return_value=(ArrowFS(), pattern)):
            self.assertEqual(filesystem._patched_glob(pattern), [
                "hdfs://host:8020/model/model.ckpt-1000",
                "hdfs://host:8020/model/model.ckpt-2000",
            ])

    def test_directory_glob_handles_backend_stripping_trailing_slash(self):
        class JuiceFS:
            @staticmethod
            def _strip_protocol(path):
                return path.removeprefix("jfs://myjfs").rstrip("/")

            @staticmethod
            def glob(pattern, **kwargs):
                return ["/user/model/model.ckpt-1000", "/user/model/model.ckpt-notes"]

            @staticmethod
            def isdir(path):
                return not path.endswith("notes")

        pattern = "jfs://myjfs/user/model/model.ckpt-*/"
        with patch.object(filesystem, "url_to_fs", return_value=(JuiceFS(), pattern)):
            self.assertEqual(filesystem._patched_glob(pattern), [
                "jfs://myjfs/user/model/model.ckpt-1000",
            ])

    def test_source_is_closed_if_destination_cannot_be_opened(self):
        with tempfile.TemporaryDirectory() as local_dir:
            source = Path(local_dir) / "source"
            source.write_bytes(b"model")
            opened = []
            original_open = filesystem._original_open

            def track_open(path, mode):
                if path == local_dir:
                    raise PermissionError("destination cannot be opened")
                stream = original_open(path, mode)
                opened.append(stream)
                return stream

            with patch.object(filesystem, "_original_open", side_effect=track_open):
                with self.assertRaises(PermissionError):
                    filesystem.copy_file(str(source), local_dir)
            self.assertEqual(len(opened), 1)
            self.assertTrue(opened[0].closed)


if __name__ == "__main__":
    unittest.main()
