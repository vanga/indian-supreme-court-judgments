import logging
import tempfile
import unittest
from datetime import date
from unittest.mock import MagicMock, patch

from botocore.exceptions import ClientError

from archive_manager import S3ArchiveManager
from process_metadata import SupremeCourtS3Processor
from refresh_dates import resolve_refresh_range, split_years
from sync_s3 import run_sync_s3_refresh


class RefreshTests(unittest.TestCase):
    def test_default_and_boundary(self):
        first, last = resolve_refresh_range(today=date(2026, 1, 1))
        self.assertEqual(
            list(split_years(first, last)),
            [
                (date(2025, 1, 1), date(2025, 12, 31)),
                (date(2026, 1, 1), date(2026, 1, 1)),
            ],
        )
        self.assertEqual(
            resolve_refresh_range("2025-01-01", "2026-02-01", today=date(2026, 2, 1)),
            (date(2025, 1, 1), date(2026, 2, 1)),
        )
        for start, end in [
            ("2025-01-01", ""),
            ("2026-02-01", "2025-01-01"),
            ("2025-01-01", "2027-01-01"),
            ("1950-01-01", "2026-01-01"),
            ("20250101", "2026-01-01"),
        ]:
            with self.assertRaises(ValueError):
                resolve_refresh_range(start, end, today=date(2026, 2, 1))

    def test_duplicate_and_out_of_order_year(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = S3ArchiveManager("fake", "", tmp, local_only=True)
            with manager:
                for year, name in [
                    (2026, "a.json"),
                    (2025, "b.json"),
                    (2026, "a.json"),
                ]:
                    manager.add_to_archive(year, "metadata", name, "{}")
                self.assertTrue(manager.file_exists(2025, "metadata", "b.json"))
                self.assertEqual(
                    manager.get_all_changes(),
                    {
                        "2026": {"metadata": ["a.json"]},
                        "2025": {"metadata": ["b.json"]},
                    },
                )

    def test_indexed_sources_and_read_error(self):
        with patch("process_metadata.boto3.client"):
            processor = SupremeCourtS3Processor(
                "fake", years_to_process=["2025"], indexed_only=True
            )
        processor.read_s3_json = MagicMock(
            return_value={"parts": [{"name": "metadata.tar"}, {"name": "part-x.tar"}]}
        )
        self.assertEqual(
            processor.get_all_s3_sources(),
            [
                ("metadata/tar/year=2025/metadata.tar", "2025"),
                ("metadata/tar/year=2025/part-x.tar", "2025"),
            ],
        )
        processor.s3.head_object.return_value = {"ETag": "test"}
        processor.s3.get_object.side_effect = ClientError(
            {"Error": {"Code": "404"}}, "GetObject"
        )
        with self.assertRaises(ClientError):
            processor.write_records_to_s3([{"path": "a"}], "2025")
        processor.s3.upload_file.assert_not_called()
        processor.s3.put_object.assert_not_called()

    def test_refresh_errors_fail_and_noop_repairs_metadata(self):
        fake_download = MagicMock()
        fake_archive = MagicMock()
        fake_archive.__enter__.return_value.get_all_changes.return_value = {}
        root = logging.getLogger()
        root.setLevel(logging.INFO)
        with (
            patch.dict("sys.modules", {"download": fake_download}),
            patch("archive_manager.S3ArchiveManager", return_value=fake_archive),
            patch(
                "sync_s3.process_changed_years_to_parquet", return_value=({"2025"}, 1)
            ) as processor,
            patch("sync_s3.cleanup_local_dir"),
        ):
            fake_download.run.side_effect = lambda **kwargs: logging.getLogger(
                "fake"
            ).error("task failed")
            with self.assertRaises(RuntimeError):
                run_sync_s3_refresh(
                    "fake", "", "fake", "2025-01-01", "2025-01-02", 1, 5
                )
            processor.assert_not_called()
            fake_download.run.side_effect = None
            self.assertFalse(
                run_sync_s3_refresh(
                    "fake", "", "fake", "2025-01-01", "2025-01-02", 1, 5
                )
            )
            processor.assert_called_once()

    def test_parquet_merge_retains_out_of_order_and_is_idempotent(self):
        import io
        import pandas as pd

        with patch("process_metadata.boto3.client"):
            processor = SupremeCourtS3Processor(
                "fake", years_to_process=["2025"], indexed_only=True
            )
        old = pd.DataFrame([{"path": "old", "year": "2025"}])
        state = {"data": old.to_parquet(index=False)}
        processor.s3.head_object.return_value = {"ETag": "current"}
        processor.s3.get_object.side_effect = lambda **kw: {
            "Body": io.BytesIO(state["data"])
        }

        def put(**kwargs):
            self.assertEqual(kwargs["IfMatch"], "current")
            state["data"] = kwargs["Body"].read()

        processor.s3.put_object.side_effect = put
        for _ in range(2):
            processor.write_records_to_s3([{"path": "late", "year": "2025"}], "2025")
        result = pd.read_parquet(io.BytesIO(state["data"]))
        self.assertEqual(set(result.path), {"old", "late"})
        self.assertEqual(len(result), 2)

    def test_conditional_refresh_never_opens_existing_main_tar(self):
        from archive_manager import IndexFileV2, IndexPart

        with tempfile.TemporaryDirectory() as tmp:
            manager = S3ArchiveManager(
                "fake", "", tmp, local_only=True, conditional_publication=True
            )
            manager.indexes[(2025, "metadata")] = IndexFileV2(
                year=2025,
                archive_type="metadata",
                parts=[
                    IndexPart(name="metadata.tar", files=["old.json"], file_count=1)
                ],
            )
            with patch.object(manager, "_download_main_archive_if_exists") as download:
                with manager:
                    manager.add_to_archive(2025, "metadata", "late.json", "{}")
                    self.assertNotEqual(
                        manager.archive_paths[(2025, "metadata")].name, "metadata.tar"
                    )
                download.assert_not_called()

    def test_conditional_parts_do_not_collide_across_types(self):
        from archive_manager import IndexFileV2, IndexPart
        import tarfile

        with tempfile.TemporaryDirectory() as tmp:
            manager = S3ArchiveManager(
                "fake", "", tmp, local_only=True, conditional_publication=True
            )
            paths = {}
            with manager:
                for kind in ("metadata", "english", "regional"):
                    manager.indexes[(2025, kind)] = IndexFileV2(
                        year=2025,
                        archive_type=kind,
                        parts=[
                            IndexPart(name=f"{kind}.tar", files=["old"], file_count=1)
                        ],
                    )
                    manager.add_to_archive(2025, kind, "new", kind.encode())
                    paths[kind] = manager.archive_paths[(2025, kind)]
                self.assertEqual(len(set(paths.values())), 3)
            for kind, path in paths.items():
                with tarfile.open(path) as tar:
                    self.assertEqual(tar.getnames(), ["new"])
                    self.assertEqual(tar.extractfile("new").read(), kind.encode())

    def test_failed_loose_guard_never_adds_archive_member(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = S3ArchiveManager(
                "fake", "", tmp, local_only=True, conditional_publication=True
            )
            with patch.object(manager, "_upload_individual_object", return_value=False):
                with self.assertRaises(RuntimeError):
                    manager.add_to_archive(2025, "metadata", "late.json", "{}")
            self.assertFalse(manager.archives)
            self.assertEqual(manager.get_all_changes(), {})

    def test_wrapper_aggregates_years_and_stops_on_failure(self):
        from pathlib import Path
        import subprocess
        from scripts.monthly_refresh import refresh_years

        sequence = iter(("sync_changed=true", "sync_changed=false"))

        def write_result(args, **kw):
            Path(kw["env"]["GITHUB_OUTPUT"]).write_text(next(sequence))

        with patch(
            "scripts.monthly_refresh.subprocess.run", side_effect=write_result
        ) as run:
            self.assertTrue(refresh_years(date(2025, 12, 31), date(2026, 1, 1)))
            self.assertEqual(run.call_count, 2)
        with patch(
            "scripts.monthly_refresh.subprocess.run",
            side_effect=subprocess.CalledProcessError(1, "fake"),
        ) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                refresh_years(date(2025, 12, 31), date(2026, 1, 1))
            self.assertEqual(run.call_count, 1)
