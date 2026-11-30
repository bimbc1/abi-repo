"""Review #5: unit tests for classify_batch_type, batch_type_label and direction
in process-manifest-metadata.py (3 files x 2 batch types).

No AWS access is needed. Run from the folder that contains process-manifest-metadata.py:
    python unit_test.py -v
"""
import importlib.util
import os
import sys
import types
import unittest
from unittest import mock

# ---- Fake modules and environment, so the Lambda file can be imported locally ----
fake_boto3 = types.ModuleType("boto3")
fake_boto3.client = lambda *args, **kwargs: mock.MagicMock()
sys.modules["boto3"] = fake_boto3

fake_psycopg2 = types.ModuleType("psycopg2")
fake_psycopg2.Error = type("Error", (Exception,), {})
fake_psycopg2.connect = mock.MagicMock()
sys.modules["psycopg2"] = fake_psycopg2

fake_retry_utils = types.ModuleType("retry_utils")
fake_retry_utils.handle_retry = lambda error, event: True
sys.modules["retry_utils"] = fake_retry_utils

os.environ.setdefault("METADATA_QUEUE_URL", "https://sqs.example/queue")
os.environ.setdefault("DB_SECRET_ARN", "arn:aws-us-gov:secretsmanager:us-gov-west-1:123:secret:test")
os.environ.setdefault("DB_HOST", "db.example")

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    "process_manifest_metadata", os.path.join(HERE, "process_manifest_metadata.py")
)
pmm = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pmm)

BUCKET = "partner-bucket"
BATCH_ID = "BATCH01"


class ClassifyBatchTypeTests(unittest.TestCase):
    """3 files (manifest, report, zip) x 2 batch types (Received, Disclosure)."""
    CASES = [
        # (file name,                        expected batch type)
        ("BATCH01_outbound_Manifest.txt",      "RECEIVED"),
        ("BATCH01_inbound_Manifest.txt",       "DISCLOSURE"),
        ("BATCH01_Received_Report.txt",        "RECEIVED"),
        ("BATCH01_Disclosure_Report.txt",      "DISCLOSURE"),
        ("BATCH01_Received_CCDA.zip",          "RECEIVED"),
        ("BATCH01_Disclosure_CCDA.zip",        "DISCLOSURE"),
    ]

    def test_3_files_x_2_batch_types(self):
        for filename, expected in self.CASES:
            with self.subTest(filename=filename):
                self.assertEqual(pmm.classify_batch_type(filename), expected)

    def test_file_without_type_marker_returns_none(self):
        for filename in ("BATCH01_Manifest.txt", "BATCH01_Report.txt", "BATCH01_CCDA.zip"):
            with self.subTest(filename=filename):
                self.assertIsNone(pmm.classify_batch_type(filename))


class BatchTypeLabelTests(unittest.TestCase):
    def test_labels(self):
        for batch_type, expected in (("RECEIVED", "OUTBOUND_RECEIVED"),
                                     ("DISCLOSURE", "INBOUND_DISCLOSURE")):
            with self.subTest(batch_type=batch_type):
                self.assertEqual(pmm.batch_type_label(batch_type), expected)


class DirectionTests(unittest.TestCase):
    """The "direction" sent in the patient report SQS message for each batch type
    (the Database Processor saves it into patient_details.direction)."""
    CASES = [
        # (batch type,   expected direction)
        ("RECEIVED",     "outbound"),
        ("DISCLOSURE",   "inbound"),
    ]

    def setUp(self):
        mock.patch.object(pmm, "count_report_rows", return_value=0).start()
        mock.patch.object(pmm, "extract_received_report_rows", return_value=[]).start()
        mock.patch.object(pmm, "extract_disclosure_report_rows", return_value=[]).start()
        mock.patch.object(pmm, "put_metric").start()
        self.addCleanup(mock.patch.stopall)

    def test_report_message_direction(self):
        for batch_type, expected in self.CASES:
            with self.subTest(batch_type=batch_type):
                message = pmm.build_patient_report_metadata_message(
                    BUCKET, "BATCH01_Report.txt", BATCH_ID, batch_type,
                    manifest_meta={"key": "BATCH01_Manifest.txt"},
                    report_meta={"key": "BATCH01_Report.txt", "size_bytes": 10},
                    manifest_expected_counts={"REPORT": 0},
                    partner_context={"partner_id": "p1"},
                )
                self.assertEqual(message["direction"], expected)
                self.assertEqual(message["report_type"], batch_type)


if __name__ == "__main__":
    unittest.main()
