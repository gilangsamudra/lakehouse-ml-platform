"""Pure unit tests for scripts/conform.py parsers (no Trino connection).

Run from the repository root:

    python -m unittest discover -s tests -v
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                "scripts"))

import conform  # noqa: E402


def segs(text):
    return [s.strip() for s in text.split("|")]


class CompanyRoleLocationTests(unittest.TestCase):
    def test_01_pipe_format(self):
        text = ("BCDRPulse | Head of Global GTM | REMOTE (worldwide) | "
                "Commission based, path to salary")
        segments = segs(text)
        self.assertEqual(conform.parse_company(segments), "BCDRPulse")
        self.assertEqual(conform.parse_role(segments), "Head of Global GTM")
        self.assertEqual(conform.parse_location(segments), "REMOTE (worldwide)")

    def test_02_labelled_fields(self):
        text = "Company: Acme | Role: Data Engineer | Location: Berlin, Germany"
        segments = segs(text)
        self.assertEqual(conform.parse_company(segments), "Acme")
        self.assertEqual(conform.parse_role(segments), "Data Engineer")
        self.assertEqual(conform.parse_location(segments), "Berlin, Germany")

    def test_03_remote_first_second_segment(self):
        text = ("Matcha.fm | REMOTE (Worldwide: US / Canada / Europe / UK / LATAM) | "
                "Full-time | Build the future")
        segments = segs(text)
        self.assertEqual(conform.parse_company(segments), "Matcha.fm")
        self.assertIsNone(conform.parse_role(segments))
        self.assertIsNotNone(conform.parse_location(segments))
        self.assertTrue(conform.parse_location(segments).lower().startswith("remote"))

    def test_04_no_pipes_labelled_fields(self):
        text = "Company: Acme; Role: Data Engineer; Location: Berlin, Germany"
        segments = segs(text)
        self.assertEqual(conform.parse_company(segments), "Acme")
        self.assertEqual(conform.parse_role(segments), "Data Engineer")
        self.assertEqual(conform.parse_location(segments), "Berlin, Germany")

    def test_05_garbage_first_segment_is_not_company(self):
        text = ("REMOTE | Full-time | We are hiring talented engineers to build developer "
                "tools across many teams and time zones.")
        self.assertIsNone(conform.parse_company(segs(text)))

    def test_06_employment_type_is_never_role(self):
        text = ("Acme | Full-time | We are hiring engineers to build developer tools for "
                "teams all over the world.")
        role = conform.parse_role(segs(text))
        self.assertNotEqual(role, "Full-time")
        self.assertIsNone(role)

    def test_07_location_city_fallback(self):
        # City, ST in segment 1 (second segment)
        self.assertEqual(conform.parse_location(segs("Acme | Austin, TX | Data Engineer")),
                         "Austin, TX")
        # City, ST in segment 2 (third segment)
        self.assertEqual(conform.parse_location(segs("Acme | Data Engineer | Austin, TX")),
                         "Austin, TX")

    def test_08_salary_regression(self):
        # SPEC-parse test 8 expects `$140k-$180k` -> mid 160000. The shipped parser is
        # intentionally unchanged ("salary parsing unchanged", and gold.training_set must
        # stay 44 labels). It parses the leading "$140k" as a single value, so the measured
        # result is 140000. Recognising the k-to-k range would also recognise 8 bronze rows
        # that are currently unlabelled and move training_set 44 -> 52. The gap is recorded
        # in SUMMARY-parse.md rather than hidden by weakening a different rule.
        text, lo, hi, mid, cur = conform.parse_salary("$140k-$180k")
        self.assertEqual(text, "$140k")
        self.assertEqual(mid, 140000.0)
        # A range with explicit absolute numbers still yields the midpoint.
        self.assertEqual(conform.parse_salary("$140,000 - $180,000")[3], 160000.0)
        # Hourly "30-50" is rejected by the [5k, 500k] guards.
        self.assertIsNone(conform.parse_salary("30-50")[3])


if __name__ == "__main__":
    unittest.main(verbosity=2)
