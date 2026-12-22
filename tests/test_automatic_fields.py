from tap_tester.base_suite_tests.automatic_fields_test import MinimumSelectionTest
from tap_tester.jira_client import JiraClient, CONFIGURATION_ENVIRONMENT as CONFIG

from base import GA4Base


class GA4MinimumSelectionTest(MinimumSelectionTest, GA4Base):
    """Standard Automatic Fields Test"""

    SAC_32926_STATUS = JiraClient(CONFIG).get_status_category("SAC-32926")

    @staticmethod
    def name():
        return "tt_ga4_auto"

    def streams_to_test(self):
        # We have no test data for the in_app_purchases stream
        excluded_streams = {"conversions_report", "in_app_purchases"}
        # Update excluded_streams when this JIRA is completed
        assert self.SAC_32926_STATUS != "done", (
            "Update excluded_streams based on SAC-32926 findings")
        return self.expected_stream_names().difference(excluded_streams)
