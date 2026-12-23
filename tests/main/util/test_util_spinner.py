"""Collector progress labels for dlt pipeline steps."""

from omniload.util.spinner import SpinnerCollector


def test_spinner_labels_each_pipeline_step():
    collector = SpinnerCollector()
    collector._start("normalize rows")
    try:
        assert collector.current_step == "Normalizing the data"

        collector._start("load packages")
        assert collector.current_step == "Loading the data to the destination"

        collector._start("extract items")
        assert collector.current_step == "Extracting the data from the source"

        collector._start("sync state")
        assert collector.current_step == "Sync the data"

        collector.update("ignored")
    finally:
        collector._stop()
