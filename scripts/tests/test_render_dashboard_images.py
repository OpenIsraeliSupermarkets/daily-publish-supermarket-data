"""The README pictures point at real panels and pass the data-source variables."""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ["DRY_RUN"] = "1"

import render_dashboard_images as r  # noqa: E402  pylint: disable=wrong-import-position


def test_every_picture_is_a_panel_on_the_dashboard():
    ids = r.panel_ids()
    for title, _, _ in r.IMAGES.values():
        assert title in ids


def test_no_log_panels_in_the_readme():
    panels = {
        p.get("title"): p for p in r.ag.dashboard_body()["dashboard"]["panels"]
    }
    for title, _, _ in r.IMAGES.values():
        assert panels[title]["type"] != "logs"


def test_render_url_passes_the_data_sources():
    url = r.render_url(100, 1200, 450)
    assert url.startswith("/render/d-solo/daily-publish-fetcher/")
    assert "panelId=100" in url
    assert "var-ds_loki=grafanacloud-logs" in url
    assert "var-ds_prom=grafanacloud-prom" in url
