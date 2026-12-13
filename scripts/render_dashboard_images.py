"""Save a few panels of the Grafana dashboard as PNG pictures for the README.

The README can't show a live Grafana page, so .github/workflows/dashboard_images.yml
runs this every hour and pushes the pictures to the dashboard-images branch.
Only charts are saved, never log panels, because the README is public.

Needs GRAFANA_URL and GRAFANA_API_TOKEN (the same secrets as apply_grafana.py).
With DRY_RUN=1 it prints the render addresses and saves nothing.

Usage: python3 scripts/render_dashboard_images.py <output folder>
"""

import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import apply_grafana as ag  # noqa: E402  pylint: disable=wrong-import-position

# picture file -> (panel title on the dashboard, width, height)
IMAGES = {
    "current-job.png": ("Current job", 1200, 450),
    "healthy.png": ("Healthy (1) or not (0)", 600, 300),
    "last-success.png": ("Hours since each operation last ended well", 600, 300),
    "failed.png": ("Failed operations", 600, 300),
}

# The dashboard picks its data sources with variables; the renderer shows
# "No data" unless they are passed.
VARIABLES = {
    "var-ds_loki": "grafanacloud-logs",
    "var-ds_prom": "grafanacloud-prom",
}


def panel_ids():
    """Panel title -> id, from the dashboard that apply_grafana.py pushes."""
    ids = {}
    for panel in ag.dashboard_body()["dashboard"]["panels"]:
        ids[panel.get("title")] = panel["id"]
    missing = [title for title, _, _ in IMAGES.values() if title not in ids]
    if missing:
        sys.exit(f"render_dashboard_images: no panel titled {missing}")
    return ids


def render_url(panel_id, width, height):
    """The Grafana render address for one panel over the last 24 hours."""
    query = {
        "panelId": panel_id,
        "width": width,
        "height": height,
        "from": "now-24h",
        "to": "now",
        "theme": "light",
        "tz": "Asia/Jerusalem",
        **VARIABLES,
    }
    return (
        f"/render/d-solo/{ag.m.DASHBOARD_UID}/x?" + urllib.parse.urlencode(query)
    )


def fetch_png(path):
    """GET one rendered panel; stop with a clear message if it isn't a PNG."""
    request = urllib.request.Request(ag.env("GRAFANA_URL").rstrip("/") + path)
    request.add_header("Authorization", f"Bearer {ag.env('GRAFANA_API_TOKEN')}")
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            data = response.read()
    except urllib.error.HTTPError as error:
        sys.exit(f"render_dashboard_images: {path} -> {error.code}")
    if not data.startswith(b"\x89PNG"):
        sys.exit(f"render_dashboard_images: {path} did not return a PNG")
    return data


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    out = Path(sys.argv[1])
    ids = panel_ids()
    for name, (title, width, height) in IMAGES.items():
        path = render_url(ids[title], width, height)
        if ag.DRY_RUN:
            print(f"DRY_RUN {name}: {path}")
            continue
        out.mkdir(parents=True, exist_ok=True)
        (out / name).write_bytes(fetch_png(path))
        print(f"saved {name}")


if __name__ == "__main__":
    main()
