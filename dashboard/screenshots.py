"""Take the dashboard screenshots for runs/dashboard/ (Task C "done when").

Start the app first (dashboard/run.sh), then:
  python dashboard/screenshots.py --search OTRK --timeline OTRK
Needs: pip install playwright && python -m playwright install chromium
"""
import argparse
import os
import time

from playwright.sync_api import sync_playwright

HERE = os.path.dirname(os.path.abspath(__file__))


def wait_idle(page, extra=1.5):
    """Wait until Streamlit has finished running the script (no 'Running...' status widget)."""
    page.wait_for_selector("[data-testid='stApp']", timeout=60000)
    for _ in range(120):
        if not page.query_selector("[data-testid='stStatusWidget']"):
            break
        time.sleep(0.5)
    time.sleep(extra)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8501")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(HERE), "runs", "dashboard"))
    ap.add_argument("--search", default="OTRK", help="text typed into the Search page")
    ap.add_argument("--timeline", default="", help="ticker to open on the timeline page (default: search result)")
    ap.add_argument("--sells-only", action="store_true", help="on the Search page, show sales only (e.g. Peizer's Ontrak sales)")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    with sync_playwright() as p:
        b = p.chromium.launch()
        page = b.new_page(viewport={"width": 1500, "height": 1700}, device_scale_factor=1)

        def shot(name):
            path = os.path.join(a.out, name)
            page.screenshot(path=path, full_page=True)
            print("saved", path)

        page.goto(a.url)
        wait_idle(page, 3)
        shot("1_overview.png")

        page.goto(f"{a.url}/search")
        wait_idle(page)
        page.get_by_label("Ticker, company or insider name").fill(a.search)
        page.keyboard.press("Enter")
        wait_idle(page, 3)
        if a.sells_only:
            chip = page.get_by_role("button", name="Remove Buys (P)")
            if not chip.count():
                chip = page.locator("[data-baseweb='tag']", has_text="Buys (P)").locator("span[role='presentation']")
            if chip.count():
                chip.first.click()
                wait_idle(page, 3)
        # select the first trade row so the score breakdown shows
        canvas = page.query_selector("[data-testid='stDataFrame']")
        if canvas:
            box = canvas.bounding_box()
            page.mouse.click(box["x"] + 12, box["y"] + 52)   # row-selection checkbox of row 1
            wait_idle(page, 3)
        shot("2_search.png")

        page.goto(f"{a.url}/top")
        wait_idle(page, 3)
        shot("3_top_alerts.png")

        page.goto(f"{a.url}/search")
        wait_idle(page)
        page.get_by_label("Ticker, company or insider name").fill(a.timeline or a.search)
        page.keyboard.press("Enter")
        wait_idle(page, 2)
        link = page.get_by_text("Open this company's timeline")
        if link.count():
            link.first.click()
            wait_idle(page, 4)
        else:
            page.goto(f"{a.url}/timeline")
            wait_idle(page, 4)
        shot("4_company_timeline.png")

        page.goto(f"{a.url}/placebo")
        wait_idle(page, 3)
        shot("5_timing_test.png")
        b.close()


if __name__ == "__main__":
    main()
