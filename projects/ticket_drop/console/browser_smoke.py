import argparse
import os
from urllib.parse import unquote, urlsplit
from pathlib import Path
from playwright.sync_api import sync_playwright, expect

here = Path(__file__).resolve().parent
entry = here / "index.html"
parser = argparse.ArgumentParser(description="Verify the Incident Desk without a network.")
parser.add_argument("--screenshots", type=Path, help="Optional directory for browser stills.")
args = parser.parse_args()
if args.screenshots:
    args.screenshots.mkdir(parents=True, exist_ok=True)

def capture(page, name):
    if args.screenshots:
        page.screenshot(path=args.screenshots / name, animations="disabled")
with sync_playwright() as p:
    browser = p.chromium.launch(headless=True, executable_path=os.getenv("CHROMIUM_BINARY"),
                                args=["--disable-background-networking"])
    print("Chromium Headless Shell", browser.version)
    for w, h, keyboard in [(1280, 720, True), (390, 844, False)]:
        ctx = browser.new_context(offline=True, service_workers="block", viewport={"width": w, "height": h})
        page = ctx.new_page()
        external, errors, failed = [], [], []
        page.on("request", lambda r: external.append(r.url) if r.url.startswith(("http://","https://")) else None)
        page.on("pageerror", lambda e: errors.append(str(e)))
        page.on("requestfailed", lambda r: failed.append(r.url))
        page.goto(entry.as_uri())
        loc = page.locator
        advance, reset, summary = loc("#advance"), loc("#reset"), loc("#audit summary")
        expect(page).to_have_title("Midnight Drop | Incident Desk")
        expect(page.get_by_text("Illustrative · No services run")).to_be_visible()
        expect(loc("#served")).to_have_text("$95.00")
        expect(advance).to_be_enabled()
        start = page.get_by_role("link", name="Start the incident drill")
        expect(start).to_be_in_viewport()
        for link in page.locator("a[href]").all():
            href = link.get_attribute("href")
            target = urlsplit(href)
            if target.scheme or target.netloc:
                raise AssertionError(f"Offline entry point has remote link: {href}")
            if target.path and not (here / unquote(target.path)).is_file():
                raise AssertionError(f"Missing local document: {href}")
            if not target.path and target.fragment:
                expect(page.locator(f'[id="{target.fragment}"]')).to_have_count(1)
        capture(page, f"opening-{w}.png")
        if keyboard:
            page.keyboard.press("Tab")
            expect(page.get_by_role("link",name="Read the test evidence")).to_be_focused()
            page.keyboard.press("Tab")
            expect(start).to_be_focused()
            page.keyboard.press("Enter")
            expect(page.locator("#replay")).to_be_focused()
            page.keyboard.press("Tab")
        else:
            start.click()
        expect(page).to_have_url(entry.as_uri() + "#replay")
        expect(page.get_by_role("heading", name="Replay the failure")).to_be_in_viewport()
        stages = [
            ("Sink committed. ACK missing.", "3", "3", "—", "$95.00"),
            ("Same offset. Same revenue.", "4", "3", "—", "$95.00"),
            ("Correction staged, not served", "—", "—", "$65.00", "$95.00"),
            ("The dashboard catches up", "—", "—", "$65.00", "$65.00"),
            ("The dashboard catches up", "—", "—", "$65.00", "$65.00"),
        ]
        for vals in stages:
            if keyboard:
                expect(advance).to_be_focused()
                page.keyboard.press("Enter")
            else:
                advance.click()
            for id_, expected in zip(("stage-title", "committed", "offset", "staged", "served"), vals):
                expect(loc("#"+id_)).to_have_text(expected)
        expect(loc("#note")).to_contain_text("Simulated repeat clicks: 1.")
        for side in ("a","b"):
            expect(loc("#net-"+side)).to_have_text("$65.00")
        if keyboard:
            page.keyboard.press("Tab")
            expect(reset).to_be_focused()
            page.keyboard.press("Tab")
            expect(summary).to_be_focused()
            page.keyboard.press("Enter")
        else:
            summary.click()
        table = page.get_by_role("table", name="Replay outcomes by ledger")
        for name in ("Stored rows 5 3", "Distinct IDs 3 3", "Gross sales $125.00 $95.00", "Refunds $60.00 $30.00", "Applied cursor None 6"):
            expect(table.get_by_role("row", name=name, exact=True)).to_be_visible()
        assert page.evaluate("document.documentElement.scrollWidth === window.innerWidth"), "Horizontal overflow"
        table.scroll_into_view_if_needed()
        capture(page, f"reveal-{w}.png")
        if keyboard:
            page.keyboard.press("Shift+Tab")
            expect(reset).to_be_focused()
            page.keyboard.press("Enter")
        else:
            reset.click()
        expect(loc("#served")).to_have_text("$95.00")
        expect(loc("#staged")).to_have_text("—")
        expect(loc("#committed")).to_have_text("3")
        expect(table).to_be_hidden()
        proof = loc("#native-proof")
        before = proof.get_by_role("button", name="Crash before late refund ACK")
        after = proof.get_by_role("button", name="After replay and redelivery")
        expect(before).to_have_attribute("aria-pressed", "true")
        expect(proof.locator("#native-proof-metrics strong")).to_have_text(["4", "$65.00", "4", "3", "$95.00"])
        if keyboard:
            before.focus()
            page.keyboard.press("Tab")
            expect(after).to_be_focused()
            page.keyboard.press("Space")
        else:
            after.click()
        expect(before).to_have_attribute("aria-pressed", "false")
        expect(after).to_have_attribute("aria-pressed", "true")
        expect(proof.locator("#native-proof-metrics strong")).to_have_text(["6", "$65.00", "6", "4", "$65.00"])
        details = proof.locator("summary")
        if keyboard:
            page.keyboard.press("Tab")
            expect(details).to_be_focused()
            page.keyboard.press("Enter")
        else:
            details.click()
        expect(proof.locator("#native-proof-digest")).to_be_visible()
        expect(proof.locator("#native-proof-digest")).to_have_text("a1e1746e0830673111439779585be2e91743d26f6a3d2ce3d32f3d43d5f09ba5")
        expect(proof.locator("#native-proof-day")).to_have_attribute("datetime", "2026-11-23")
        proof.scroll_into_view_if_needed()
        capture(page, f"proof-{w}.png")
        assert page.evaluate("document.documentElement.scrollWidth === window.innerWidth"), "Horizontal overflow in proof"
        assert not external and not errors and not failed, (external, errors, failed)
        print(f"PASS: {w}x{h}; {'keyboard' if keyboard else 'pointer'}; no attempted remote page requests, page errors or failed assets")
        ctx.close()
    browser.close()
