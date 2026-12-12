"""Live dashboard regression test. Run after smoke.py and before load.js."""

from playwright.sync_api import sync_playwright, expect

with sync_playwright() as pw:
    browser = pw.chromium.launch(channel="chrome")
    page = browser.new_page(viewport={"width": 1280, "height": 880})
    page.goto("http://localhost:8090")
    page.get_by_label("Simulation").select_option("SHORT")
    page.get_by_role("button", name="Send payment").click()
    expect(page.get_by_text("MISMATCH", exact=True).first).to_be_visible(timeout=30000)
    page.screenshot(path="desk.png")
    page.get_by_role("button", name="Exceptions").click()
    page.get_by_text("Correct report").first.click()
    expect(page.get_by_text("No exceptions to review.")).to_be_visible(timeout=15000)
    page.get_by_text("Transactions", exact=True).click()
    page.get_by_text("Refund ↗").first.click()
    page.get_by_role("button", name="Issue refund").click()
    expect(page.locator("tbody tr").first).to_contain_text("Refund ·", timeout=10000)
    page.locator("tbody tr").first.get_by_role("button").first.click()
    expect(page.get_by_role("dialog")).to_contain_text("merchant")
    browser.close()
