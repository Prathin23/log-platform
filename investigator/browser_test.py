"""Exercise the real ingestion, evidence and export paths in the browser."""

from playwright.sync_api import sync_playwright, expect

with sync_playwright() as pw:
    browser = pw.chromium.launch(channel="chrome")
    page = browser.new_page(viewport={"width": 1280, "height": 960})
    page.goto("http://localhost:8091")
    page.get_by_role("button", name="Inject & investigate").click()
    expect(
        page.get_by_text("Database connection pool exhausted", exact=True)
    ).to_be_visible(timeout=40000)
    expect(page.get_by_text("pool_used_pct = 99", exact=True)).to_be_visible()
    page.screenshot(path="desk.png")
    page.get_by_text("Draft report", exact=True).click()
    expect(page.locator("pre")).to_contain_text("runbook/pool")
    with page.expect_download() as report:
        page.get_by_role("button", name="Export report").click()
    assert "HikariPool" in report.value.path().read_text()
    browser.close()
