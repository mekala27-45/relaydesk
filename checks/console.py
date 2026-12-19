"""Drive a real local API through the console in desktop and phone viewports."""

from playwright.sync_api import expect, sync_playwright

with sync_playwright() as p:
    browser = p.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1440, "height": 1000})
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.goto("http://127.0.0.1:8000/")
    expect(page.locator("#sseStatus")).to_contain_text("live")
    page.get_by_role("button", name="Run approval race").click()
    expect(page.locator("#raceResult")).to_contain_text(
        "1 accepted · 49 conflicts · 0 errors", timeout=30000
    )
    expect(page.locator("#raceCells .won")).to_have_count(1)
    expect(page.locator("#wfBody .state-APPROVED")).to_have_count(1)
    page.get_by_role("button", name="Dispatch OK").click()
    expect(page.locator("#kpiOk")).to_have_text("1")
    page.set_viewport_size({"width": 390, "height": 844})
    page.locator("#wfTitle").fill("Refresh catalog")
    page.locator("#wfService").fill("catalog")
    page.locator("#wfKey").fill("catalog-v2")
    page.get_by_role("button", name="Create Workflow").click()
    page.get_by_role("button", name="Reject", exact=True).click()
    expect(page.locator(".state-REJECTED")).to_have_count(1)
    expect(page.locator("#kpiAudit")).to_have_text("5")
    assert page.locator("body").bounding_box()["width"] <= 390
    assert not errors, errors
    print(page.locator("#raceResult").inner_text())
    print("Desktop race, dispatch and mobile rejection passed")
    browser.close()
