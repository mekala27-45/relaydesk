"""Drive a real local API through the console in desktop and phone viewports."""

from pathlib import Path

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
    report = Path(__file__).resolve().parents[1] / "docs" / "recovery.html"
    page.goto(report.as_uri())
    expect(page.locator("#passed")).to_have_text("40")
    expect(page.locator("#duplicates")).to_have_text("10")
    expect(page.locator("#pending")).to_have_text("0")
    for width in [360, 1180]:
        page.set_viewport_size({"width": width, "height": 940})
        for target in range(1, 11):
            page.select_option("#event", str(target))
            for stage in ("claimed", "uncommitted", "received", "acknowledged"):
                page.locator(f'#stages button[value="{stage}"]').click()
                receipts = target if stage in ("received", "acknowledged") else target - 1
                ack = target if stage == "acknowledged" else target - 1
                expect(page.locator("#receipts")).to_have_text(f"{receipts} / 10")
                expect(page.locator("#acks")).to_have_text(f"{ack} / 10")
                expect(page.locator("#received .focus")).to_have_text(str(target))
                page.locator("#after").click()
                expect(page.locator("#receipts")).to_have_text("10 / 10")
                expect(page.locator("#acks")).to_have_text("10 / 10")
                expect(page.locator("#received .new")).to_have_count(10 - receipts)
                expect(page.locator("#acknowledged .new")).to_have_count(10 - ack)
                assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
        page.locator("#before").click()
        expect(page.locator("#before")).to_have_attribute("aria-pressed", "true")
        print(f"Offline recovery report passed all 40 cases at {width}px")
    assert not errors, errors
    browser.close()
