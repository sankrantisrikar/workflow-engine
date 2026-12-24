"""Walk through the page like a visitor: the live demo and the published replay."""
import threading
import time
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

import pytest
from playwright.sync_api import expect, sync_playwright

from scripts.running import READY, ROOT, running_demo

STEPS = 7
SIZES = [(1366, 768), (390, 844)]
WAIT = 40_000  # Milliseconds. A small CI machine is slow, and leases take real time.


class QuietHandler(SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def browser():
    with sync_playwright() as p:
        browser = p.chromium.launch()
        yield browser
        browser.close()


@pytest.fixture(scope="module")
def live():
    with running_demo() as link:
        yield link


@pytest.fixture(scope="module")
def replay():
    """Serve docs/ below a folder name, as GitHub Pages does."""
    handler = partial(QuietHandler, directory=str(ROOT))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)  # Listening from here on.
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/docs/demo/"
    server.shutdown()


@pytest.fixture
def open_page(browser):
    contexts = []

    def open_it(link, size=SIZES[0], delay=0.0, **options):
        context = browser.new_context(viewport={"width": size[0], "height": size[1]}, **options)
        contexts.append((context, []))
        page, problems = context.new_page(), contexts[-1][1]
        page.on("pageerror", lambda e: problems.append(str(e)))
        page.on("console", lambda m: problems.append(m.text) if m.type == "error" else None)
        page.on("response", lambda r: problems.append(f"{r.status} {r.url}") if r.status >= 400 else None)
        if delay:
            page.route("**/*", lambda route: (time.sleep(delay), route.continue_()))
        page.goto(link)
        page.wait_for_selector(READY)
        return page

    yield open_it
    for context, problems in contexts:
        context.close()
        assert problems == []


def fits(page):
    return page.evaluate("document.documentElement.scrollWidth <= document.documentElement.clientWidth")


def walk(page):
    """Go through all steps and check what each one claims."""
    for step in range(1, STEPS + 1):
        expect(page.locator("#step-count")).to_have_text(f"Step {step} of {STEPS}", timeout=WAIT)
        expect(page.locator("#next")).to_be_enabled(timeout=WAIT)
        assert fits(page), f"step {step} scrolls sideways"
        if step == 4:
            expect(page.locator("#bank-text")).to_contain_text("2 payment requests, 1 payment.")
        if step == 5:
            expect(page.locator("#refusals")).to_contain_text("wanted to report a result for charge_card")
        if step == 6:
            expect(page.locator("#graph-title")).to_contain_text("workflow version 1")
            expect(page.locator("#history li").first).to_contain_text("Order done")
        if step < STEPS:
            page.locator("#next").click()
    expect(page.locator("#facts")).to_contain_text("simulated runs")


@pytest.mark.parametrize("size", SIZES)
def test_live_guide(open_page, live, size):
    page = open_page(live, size, reduced_motion="reduce")
    assert page.evaluate("scrollY") == 0
    walk(page)


def test_live_guide_with_slow_requests(open_page, live):
    walk(open_page(live, delay=0.3, reduced_motion="reduce"))


def test_a_line_of_the_history_shows_the_graph_at_that_moment(open_page, live):
    page = open_page(live)
    page.get_by_role("button", name="Start an order", exact=True).last.click()
    expect(page.locator("#history li").first).to_contain_text("Order done", timeout=WAIT)
    assert page.locator(".node.done").count() == 6
    first = page.locator("#history button").last
    first.focus()
    page.keyboard.press("Enter")
    expect(page.locator("#moment")).to_contain_text("after event 1,")
    assert page.locator(".node.done").count() == 0
    expect(page.locator("#history button").last).to_be_focused()
    page.get_by_role("button", name="Back to the newest").click()
    assert page.locator(".node.done").count() == 6


def test_version_2_and_cancel(open_page, live):
    page = open_page(live)
    page.get_by_role("button", name="Start an order with version 2").click()
    expect(page.locator("#graph")).to_contain_text("add_points", timeout=WAIT)
    page.get_by_role("button", name="Cancel this order").click()
    expect(page.locator("#history li").first).to_contain_text("cancelled", timeout=WAIT)


def test_kill_and_start_by_hand(open_page, live):
    page = open_page(live)
    page.get_by_role("button", name="Kill the server").click()
    expect(page.locator("#processes")).to_contain_text("killed (SIGKILL)", timeout=WAIT)
    expect(page.get_by_role("button", name="Start an order", exact=True).last).to_be_disabled()
    page.get_by_role("button", name="Start the server").click()
    expect(page.locator("#processes")).to_contain_text("gives out tasks", timeout=WAIT)


def test_other_sites_cannot_press_the_buttons(browser, live):
    context = browser.new_context()
    answer = context.request.post(live + "act/kill-server",
                                  headers={"Origin": "http://evil.example", "Sec-Fetch-Site": "cross-site"})
    assert answer.status == 403
    context.close()


@pytest.mark.parametrize("size", SIZES)
def test_replay(open_page, replay, size):
    page = open_page(replay, size, reduced_motion="reduce")
    notice = page.locator("#replay-notice")
    expect(notice).to_contain_text("Recorded on")
    assert notice.bounding_box()["y"] == 0 and page.evaluate("scrollY") == 0
    walk(page)
    for button in page.locator("[data-act]").all():
        expect(button).to_be_disabled()
    page.mouse.wheel(0, 3000)
    expect(notice).to_be_in_viewport()


def test_replay_with_slow_requests(open_page, replay):
    walk(open_page(replay, delay=0.3))
