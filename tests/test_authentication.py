import os

import pytest
from playwright.sync_api import Page, expect

import nova_pytest as nova                                    # [Nova]
from utils.evidence import screenshot

BASE_URL = os.environ.get("DEMO_BASE_URL", "").rstrip("/")


@pytest.fixture
def credentials():
    user, password = os.environ.get("DEMO_USERNAME"), os.environ.get("DEMO_PASSWORD")
    if not (BASE_URL and user and password):
        pytest.fail("Set DEMO_BASE_URL, DEMO_USERNAME and DEMO_PASSWORD")
    return user, password


@nova.case("PROJ-T001")          # [Nova] placeholder: the real case code; the case needs these 4 steps in this order
def test_valid_user_sees_product_catalogue(page: Page, request, credentials):
    user, password = credentials

    with nova.step("Open the login page", index=0):           # [Nova] index 0 = Nova step 1
        page.goto(f"{BASE_URL}/login")
        expect(page.get_by_role("button", name="Login")).to_be_visible()
        screenshot(page, request, "step1-login-page")

    with nova.step("Enter a valid username", index=1):        # [Nova]
        field = page.get_by_label("Username")
        field.fill(user)
        expect(field).to_have_value(user)

    with nova.step("Enter a valid password", index=2):        # [Nova]
        field = page.get_by_label("Password")
        field.fill(password)
        expect(field).not_to_be_empty()   # never put the password in an assertion: errors are sent to Nova

    with nova.step("Click Login and verify the product catalogue", index=3):   # [Nova]
        page.get_by_role("button", name="Login").click()
        expect(page.get_by_test_id("product-catalogue")).to_be_visible(timeout=10_000)
        screenshot(page, request, "step4-catalogue")
