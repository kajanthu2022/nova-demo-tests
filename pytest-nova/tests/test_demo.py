import nova_pytest as nova
@nova.case("SMT-T027")
def test_addition_works():
    with nova.step("Step 1: add 2 and 2"):
        assert 2 + 2 == 4
@nova.case("SMT-T028")
def test_text_matches():
    with nova.step("Step 1: compare text"):
        assert "nova".upper() == "NOVA!", "fails on purpose, to see a failure in Nova"