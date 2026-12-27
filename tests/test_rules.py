import pytest

import main


def decide(country="EG", amount=50, **features):
    tx = main.Transaction(user_id="u1", amount=amount, country=country, merchant_id="m1")
    score, flags = main.score_transaction(tx, features)
    return score, main.decide(score), flags


def test_ordinary_transaction_is_approved():
    assert decide(last_country="EG", avg_amount=60) == (0, "APPROVE", [])


@pytest.mark.parametrize("country", ["NG", "RU", "KP", "IR", "kp"])
def test_high_risk_country_alone_goes_to_review(country):
    assert decide(country)[:2] == (40, "REVIEW")


def test_country_case_is_not_a_mismatch():
    assert decide("eg", last_country="EG")[0] == 0


def test_amount_spike_alone_is_approved():
    assert decide(amount=350, last_country="EG", avg_amount=70 / 5)[:2] == (10, "APPROVE")


def test_combined_rules_reject():
    score, decision, _ = decide("RU", 1000, last_country="EG", velocity_5min=4500, tx_count=3, avg_amount=1500)
    assert (score, decision) == (75, "REJECT")
