import json
from datetime import datetime, timezone

import pytest
import requests
import responses

import main

NOW = datetime(2026, 12, 29, 20, 0, tzinfo=timezone.utc)


def yahoo(price=100.0, low=80.0, high=120.0, lows=(50.0, None, 90.0), highs=(130.0, None, 95.0)):
    return {
        "chart": {
            "result": [
                {
                    "meta": {
                        "regularMarketPrice": price,
                        "fiftyTwoWeekLow": low,
                        "fiftyTwoWeekHigh": high,
                    },
                    "indicators": {"quote": [{"low": list(lows), "high": list(highs)}]},
                }
            ]
        }
    }


def quote(price=1.005):
    return main.Quote(price, 1, 2, None, 3, "test")


def test_yahoo_parses_and_skips_gaps():
    q = main.parse_yahoo(yahoo())
    assert (q.price, q.low_52w, q.high_52w, q.low_5y, q.high_5y) == (100, 80, 120, 50, 130)


def test_new_high_widens_every_range():
    q = main.parse_yahoo(yahoo(price=200))
    assert q.high_52w == q.high_5y == 200


@pytest.mark.parametrize("bad", [None, "ERROR", 0, -5, float("nan"), float("inf"), True])
def test_bad_price_is_rejected(bad):
    with pytest.raises(main.DataError):
        main.parse_yahoo(yahoo(price=bad))


@pytest.mark.parametrize("payload", [{}, {"chart": {"result": None}}, {"chart": {"result": []}}])
def test_bad_shape_is_rejected(payload):
    with pytest.raises(main.DataError):
        main.parse_yahoo(payload)


def test_empty_history_is_rejected():
    with pytest.raises(main.DataError):
        main.parse_yahoo(yahoo(lows=(None,), highs=(None,)))


def test_failed_asset_never_touches_its_row():
    quotes = [quote()] * len(main.ASSETS)
    quotes[3] = None
    ranges = [u["range"] for u in main.build_updates(quotes, NOW)]
    assert "A5:F5" not in ranges
    assert "A2:F2" in ranges and "A12:F12" in ranges


def test_cells_are_numbers_and_clocks_are_local():
    updates = main.build_updates([quote(1234.567)] * len(main.ASSETS), NOW)
    assert updates[0]["values"] == [["NASDAQ", 1234.57, 1, 2, "N/A", 3]]
    clocks = {u["range"]: u["values"][0][0] for u in updates[-2:]}
    assert clocks == {"A14": "30-12-2026 01:30:00", "A15": "29-12-2026 23:00:00"}


def test_nothing_fetched_leaves_the_clock_alone():
    assert main.build_updates([None] * len(main.ASSETS), NOW) == []


@responses.activate
def test_crypto_falls_back_to_coingecko():
    responses.get(main.YAHOO_URL + "BTC-USD", status=404)
    responses.get(
        main.COINGECKO_URL + "bitcoin/market_chart", json={"prices": [[1, 10.0], [2, 30.0], [3, 20.0]]}
    )
    q = main.fetch(requests.Session(), main.ASSETS[9])
    assert (q.price, q.low_52w, q.high_52w, q.low_5y, q.source) == (20, 10, 30, None, "CoinGecko")


@responses.activate
def test_timeout_and_html_error_page_return_none():
    responses.get(main.YAHOO_URL + "%5EIXIC", body=requests.Timeout())
    assert main.fetch(requests.Session(), main.ASSETS[0]) is None
    responses.reset()
    responses.get(main.YAHOO_URL + "%5EIXIC", body="<html>blocked</html>")
    assert main.fetch(requests.Session(), main.ASSETS[0]) is None


def test_missing_config_stops_before_any_request(monkeypatch):
    monkeypatch.delenv("GCP_SA_KEY", raising=False)
    monkeypatch.setenv("SPREADSHEET_ID", "x")
    with pytest.raises(SystemExit, match="GCP_SA_KEY"):
        main.main([])


def test_broken_key_is_not_echoed(monkeypatch):
    monkeypatch.setenv("GCP_SA_KEY", "super-secret")
    monkeypatch.setenv("SPREADSHEET_ID", "x")
    with pytest.raises(SystemExit) as err:
        main.main([])
    assert "super-secret" not in str(err.value)


@pytest.mark.parametrize(("failures", "code"), [(0, 0), (5, 0), (6, 1), (11, 1)])
def test_exit_code_and_write(monkeypatch, failures, code):
    total = len(main.ASSETS)
    written = []
    monkeypatch.setenv("GCP_SA_KEY", json.dumps({"k": "v"}))
    monkeypatch.setenv("SPREADSHEET_ID", "sheet")
    monkeypatch.setattr(main, "fetch_all", lambda _: [None] * failures + [quote()] * (total - failures))
    monkeypatch.setattr(main, "write_sheet", lambda *a: written.append(a))
    assert main.main([]) == code
    assert len(written) == (0 if failures == total else 1)
