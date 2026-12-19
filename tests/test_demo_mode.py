from decimal import Decimal

from bybit_scalper.config import load_settings
from bybit_scalper.exchange import PybitBroker
from bybit_scalper import runner


def _cfg():
    return load_settings("config/demo.yaml", mode="live")


def test_demo_config_is_separate_and_flagged():
    cfg = _cfg()
    assert cfg.demo is True and cfg.testnet is False
    assert cfg.state_db.endswith("state-demo.db")


def test_demo_public_stream_uses_mainnet_feed():
    stream = runner.PublicStream(_cfg(), None, [False])
    assert stream.url() == "wss://stream.bybit.com/v5/public/linear"


class _Session:
    api_key = "demo-key-123"

    def get_server_time(self, **_):
        return {"result": {"timeNano": "1700000000000000000"}}

    def get_instruments_info(self, **_):
        return {"result": {"list": [{"priceFilter": {"tickSize": "0.1"},
                                     "lotSizeFilter": {"qtyStep": "0.001", "minOrderQty": "0.001",
                                                       "minNotionalValue": "5", "maxOrderQty": "100",
                                                       "maxMktOrderQty": "50"}}]}}

    def get_fee_rates(self, **_):
        raise AssertionError("fee-rate endpoint is not available on demo")

    def get_api_key_information(self, **_):
        raise AssertionError("query-api endpoint is not available on demo")


def _broker():
    b = PybitBroker.__new__(PybitBroker)
    b.cfg = _cfg()
    b.session = _Session()
    b._calls = None
    return b


def test_demo_identity_does_not_call_query_api():
    ident = _broker().account_identity()
    assert ident.startswith("demo-") and len(ident) == 21


def test_demo_context_uses_configured_fees(monkeypatch):
    b = _broker()
    monkeypatch.setattr(b, "account_equity", lambda: Decimal("50000"))
    monkeypatch.setattr(b, "_assert_account_safe", lambda: None)
    instrument, fees, equity, _ = b.load_context()
    assert fees.maker == Decimal("0.00020") and fees.taker == Decimal("0.00055")
    assert equity == Decimal("50000") and instrument.qty_step == Decimal("0.001")


def test_direction_setting_validated(tmp_path):
    import yaml
    from bybit_scalper.config import load_settings
    raw = yaml.safe_load(open("config/default.yaml"))
    raw["direction"] = "long"
    p = tmp_path / "c.yaml"; p.write_text(yaml.safe_dump(raw))
    assert load_settings(p).direction == "long"
    raw["direction"] = "sideways"; p.write_text(yaml.safe_dump(raw))
    import pytest
    with pytest.raises(ValueError):
        load_settings(p)


def test_demo_skips_subaccount_equity_check():
    from bybit_scalper.config import load_settings
    from bybit_scalper.decimals import D
    from bybit_scalper.live_gate import live_blockers
    cfg = load_settings("config/demo.yaml", mode="live")
    kw = dict(margin_verified=True, margin_mode="cross", leverage=D("2"), equity=D("100000"), available=D("100000"),
              funding_ok=True, clock_skew_ms=0, position_open=False)
    assert live_blockers(cfg, **kw) == []
    cfg.demo = False
    assert any("субсчёт" in r for r in live_blockers(cfg, **kw))


def test_demo_skips_available_margin_floor():
    from bybit_scalper.config import load_settings
    from bybit_scalper.decimals import D
    from bybit_scalper.live_gate import live_blockers
    cfg = load_settings("config/demo.yaml", mode="live")
    kw = dict(margin_verified=True, margin_mode="cross", leverage=D("2"), equity=D("154662"), available=D("60000"),
              funding_ok=True, clock_skew_ms=0, position_open=False)
    assert live_blockers(cfg, **kw) == []
    cfg.demo = False
    cfg.allocated_capital = "154662"
    assert any("доступная маржа" in r for r in live_blockers(cfg, **kw))
