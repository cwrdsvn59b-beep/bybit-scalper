"""Heartbeat wrapper for the Bybit scalper (paper or Bybit demo mode).

Runs the unmodified bot and, without changing its logic, writes one status line
every 5 minutes: last price, stream state, block reason, position, and a tally of
why the strategy skipped entries. If the price stream dies, the lines stop, which
is exactly what the status page shows as a silent log.
"""
import collections
import logging
import runpy
import sys
import time

sys.path.insert(0, "/opt/scalper/src")

from bybit_scalper import engine as E  # noqa: E402

log = logging.getLogger("bybit_scalper")
PERIOD = 300
_state = {"last": 0.0, "updates": 0, "reasons": collections.Counter()}

_orig_on_market = E.Engine.on_market
_orig_evaluate = E.evaluate


def _evaluate(bars, cfg):
    decision = _orig_evaluate(bars, cfg)
    try:
        _state["reasons"][decision.reason] += 1
    except Exception:
        pass
    return decision


def _on_market(self, market):
    result = _orig_on_market(self, market)
    _state["updates"] += 1
    now = time.time()
    if now - _state["last"] >= PERIOD:
        try:
            top = ", ".join(f"{r} ×{n}" for r, n in _state["reasons"].most_common(3)) or "оценок не было"
            pos = "есть" if self.position.is_open() else "нет"
            log.info(
                "пульс: цена %s · обновлений рынка за период %d · связь %s · данные %s · блок %s · позиция %s · причины без входа: %s",
                market.mark,
                _state["updates"],
                "да" if market.connected else "НЕТ",
                "устарели" if market.stale else "свежие",
                getattr(self.block, "value", self.block) or "нет",
                pos,
                top,
            )
        except Exception as exc:  # the heartbeat must never break trading
            log.warning("пульс не записан: %s", exc)
        _state["last"] = now
        _state["updates"] = 0
        _state["reasons"].clear()
    return result


E.evaluate = _evaluate
E.Engine.on_market = _on_market

DATA = "/opt/scalper/data/"
MODE_FILE = DATA + "mode.json"
KEYS_FILE = DATA + "demo-keys.json"
LIVE_KEYS_FILE = DATA + "live-keys.json"
SETTINGS_FILE = DATA + "settings.json"
STATS_FILE = DATA + "demo-stats.json"
RUN_CFG = DATA + "run.yaml"
WATCHED = (MODE_FILE, KEYS_FILE, LIVE_KEYS_FILE, SETTINGS_FILE)
BASE = {"paper": "config/default.yaml", "demo": "config/demo.yaml", "live": "config/live.yaml"}
LIVE_MIN_TRADES = 20
# Per-symbol defaults; the bot re-reads tick and lot sizes from Bybit at start, these are only fallbacks.
SYMBOLS = {"BTCUSDT": {}, "ETHUSDT": {"eth_enabled": True, "tick_size": "0.01", "qty_step": "0.01", "min_qty": "0.01"}}


def db_for(base_db, symbol):
    """Each symbol keeps its own trade history: data/state.db -> data/state-eth.db."""
    if symbol == "BTCUSDT":
        return base_db
    stem, dot, ext = base_db.rpartition(".")
    return f"{stem}-{symbol[:-4].lower()}.{ext}"


def _stamp(path):
    try:
        import os
        st = os.stat(path)
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def _load(path, default):
    import json
    try:
        return json.load(open(path, encoding="utf-8"))
    except (OSError, ValueError):
        return default


def _say(level, *msg):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), level, *msg, flush=True)


def live_unlocked():
    st = _load(STATS_FILE, {})
    try:
        return int(st.get("trades", 0)) >= LIVE_MIN_TRADES and float(st.get("pnl", 0)) > 0
    except (TypeError, ValueError):
        return False


def _keys(path):
    k = _load(path, {})
    return str(k.get("apiKey", "")).strip(), str(k.get("apiSecret", "")).strip()


def _build_config(mode):
    """Base config of the mode + the owner's settings from the panel. Invalid settings are ignored."""
    import yaml
    from bybit_scalper.config import load_settings
    base = BASE[mode]
    raw = yaml.safe_load(open(base, encoding="utf-8")) or {}
    user = _load(SETTINGS_FILE, {})
    if not isinstance(user, dict) or not user:
        return base
    merged = dict(raw)
    symbol = user.get("symbol", "BTCUSDT")
    if symbol in SYMBOLS:
        merged["symbol"] = symbol
        merged.update(SYMBOLS[symbol])
        merged["state_db"] = db_for(raw["state_db"], symbol)
    allowed = set(raw) | {"direction"}
    for k, v in user.items():
        if k in allowed and k not in {"mode", "state_db", "testnet", "demo", "symbol", "category", "eth_enabled"}:
            merged[k] = v
    if mode == "paper" and "allocated_capital" in user:
        merged["offline_equity"] = user["allocated_capital"]
    with open(RUN_CFG, "w", encoding="utf-8") as f:
        yaml.safe_dump(merged, f, allow_unicode=True, sort_keys=False)
    try:
        load_settings(RUN_CFG, mode="live" if mode == "demo" else mode)
    except Exception as exc:
        _say("WARNING", "настройки из панели не приняты (", exc, ") — работаю на стандартных")
        return base
    return RUN_CFG


def _choose_mode():
    """paper, demo (Bybit demo trading) or live (Bybit mainnet, only after a profitable demo)."""
    import os
    mode = _load(MODE_FILE, {}).get("mode", "paper")
    for name in ("BYBIT_API_KEY", "BYBIT_API_SECRET", "LIVE_CONFIRM"):
        os.environ.pop(name, None)
    if mode == "live" and not live_unlocked():
        _say("WARNING", "основной счёт ещё не разблокирован (нужно", LIVE_MIN_TRADES, "+ сделок на демо в плюс) — запускаю paper")
        mode = "paper"
    if mode in ("demo", "live"):
        key, secret = _keys(LIVE_KEYS_FILE if mode == "live" else KEYS_FILE)
        if key and secret:
            os.environ["BYBIT_API_KEY"] = key
            os.environ["BYBIT_API_SECRET"] = secret
            if mode == "live":
                os.environ["LIVE_CONFIRM"] = "YES"
        else:
            _say("WARNING", "режим", mode, "выбран, но ключей нет — запускаю paper")
            mode = "paper"
    return mode, ["bybit_scalper", mode, "--config", _build_config(mode)]


def _watch_mode(start):
    """When the owner changes mode, keys or settings in the panel, stop gracefully; systemd restarts."""
    import os
    import signal
    import threading

    def loop():
        while True:
            time.sleep(15)
            if tuple(_stamp(p) for p in WATCHED) != start:
                log.info("режим, ключи или настройки изменены в панели — перезапуск бота")
                os.kill(os.getpid(), signal.SIGINT)
                return

    threading.Thread(target=loop, name="mode-watch", daemon=True).start()


NAMES = {"paper": "бумага (paper)", "demo": "демо-счёт Bybit", "live": "ОСНОВНОЙ счёт Bybit — реальные деньги"}

if __name__ == "__main__":
    start = tuple(_stamp(p) for p in WATCHED)
    mode, argv = _choose_mode()
    _say("INFO", "режим запуска:", NAMES[mode], "| конфиг:", argv[-1])
    _watch_mode(start)
    sys.argv = argv
    runpy.run_module("bybit_scalper", run_name="__main__", alter_sys=True)
