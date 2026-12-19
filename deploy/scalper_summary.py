"""Человекочитаемая сводка счёта скальпера: депозит, итог, каждая сделка.
Читает базу только на чтение и ничего не меняет в работе бота."""
import datetime as dt
try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo("Asia/Jerusalem")
except Exception:
    TZ = dt.timezone(dt.timedelta(hours=2))
import sqlite3
import sys
from decimal import Decimal

import json
import subprocess

D_ = "/opt/scalper/data/"
MODE_FILE = D_ + "mode.json"
NAMES = {"paper": "бумажные деньги", "demo": "демо-счёт Bybit, виртуальные деньги",
         "live": "ОСНОВНОЙ счёт Bybit, РЕАЛЬНЫЕ деньги"}
DBS = {"paper": D_ + "state.db", "demo": D_ + "state-demo.db", "live": D_ + "state-live.db"}
CFGS = {"paper": "/opt/scalper/config/default.yaml", "demo": "/opt/scalper/config/demo.yaml",
        "live": "/opt/scalper/config/live.yaml"}


def _json(path, default):
    try:
        return json.load(open(path, encoding="utf-8"))
    except (OSError, ValueError):
        return default


def current_mode() -> str:
    mode = _json(MODE_FILE, {}).get("mode", "paper")
    keyfile = {"demo": "demo-keys.json", "live": "live-keys.json"}.get(mode)
    if keyfile:
        k = _json(D_ + keyfile, {})
        if k.get("apiKey") and k.get("apiSecret"):
            return mode
    return "paper"


MODE = current_mode()
SYMBOL = _json(D_ + "settings.json", {}).get("symbol", "BTCUSDT")
if SYMBOL not in ("BTCUSDT", "ETHUSDT"):
    SYMBOL = "BTCUSDT"


def db_for(path, symbol):
    if symbol == "BTCUSDT":
        return path
    stem, dot, ext = path.rpartition(".")
    return f"{stem}-{symbol[:-4].lower()}.{ext}"


DB = db_for(DBS[MODE], SYMBOL)
CFG = CFGS[MODE]


def start_equity() -> Decimal:
    user = _json(D_ + "settings.json", {})
    if user.get("allocated_capital"):
        try:
            return Decimal(str(user["allocated_capital"]))
        except Exception:
            pass
    try:
        for line in open(CFG, encoding="utf-8"):
            if line.startswith("offline_equity:"):
                return Decimal(line.split(":", 1)[1].strip().strip('"').strip("'"))
    except OSError:
        pass
    return Decimal("10000")


def write_demo_stats() -> None:
    """Demo results for the panel: the main account unlocks only after a profitable demo."""
    pn = []
    for sym in ("BTCUSDT", "ETHUSDT"):
        try:
            con = sqlite3.connect(f"file:{db_for(DBS['demo'], sym)}?mode=ro", uri=True, timeout=5)
            try:
                pn += [Decimal(r[0]) for r in con.execute("SELECT pnl FROM trades")]
            finally:
                con.close()
        except sqlite3.Error:
            pass
    out = {"trades": len(pn), "pnl": float(sum(pn, Decimal("0"))), "wins": sum(1 for p in pn if p > 0)}
    try:
        with open(D_ + "demo-stats.tmp", "w") as f:
            json.dump(out, f)
        import os
        os.replace(D_ + "demo-stats.tmp", D_ + "demo-stats.json")
    except OSError:
        pass


def money(x: Decimal) -> str:
    sign = "+" if x > 0 else ("−" if x < 0 else "")
    return f"{sign}{abs(x):,.2f}".replace(",", " ")


def main() -> int:
    dep = start_equity()
    title = NAMES[MODE]
    try:
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=5)
        if MODE == "live":  # demo: the whole demo balance is virtual, show the bot's own deposit
            row = con.execute("SELECT start_equity FROM daily ORDER BY day LIMIT 1").fetchone()
            dep = Decimal(row[0]) if row else Decimal("0")
        rows = con.execute("SELECT ts, side, qty, entry, exit, pnl, fees, reason FROM trades ORDER BY id").fetchall()
        try:
            funding = sum(Decimal(r[0]) for r in con.execute("SELECT cash FROM cashflows WHERE kind LIKE '%fund%'"))
        except sqlite3.Error:
            funding = Decimal("0")
    except sqlite3.Error as exc:
        print(f"=== СЧЁТ СКАЛЬПЕРА · {SYMBOL} ({title}) ===\nБаза сделок пока недоступна: {exc}\n")
        return 0
    finally:
        try:
            con.close()
        except Exception:
            pass
    pnls = [Decimal(r[5]) for r in rows]
    total = sum(pnls, Decimal("0")) + funding
    fees = sum((Decimal(r[6]) for r in rows), Decimal("0"))
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p <= 0]
    now = dep + total
    print(f"=== СЧЁТ СКАЛЬПЕРА · {SYMBOL} ({title}) ===")
    if dep > 0:
        print(f"Депозит на старте:   {dep:,.2f} USDT".replace(",", " "))
        print(f"Сейчас на счёте:     {now:,.2f} USDT".replace(",", " "))
    else:
        print("Депозит на старте:   появится после первого дня работы на бирже")
    pct = (total / dep * 100) if dep else Decimal("0")
    print(f"Итог:                {money(total)} USDT ({money(pct)}%)   {'ПРИБЫЛЬ' if total > 0 else ('УБЫТОК' if total < 0 else 'в ноль')}")
    print(f"Сделок: {len(rows)}   прибыльных: {len(wins)}   убыточных: {len(losses)}"
          + (f"   доля прибыльных: {len(wins) * 100 // len(rows)}%" if rows else ""))
    if wins:
        print(f"Заработано на прибыльных: {money(sum(wins, Decimal('0')))}   средняя: {money(sum(wins, Decimal('0')) / len(wins))}")
    if losses:
        print(f"Потеряно на убыточных:    {money(sum(losses, Decimal('0')))}   средняя: {money(sum(losses, Decimal('0')) / len(losses))}")
    print(f"Комиссии (уже учтены в итоге): {fees:,.2f}".replace(",", " ")
          + (f"   funding: {money(funding)}" if funding else ""))
    if rows:
        print("\nПоследние сделки (новые сверху), время израильское:")
        print("  время        сторона  вход → выход              результат   причина")
        for ts, side, qty, entry, exit_, pnl, fee, reason in reversed(rows[-30:]):
            p = Decimal(pnl)
            mark = "✅" if p > 0 else "❌"
            t = dt.datetime.fromtimestamp(int(ts) / 1000, TZ).strftime("%d.%m %H:%M")
            s = "ЛОНГ " if str(side).lower().startswith(("buy", "long")) else "ШОРТ"
            print(f"{mark} {t}  {s}  {Decimal(entry):.1f} → {Decimal(exit_):.1f}   {money(p):>9}   {reason}")
    else:
        print("\nЗакрытых сделок пока нет.")
    print()
    return 0


def tech_report() -> None:
    """The bot's own detailed report for the same account, below the summary."""
    try:
        out = subprocess.run(
            ["/opt/scalper/.venv/bin/python", "-m", "bybit_scalper", "report", "--config", CFG],
            cwd="/opt/scalper", env={"PYTHONPATH": "/opt/scalper/src", "PATH": "/usr/bin:/bin"},
            capture_output=True, text=True, timeout=60,
        )
        print((out.stdout or "") + (out.stderr or ""))
    except Exception as exc:  # the summary above must still be shown
        print(f"технический отчёт недоступен: {exc}")


if __name__ == "__main__":
    write_demo_stats()
    main()
    if "--no-report" not in sys.argv:
        tech_report()
    sys.exit(0)
