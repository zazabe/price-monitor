#!/usr/bin/env python3
"""BTC spot price monitor — WebSocket feeds + Signal alerts on thresholds."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal
import statistics
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

import httpx
import websockets
from websockets.asyncio.client import connect

log = logging.getLogger("btc-monitor")


@dataclass
class Exchange:
    url: str
    symbol: str


@dataclass
class Config:
    symbol: str
    exchanges: list[Exchange]
    positive: list[float]
    negative: list[float]
    hysteresis: float
    signal_url: str
    signal_number: str
    signal_recipients: list[str]


@dataclass
class State:
    prices: dict[str, float] = field(default_factory=dict)
    primed: bool = False
    # thresholds already fired (re-arm after price clears the hysteresis band)
    fired_pos: set[float] = field(default_factory=set)
    fired_neg: set[float] = field(default_factory=set)


def load_config(path: Path) -> Config:
    with path.open("rb") as f:
        raw = tomllib.load(f)

    mon = raw["monitor"]
    thresholds = mon.get("thresholds", {})
    sig = raw["signal"]

    exchanges = [
        Exchange(url=e["url"], symbol=e["symbol"]) for e in mon["exchanges"]
    ]
    if not exchanges:
        raise SystemExit("config: monitor.exchanges must not be empty")

    hysteresis = float(thresholds.get("hysteresis", 100))
    if hysteresis < 0:
        raise SystemExit("config: thresholds.hysteresis must be >= 0")

    return Config(
        symbol=str(mon["symbol"]),
        exchanges=exchanges,
        positive=sorted(float(x) for x in thresholds.get("positive", [])),
        negative=sorted((float(x) for x in thresholds.get("negative", [])), reverse=True),
        hysteresis=hysteresis,
        signal_url=sig["url"].rstrip("/"),
        signal_number=sig["number"],
        signal_recipients=list(sig["recipients"]),
    )


def host_key(url: str) -> str:
    host = urlparse(url).hostname or ""
    if "binance" in host:
        return "binance"
    if "coinbase" in host:
        return "coinbase"
    if "kraken" in host:
        return "kraken"
    raise SystemExit(f"unsupported exchange host in url: {url}")


async def send_signal(cfg: Config, message: str) -> None:
    payload = {
        "message": message,
        "number": cfg.signal_number,
        "recipients": cfg.signal_recipients,
    }
    url = f"{cfg.signal_url}/v2/send"
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            r = await client.post(url, json=payload)
            r.raise_for_status()
        log.info("signal sent: %s", message.replace("\n", " | "))
    except Exception:
        log.exception("failed to send signal alert")


def median_price(state: State) -> float | None:
    if not state.prices:
        return None
    return statistics.median(state.prices.values())


async def check_thresholds(cfg: Config, state: State) -> None:
    price = median_price(state)
    if price is None:
        return

    # First observation: arm thresholds already crossed, don't alert yet
    if not state.primed:
        state.fired_pos = {lvl for lvl in cfg.positive if price >= lvl}
        state.fired_neg = {lvl for lvl in cfg.negative if price <= lvl}
        state.primed = True
        log.info("primed at median=%.2f (armed +%s -%s)", price, state.fired_pos, state.fired_neg)
        return

    for level in cfg.positive:
        if price >= level and level not in state.fired_pos:
            state.fired_pos.add(level)
            await send_signal(
                cfg,
                f"{cfg.symbol} ▲ crossed {level:,.0f}\n"
                f"median={price:,.2f}\n"
                + "\n".join(f"  {k}: {v:,.2f}" for k, v in sorted(state.prices.items())),
            )
        elif price < level - cfg.hysteresis and level in state.fired_pos:
            state.fired_pos.discard(level)

    for level in cfg.negative:
        if price <= level and level not in state.fired_neg:
            state.fired_neg.add(level)
            await send_signal(
                cfg,
                f"{cfg.symbol} ▼ crossed {level:,.0f}\n"
                f"median={price:,.2f}\n"
                + "\n".join(f"  {k}: {v:,.2f}" for k, v in sorted(state.prices.items())),
            )
        elif price > level + cfg.hysteresis and level in state.fired_neg:
            state.fired_neg.discard(level)


async def update_price(cfg: Config, state: State, name: str, price: float) -> None:
    state.prices[name] = price
    log.debug("%s = %.2f  median=%s", name, price, median_price(state))
    await check_thresholds(cfg, state)


# --- exchange adapters -------------------------------------------------------


async def feed_binance(ex: Exchange, cfg: Config, state: State) -> None:
    name = f"binance:{ex.symbol}"
    async for ws in connect(ex.url, ping_interval=20):
        try:
            async for raw in ws:
                msg = json.loads(raw)
                price = float(msg["p"])
                await update_price(cfg, state, name, price)
        except websockets.ConnectionClosed:
            log.warning("%s disconnected, reconnecting…", name)
            await asyncio.sleep(2)


async def feed_coinbase(ex: Exchange, cfg: Config, state: State) -> None:
    name = f"coinbase:{ex.symbol}"
    async for ws in connect(ex.url, ping_interval=20):
        try:
            await ws.send(
                json.dumps(
                    {
                        "type": "subscribe",
                        "product_ids": [ex.symbol],
                        "channels": ["ticker"],
                    }
                )
            )
            async for raw in ws:
                msg = json.loads(raw)
                if msg.get("type") == "ticker" and "price" in msg:
                    await update_price(cfg, state, name, float(msg["price"]))
        except websockets.ConnectionClosed:
            log.warning("%s disconnected, reconnecting…", name)
            await asyncio.sleep(2)


async def feed_kraken(ex: Exchange, cfg: Config, state: State) -> None:
    name = f"kraken:{ex.symbol}"
    async for ws in connect(ex.url, ping_interval=20):
        try:
            await ws.send(
                json.dumps(
                    {
                        "event": "subscribe",
                        "pair": [ex.symbol],
                        "subscription": {"name": "ticker"},
                    }
                )
            )
            async for raw in ws:
                msg = json.loads(raw)
                # ticker updates are arrays: [channelID, data, "ticker", pair]
                if isinstance(msg, list) and len(msg) >= 4 and msg[2] == "ticker":
                    # "c" = last trade closed [price, lot volume]
                    last = float(msg[1]["c"][0])
                    await update_price(cfg, state, name, last)
        except websockets.ConnectionClosed:
            log.warning("%s disconnected, reconnecting…", name)
            await asyncio.sleep(2)


FEEDS = {
    "binance": feed_binance,
    "coinbase": feed_coinbase,
    "kraken": feed_kraken,
}


async def status_loop(state: State, interval: float = 60.0) -> None:
    while True:
        await asyncio.sleep(interval)
        med = median_price(state)
        if med is None:
            log.info("waiting for prices…")
        else:
            parts = " ".join(f"{k}={v:,.2f}" for k, v in sorted(state.prices.items()))
            log.info("median=%.2f  %s", med, parts)


def _fmt_levels(levels: list[float]) -> str:
    return ", ".join(f"{x:,.0f}" for x in levels) if levels else "—"


async def run(cfg: Config) -> None:
    state = State()
    exchanges = ", ".join(f"{host_key(e.url)}:{e.symbol}" for e in cfg.exchanges)

    await send_signal(
        cfg,
        f"{cfg.symbol} monitor started\n"
        f"exchanges: {exchanges}\n"
        f"+ {_fmt_levels(cfg.positive)}\n"
        f"- {_fmt_levels(cfg.negative)}",
    )

    tasks = [asyncio.create_task(status_loop(state))]
    for ex in cfg.exchanges:
        key = host_key(ex.url)
        tasks.append(asyncio.create_task(FEEDS[key](ex, cfg, state)))
        log.info("watching %s (%s)", key, ex.symbol)

    log.info(
        "thresholds +%s  -%s",
        cfg.positive or "[]",
        cfg.negative or "[]",
    )

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()

    def _request_stop() -> None:
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _request_stop)

    waiter = asyncio.create_task(stop.wait())
    try:
        done, pending = await asyncio.wait(
            [*tasks, waiter],
            return_when=asyncio.FIRST_COMPLETED,
        )
        if waiter not in done:
            # a feed/status task crashed
            for t in done:
                exc = t.exception()
                if exc:
                    raise exc
    finally:
        waiter.cancel()
        for t in tasks:
            t.cancel()
        await asyncio.gather(waiter, *tasks, return_exceptions=True)

        med = median_price(state)
        med_line = f"last median={med:,.2f}" if med is not None else "no price yet"
        await send_signal(cfg, f"{cfg.symbol} monitor stopped\n{med_line}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "-c",
        "--config",
        type=Path,
        default=Path(__file__).with_name("config.toml"),
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )

    cfg = load_config(args.config)
    asyncio.run(run(cfg))


if __name__ == "__main__":
    main()
