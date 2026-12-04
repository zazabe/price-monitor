# btc-monitor

Watches spot prices over WebSocket from a few exchanges, takes the median, and sends a Signal alert when configured thresholds are crossed. Also notifies on process start/stop.

Uses [signal-cli-rest-api](https://github.com/bbernhard/signal-cli-rest-api) (`bbernhard/signal-cli-rest-api:0.98`) for delivery.

## Config

Edit `config.toml`:

```toml
[monitor]
symbol = "BTCUSD"
exchanges = [
  { url = "wss://stream.binance.com:9443/ws/btcusdt@trade", symbol = "BTCUSDT" },
  { url = "wss://ws-feed.exchange.coinbase.com", symbol = "BTC-USD" },
  { url = "wss://ws.kraken.com", symbol = "XBT/USD" },
]
thresholds = { positive = [100000, 95000], negative = [80000, 75000], hysteresis = 100 }

[signal]
url = "http://localhost:8080"
number = "+10000000000"          # sender (registered with signal-cli)
recipients = ["+10000000001"]    # phones and/or group.xxx IDs
```

- **positive** — alert when median price crosses *above* a level  
- **negative** — alert when median price crosses *below* a level  
- **hysteresis** — dollars the price must move back past the level before that threshold can fire again (default `100`)  
- Supported WS hosts: Binance, Coinbase, Kraken (detected from the URL)

## Signal API

```bash
docker compose up -d
```

Register / link a number once (see [upstream docs](https://github.com/bbernhard/signal-cli-rest-api)), then put that number and recipients in `[signal]`.

Test send:

```bash
curl -X POST -H "Content-Type: application/json" \
  -d '{"message":"ping","number":"+10000000000","recipients":["+10000000001"]}' \
  http://localhost:8080/v2/send
```

## Run locally

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python monitor.py          # -v for tick logs, -c path/to.toml
```

Point `signal.url` at the compose service (or host network as needed).

## Docker

```bash
docker build -t btc-monitor .
docker run --rm \
  --network host \
  -v "$PWD/config.toml:/config/config.toml:ro" \
  btc-monitor
```

Or pull the image built by CI (on `main`):

```text
ghcr.io/<owner>/<repo>:latest
```

## CI

On every push to `main` (and `workflow_dispatch`), the action builds the image and pushes it to GHCR as `ghcr.io/<owner>/<repo>` (`latest`, branch, and short SHA tags).
