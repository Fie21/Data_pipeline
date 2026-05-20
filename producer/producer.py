"""
Stock Market Kafka Producer
============================
Fetches real-time stock data from Alpha Vantage (primary),
Yahoo Finance (secondary), or a built-in simulator (fallback).
Sends JSON events to Kafka topic partitioned by stock symbol.
"""

import json
import logging
import os
import random
import time
from datetime import datetime, timezone
from typing import Optional

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

load_dotenv()

# ─── Logging setup ────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("stock-producer")


# ─── Configuration ────────────────────────────────────────────────────────────
class Config:
    KAFKA_BROKER          = os.getenv("KAFKA_BROKER", "kafka:9092")
    KAFKA_TOPIC           = os.getenv("KAFKA_TOPIC", "stock-events")
    ALPHA_VANTAGE_API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY", "demo")
    STOCK_SYMBOLS         = os.getenv("STOCK_SYMBOLS", "AAPL,GOOGL,MSFT,TSLA,AMZN").split(",")
    PRODUCER_INTERVAL     = int(os.getenv("PRODUCER_INTERVAL_SECONDS", 5))
    KAFKA_RETRIES         = int(os.getenv("KAFKA_RETRIES", 5))
    KAFKA_RETRY_BACKOFF   = int(os.getenv("KAFKA_RETRY_BACKOFF_MS", 500))
    MAX_API_FAILURES      = 3    # switch to simulator after N consecutive failures


# ─── Data Models ──────────────────────────────────────────────────────────────
def build_stock_event(
    symbol: str,
    price: float,
    volume: int,
    open_price: float,
    high: float,
    low: float,
    prev_close: float,
    source: str,
) -> dict:
    """
    Canonical event schema sent to Kafka.
    Every downstream consumer (Spark, Streamlit) relies on this structure.
    """
    change_pct = round(((price - prev_close) / prev_close) * 100, 4) if prev_close else 0.0

    return {
        "event_id":       f"{symbol}-{int(datetime.now().timestamp() * 1000)}",
        "symbol":         symbol,
        "price":          round(price, 4),
        "open":           round(open_price, 4),
        "high":           round(high, 4),
        "low":            round(low, 4),
        "volume":         volume,
        "prev_close":     round(prev_close, 4),
        "change_pct":     change_pct,
        "timestamp":      datetime.now(timezone.utc).isoformat(),
        "source":         source,   # "alpha_vantage" | "yahoo" | "simulator"
    }


# ─── Alpha Vantage Client ─────────────────────────────────────────────────────
class AlphaVantageClient:
    BASE_URL = "https://www.alphavantage.co/query"

    def __init__(self, api_key: str):
        self.api_key = api_key
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "stock-pipeline/1.0"})

    def fetch(self, symbol: str) -> Optional[dict]:
        params = {
            "function":   "GLOBAL_QUOTE",
            "symbol":     symbol,
            "apikey":     self.api_key,
        }
        try:
            resp = self.session.get(self.BASE_URL, params=params, timeout=10)
            resp.raise_for_status()
            data = resp.json()

            quote = data.get("Global Quote", {})
            if not quote or "05. price" not in quote:
                logger.warning("Alpha Vantage: empty response for %s", symbol)
                return None

            return build_stock_event(
                symbol     = symbol,
                price      = float(quote["05. price"]),
                volume     = int(quote["06. volume"]),
                open_price = float(quote["02. open"]),
                high       = float(quote["03. high"]),
                low        = float(quote["04. low"]),
                prev_close = float(quote["08. previous close"]),
                source     = "alpha_vantage",
            )

        except requests.exceptions.Timeout:
            logger.error("Alpha Vantage timeout for %s", symbol)
        except requests.exceptions.HTTPError as e:
            logger.error("Alpha Vantage HTTP error for %s: %s", symbol, e)
        except (KeyError, ValueError) as e:
            logger.error("Alpha Vantage parse error for %s: %s", symbol, e)
        except Exception as e:
            logger.exception("Alpha Vantage unexpected error for %s: %s", symbol, e)

        return None


# ─── Yahoo Finance Client (fallback) ──────────────────────────────────────────
class YahooFinanceClient:
    """
    Uses Yahoo Finance unofficial endpoint.
    No API key required — good as a free fallback.
    Rate limit: ~2000 requests/hour per IP.
    """
    BASE_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": "Mozilla/5.0 (compatible; stock-pipeline/1.0)",
        })

    def fetch(self, symbol: str) -> Optional[dict]:
        url = self.BASE_URL.format(symbol=symbol)
        try:
            resp = self.session.get(url, timeout=10)
            resp.raise_for_status()
            result = resp.json()["chart"]["result"][0]

            meta  = result["meta"]
            quote = result["indicators"]["quote"][0]

            price      = meta.get("regularMarketPrice", 0)
            prev_close = meta.get("chartPreviousClose", price)
            volume     = quote.get("volume", [0])[-1] or 0
            open_p     = quote.get("open",   [price])[-1] or price
            high       = quote.get("high",   [price])[-1] or price
            low        = quote.get("low",    [price])[-1] or price

            return build_stock_event(
                symbol     = symbol,
                price      = price,
                volume     = volume,
                open_price = open_p,
                high       = high,
                low        = low,
                prev_close = prev_close,
                source     = "yahoo",
            )

        except requests.exceptions.Timeout:
            logger.error("Yahoo Finance timeout for %s", symbol)
        except (KeyError, IndexError, ValueError) as e:
            logger.error("Yahoo Finance parse error for %s: %s", symbol, e)
        except Exception as e:
            logger.exception("Yahoo Finance unexpected error for %s: %s", symbol, e)

        return None


# ─── Simulator (always works) ─────────────────────────────────────────────────
class StockSimulator:
    """
    Realistic random-walk simulator.
    Produces data indistinguishable from real events for pipeline testing.
    Used when all API clients fail (rate limit, no internet, CI/CD).
    """
    # Approximate real-world base prices
    BASE_PRICES = {
        "AAPL": 182.0, "GOOGL": 140.0, "MSFT": 415.0,
        "TSLA": 175.0, "AMZN":  195.0, "META": 505.0,
        "NVDA": 875.0, "NFLX":  605.0,
    }
    AVG_VOLUMES = {
        "AAPL": 55_000_000, "GOOGL": 25_000_000, "MSFT": 22_000_000,
        "TSLA": 95_000_000, "AMZN":  40_000_000, "META": 18_000_000,
        "NVDA": 48_000_000, "NFLX":  5_000_000,
    }

    def __init__(self, symbols: list[str]):
        # Track last price per symbol for realistic drift
        self._prices = {
            s: self.BASE_PRICES.get(s, 100.0) for s in symbols
        }
        self._prev_close = dict(self._prices)

    def fetch(self, symbol: str) -> dict:
        base    = self._prices.get(symbol, 100.0)
        volatility = base * 0.005          # 0.5% max move per tick

        # Random walk with slight mean reversion
        drift   = (self.BASE_PRICES.get(symbol, 100.0) - base) * 0.01
        change  = drift + random.gauss(0, volatility)
        price   = max(base + change, 1.0)  # never negative

        self._prices[symbol] = price

        open_p  = base
        high    = max(price, base) * (1 + random.uniform(0, 0.002))
        low     = min(price, base) * (1 - random.uniform(0, 0.002))

        # Occasional volume spikes (10% chance) — for spike detection testing
        avg_vol = self.AVG_VOLUMES.get(symbol, 10_000_000)
        spike   = random.random() < 0.10
        volume  = int(avg_vol * (random.uniform(2.5, 4.0) if spike else random.uniform(0.5, 1.5)))

        event = build_stock_event(
            symbol     = symbol,
            price      = price,
            volume     = volume,
            open_price = open_p,
            high       = high,
            low        = low,
            prev_close = self._prev_close[symbol],
            source     = "simulator",
        )

        self._prev_close[symbol] = price
        return event


# ─── Kafka Producer Service ───────────────────────────────────────────────────
class KafkaProducerService:

    def __init__(self):
        self.producer = self._connect_with_retry()

    def _connect_with_retry(self) -> KafkaProducer:
        """
        Retry connection on startup — Kafka may not be ready yet
        even after Docker health checks pass.
        """
        for attempt in range(1, Config.KAFKA_RETRIES + 1):
            try:
                producer = KafkaProducer(
                    bootstrap_servers    = Config.KAFKA_BROKER,
                    value_serializer     = lambda v: json.dumps(v).encode("utf-8"),
                    key_serializer       = lambda k: k.encode("utf-8"),
                    acks                 = "all",       # wait for all in-sync replicas
                    retries              = 3,
                    retry_backoff_ms     = Config.KAFKA_RETRY_BACKOFF,
                    linger_ms            = 10,          # batch small messages
                    compression_type     = "gzip",
                    max_block_ms         = 10_000,
                )
                logger.info("Connected to Kafka broker at %s", Config.KAFKA_BROKER)
                return producer
            except NoBrokersAvailable:
                wait = 2 ** attempt   # exponential backoff: 2s, 4s, 8s...
                logger.warning(
                    "Kafka not available (attempt %d/%d). Retrying in %ds...",
                    attempt, Config.KAFKA_RETRIES, wait,
                )
                time.sleep(wait)

        raise RuntimeError("Could not connect to Kafka after all retries. Exiting.")

    def send(self, event: dict) -> None:
        """
        Send event to Kafka.
        Partition key = symbol → guarantees ordering per symbol.
        Delivery callback logs success/failure asynchronously.
        """
        symbol = event["symbol"]

        future = self.producer.send(
            topic     = Config.KAFKA_TOPIC,
            key       = symbol,           # partition key
            value     = event,
        )

        # Non-blocking callback — doesn't slow down the main loop
        future.add_callback(self._on_send_success, symbol=symbol)
        future.add_errback(self._on_send_error,   symbol=symbol)

    @staticmethod
    def _on_send_success(record_metadata, symbol: str) -> None:
        logger.debug(
            "Sent %s → topic=%s partition=%d offset=%d",
            symbol,
            record_metadata.topic,
            record_metadata.partition,
            record_metadata.offset,
        )

    @staticmethod
    def _on_send_error(exc: KafkaError, symbol: str) -> None:
        logger.error("Failed to send %s to Kafka: %s", symbol, exc)

    def flush(self) -> None:
        self.producer.flush()

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()
        logger.info("Kafka producer closed cleanly.")


# ─── Data Fetcher (with fallback chain) ───────────────────────────────────────
class StockDataFetcher:
    """
    Tries data sources in order: Alpha Vantage → Yahoo Finance → Simulator.
    Tracks consecutive failures to auto-switch to simulator mode.
    """

    def __init__(self, symbols: list[str]):
        self.symbols        = symbols
        self.alpha_client   = AlphaVantageClient(Config.ALPHA_VANTAGE_API_KEY)
        self.yahoo_client   = YahooFinanceClient()
        self.simulator      = StockSimulator(symbols)
        self._api_failures  = 0
        self._using_sim     = Config.ALPHA_VANTAGE_API_KEY == "demo"

        if self._using_sim:
            logger.info("API key is 'demo' → starting in simulator mode")

    def fetch(self, symbol: str) -> dict:
        if self._using_sim:
            return self.simulator.fetch(symbol)

        # Try Alpha Vantage first
        event = self.alpha_client.fetch(symbol)
        if event:
            self._api_failures = 0
            return event

        # Alpha Vantage failed — try Yahoo Finance
        logger.warning("Alpha Vantage failed for %s, trying Yahoo Finance...", symbol)
        event = self.yahoo_client.fetch(symbol)
        if event:
            self._api_failures = 0
            return event

        # Both APIs failed
        self._api_failures += 1
        logger.warning(
            "All APIs failed for %s (%d consecutive failures). Using simulator.",
            symbol, self._api_failures,
        )

        if self._api_failures >= Config.MAX_API_FAILURES:
            logger.warning(
                "Switching to full simulator mode after %d failures.",
                Config.MAX_API_FAILURES,
            )
            self._using_sim = True

        return self.simulator.fetch(symbol)


# ─── Main Loop ────────────────────────────────────────────────────────────────
def main():
    logger.info("=" * 60)
    logger.info("Stock Market Kafka Producer starting")
    logger.info("Symbols  : %s", Config.STOCK_SYMBOLS)
    logger.info("Broker   : %s", Config.KAFKA_BROKER)
    logger.info("Topic    : %s", Config.KAFKA_TOPIC)
    logger.info("Interval : %ds", Config.PRODUCER_INTERVAL)
    logger.info("=" * 60)

    kafka_svc = KafkaProducerService()
    fetcher   = StockDataFetcher(Config.STOCK_SYMBOLS)

    sent_count  = 0
    error_count = 0

    try:
        while True:
            cycle_start = time.time()

            for symbol in Config.STOCK_SYMBOLS:
                try:
                    event = fetcher.fetch(symbol)
                    kafka_svc.send(event)
                    sent_count += 1

                    logger.info(
                        f"{event['symbol']:<6} | ${event['price']:<9.2f} | chg: {event['change_pct']:+.2f}% | vol: {event['volume']:,d} | src: {event['source']}"
                    )

                except Exception as e:
                    error_count += 1
                    logger.exception("Unhandled error processing %s: %s", symbol, e)

            kafka_svc.flush()

            # Stats every 10 cycles
            if sent_count % (len(Config.STOCK_SYMBOLS) * 10) == 0 and sent_count > 0:
                logger.info(
                    "Stats → sent: %d | errors: %d | error_rate: %.1f%%",
                    sent_count,
                    error_count,
                    (error_count / (sent_count + error_count)) * 100,
                )

            # Sleep for remainder of interval
            elapsed = time.time() - cycle_start
            sleep_time = max(0, Config.PRODUCER_INTERVAL - elapsed)
            time.sleep(sleep_time)

    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        kafka_svc.close()
        logger.info("Total sent: %d | Total errors: %d", sent_count, error_count)


if __name__ == "__main__":
    main()