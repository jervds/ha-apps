"""Market Tracker — Récupère les cours, indicateurs techniques (Binance) et résumés (CoinGecko) via MQTT Discovery."""

from datetime import datetime, timezone
import html
import json
import os
import re
import signal
import sys
import time

import paho.mqtt.client as mqtt
import requests

OPTIONS_PATH = "/data/options.json"
BINANCE_TICKER_URL = "https://api.binance.com/api/v3/ticker/24hr"
BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
COINGECKO_COIN_URL = "https://api.coingecko.com/api/v3/coins/{coin_id}"
COINGECKO_SEARCH_URL = "https://api.coingecko.com/api/v3/search"

KNOWN_COINGECKO_IDS = {
    "BTC": "bitcoin",
    "ETH": "ethereum",
    "SOL": "solana",
    "XRP": "ripple",
    "SUI": "sui",
    "ARB": "arbitrum",
    "OP": "optimism",
    "BNB": "binancecoin",
    "ADA": "cardano",
    "DOGE": "dogecoin",
    "LINK": "chainlink",
    "AVAX": "avalanche-2",
}

_running = True
_scope_cache: dict[str, dict] = {}


def _handle_signal(signum, _frame):
    global _running
    print(f"[INFO] Signal {signum} reçu, arrêt en cours...", flush=True)
    _running = False


def load_options() -> dict:
    with open(OPTIONS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def parse_symbols(options: dict) -> list[str]:
    """Extrait, normalise et déduplique la liste des symboles à suivre."""
    raw = options.get("symbols")
    if not raw and options.get("symbol"):
        raw = [options["symbol"]]
    if not raw:
        raw = ["BTCEUR"]

    symbols: list[str] = []
    seen: set[str] = set()
    for item in raw:
        sym = str(item).strip().upper()
        if sym and sym not in seen:
            seen.add(sym)
            symbols.append(sym)
    return symbols or ["BTCEUR"]


def extract_base_asset(symbol: str) -> str:
    for quote in ("USDT", "USDC", "EUR", "USD", "BTC"):
        if symbol.endswith(quote) and len(symbol) > len(quote):
            return symbol[: -len(quote)]
    return symbol


def infer_unit(symbol: str) -> str:
    for quote, unit in (("EUR", "EUR"), ("USDT", "USD"), ("USDC", "USD"), ("USD", "USD"), ("BTC", "BTC")):
        if symbol.endswith(quote):
            return unit
    return ""


def infer_icon(symbol: str) -> str:
    if symbol.startswith("BTC"):
        return "mdi:currency-btc"
    if symbol.startswith("ETH"):
        return "mdi:currency-eth"
    return "mdi:chart-line"


def format_price(value: float) -> float:
    return round(value, 2) if value >= 1 else round(value, 6)


def clean_description(raw_html: str, max_len: int = 550) -> str:
    """Nettoie le HTML CoinGecko et tronque proprement à la fin d'une phrase."""
    text = html.unescape(re.sub(r"<[^>]+>", "", raw_html or ""))
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) <= max_len:
        return text
    cut = text[:max_len]
    last_dot = max(cut.rfind(". "), cut.rfind("! "), cut.rfind("? "))
    if last_dot > 120:
        return cut[: last_dot + 1].strip()
    return cut.rstrip() + "…"


def resolve_coingecko_id(base: str) -> str | None:
    if base in KNOWN_COINGECKO_IDS:
        return KNOWN_COINGECKO_IDS[base]
    try:
        resp = requests.get(COINGECKO_SEARCH_URL, params={"query": base}, timeout=10)
        resp.raise_for_status()
        for coin in resp.json().get("coins", []):
            if str(coin.get("symbol", "")).upper() == base:
                return coin.get("id")
    except Exception as err:
        print(f"[WARN] Recherche CoinGecko échouée pour {base}: {err}", flush=True)
    return None


def get_crypto_scope(symbol: str) -> dict:
    """Récupère et met en cache le résumé du projet depuis l'API publique CoinGecko."""
    base = extract_base_asset(symbol)
    if base in _scope_cache:
        return _scope_cache[base]

    coin_id = resolve_coingecko_id(base)
    if not coin_id:
        return {}

    try:
        resp = requests.get(
            COINGECKO_COIN_URL.format(coin_id=coin_id),
            params={
                "localization": "true",
                "tickers": "false",
                "market_data": "false",
                "community_data": "false",
                "developer_data": "false",
            },
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()
        desc_map = data.get("description") or {}
        raw_desc = desc_map.get("fr") or desc_map.get("en") or ""
        categories = [c for c in (data.get("categories") or []) if c][:4]
        scope = {
            "project_name": data.get("name") or base,
            "project_summary": clean_description(raw_desc),
            "project_categories": ", ".join(categories),
        }
        _scope_cache[base] = scope
        print(f"[INFO] Résumé CoinGecko chargé pour {base} ({coin_id})", flush=True)
        return scope
    except Exception as err:
        print(f"[WARN] Impossible de récupérer le résumé CoinGecko pour {base}: {err}", flush=True)
        return {}


def compute_ema(closes: list[float], period: int) -> float | None:
    """Calcule l'EMA sur une série de prix de clôture."""
    if len(closes) < period:
        return None
    k = 2.0 / (period + 1)
    ema = sum(closes[:period]) / period
    for price in closes[period:]:
        ema = price * k + ema * (1.0 - k)
    return ema


def compute_rsi(closes: list[float], period: int = 14) -> float | None:
    """Calcule le RSI (méthode de Wilder) sur une série de prix de clôture."""
    if len(closes) <= period:
        return None
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(d, 0.0) for d in deltas]
    losses = [abs(min(d, 0.0)) for d in deltas]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for g, l in zip(gains[period:], losses[period:]):
        avg_gain = (avg_gain * (period - 1) + g) / period
        avg_loss = (avg_loss * (period - 1) + l) / period

    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100.0 - (100.0 / (1.0 + rs)), 2)


def fetch_binance_ticker(symbol: str) -> dict:
    resp = requests.get(BINANCE_TICKER_URL, params={"symbol": symbol}, timeout=15)
    resp.raise_for_status()
    return resp.json()


def fetch_binance_indicators(symbol: str, interval: str = "1h", limit: int = 100) -> dict:
    """Récupère les bougies Binance et calcule RSI(14), EMA(20), EMA(50)."""
    resp = requests.get(
        BINANCE_KLINES_URL,
        params={"symbol": symbol, "interval": interval, "limit": limit},
        timeout=15,
    )
    resp.raise_for_status()
    klines = resp.json()
    closes = [float(k[4]) for k in klines]

    rsi_14 = compute_rsi(closes, 14)
    ema_20_raw = compute_ema(closes, 20)
    ema_50_raw = compute_ema(closes, 50)
    ema_20 = format_price(ema_20_raw) if ema_20_raw is not None else None
    ema_50 = format_price(ema_50_raw) if ema_50_raw is not None else None

    if rsi_14 is None:
        rsi_signal = "Indisponible"
    elif rsi_14 < 30:
        rsi_signal = "Survendu (<30)"
    elif rsi_14 > 70:
        rsi_signal = "Suracheté (>70)"
    else:
        rsi_signal = "Neutre (30-70)"

    if ema_20_raw is None or ema_50_raw is None:
        trend_ema = "Indisponible"
    elif ema_20_raw > ema_50_raw:
        trend_ema = "Haussière"
    elif ema_20_raw < ema_50_raw:
        trend_ema = "Baissière"
    else:
        trend_ema = "Neutre"

    return {
        "rsi_14": rsi_14,
        "rsi_signal": rsi_signal,
        "ema_20": ema_20,
        "ema_50": ema_50,
        "trend_ema": trend_ema,
        "indicators_interval": interval,
    }


def connect_mqtt(host: str, port: int, username: str, password: str) -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ha_market_tracker")
    if username:
        client.username_pw_set(username, password or None)
    client.connect(host, port, keepalive=60)
    client.loop_start()
    return client


DEVICE_INFO = {
    "identifiers": ["market_tracker"],
    "name": "Market Tracker",
    "manufacturer": "jervds",
    "model": "Binance REST -> MQTT",
}


def publish_symbol_discovery(client: mqtt.Client, symbol: str) -> dict[str, str]:
    slug = symbol.lower()
    base_topic = f"market_tracker/{slug}"
    state_topic = f"{base_topic}/state"
    attrs_topic = f"{base_topic}/attributes"
    rsi_topic = f"{base_topic}/rsi_14"

    unit = infer_unit(symbol)
    price_payload = {
        "name": f"Binance {symbol}",
        "unique_id": f"market_tracker_binance_{slug}_price",
        "state_topic": state_topic,
        "json_attributes_topic": attrs_topic,
        "icon": infer_icon(symbol),
        "state_class": "measurement",
        "device": DEVICE_INFO,
    }
    if unit:
        price_payload["unit_of_measurement"] = unit

    rsi_payload = {
        "name": f"Binance {symbol} RSI 14",
        "unique_id": f"market_tracker_binance_{slug}_rsi_14",
        "state_topic": rsi_topic,
        "icon": "mdi:sine-wave",
        "state_class": "measurement",
        "device": DEVICE_INFO,
    }

    client.publish(f"homeassistant/sensor/market_tracker_{slug}/price/config", json.dumps(price_payload), qos=1, retain=True)
    client.publish(f"homeassistant/sensor/market_tracker_{slug}/rsi_14/config", json.dumps(rsi_payload), qos=1, retain=True)
    print(f"[INFO] MQTT Discovery publié pour {symbol} (prix + RSI 14)", flush=True)
    return {"state": state_topic, "attrs": attrs_topic, "rsi": rsi_topic}


def publish_symbols_summary(client: mqtt.Client, symbols: list[str]) -> None:
    """Publie un capteur listant tous les symboles suivis pour synchronisation HA."""
    state_topic = "market_tracker/symbols/state"
    attrs_topic = "market_tracker/symbols/attributes"
    discovery_topic = "homeassistant/sensor/market_tracker_symbols/config"

    payload = {
        "name": "Market Tracker Symbols",
        "unique_id": "market_tracker_symbols",
        "state_topic": state_topic,
        "json_attributes_topic": attrs_topic,
        "icon": "mdi:format-list-bulleted",
        "device": DEVICE_INFO,
    }
    client.publish(discovery_topic, json.dumps(payload), qos=1, retain=True)
    client.publish(state_topic, str(len(symbols)), qos=1, retain=True)
    client.publish(
        attrs_topic,
        json.dumps({"symbols": symbols, "updated_at": datetime.now(timezone.utc).isoformat()}),
        qos=1,
        retain=True,
    )
    print(f"[INFO] Liste des symboles publiée: {symbols}", flush=True)


def main() -> int:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    options = load_options()
    symbols = parse_symbols(options)
    interval_minutes = max(1, int(options.get("interval_minutes", 15)))
    interval_seconds = interval_minutes * 60

    mqtt_host = os.environ.get("MQTT_HOST", "core-mosquitto")
    mqtt_port = int(os.environ.get("MQTT_PORT", "1883") or "1883")
    mqtt_user = os.environ.get("MQTT_USER", "")
    mqtt_pass = os.environ.get("MQTT_PASS", "")

    print(
        f"[INFO] Configuration: symbols={symbols}, interval={interval_minutes} min, mqtt={mqtt_host}:{mqtt_port}",
        flush=True,
    )

    client = connect_mqtt(mqtt_host, mqtt_port, mqtt_user, mqtt_pass)
    publish_symbols_summary(client, symbols)
    topics = {sym: publish_symbol_discovery(client, sym) for sym in symbols}

    try:
        while _running:
            for sym in symbols:
                if not _running:
                    break
                sym_topics = topics[sym]
                try:
                    data = fetch_binance_ticker(sym)
                    indicators = fetch_binance_indicators(sym)
                    scope = get_crypto_scope(sym)
                    price = format_price(float(data["lastPrice"]))
                    attrs = {
                        "symbol": sym,
                        "price_change_percent_24h": round(float(data["priceChangePercent"]), 2),
                        "high_24h": format_price(float(data["highPrice"])),
                        "low_24h": format_price(float(data["lowPrice"])),
                        "volume_24h": round(float(data["volume"]), 4),
                        "source": "binance",
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                        **indicators,
                        **scope,
                    }
                    client.publish(sym_topics["state"], str(price), qos=1, retain=True)
                    client.publish(sym_topics["attrs"], json.dumps(attrs), qos=1, retain=True)
                    if indicators["rsi_14"] is not None:
                        client.publish(sym_topics["rsi"], str(indicators["rsi_14"]), qos=1, retain=True)
                    print(
                        f"[INFO] {sym} = {price} (24h: {attrs['price_change_percent_24h']}%, RSI14: {indicators['rsi_14']}, EMA: {indicators['trend_ema']})",
                        flush=True,
                    )
                except Exception as err:
                    print(f"[ERROR] Échec récupération/publication {sym}: {err}", flush=True)

            slept = 0
            while _running and slept < interval_seconds:
                time.sleep(1)
                slept += 1
    finally:
        client.loop_stop()
        client.disconnect()

    return 0


if __name__ == "__main__":
    sys.exit(main())
