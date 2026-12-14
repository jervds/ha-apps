"""Market Tracker — Récupère les cours depuis Binance et les publie en MQTT Discovery."""

from datetime import datetime, timezone
import json
import os
import signal
import sys
import time

import paho.mqtt.client as mqtt
import requests

OPTIONS_PATH = "/data/options.json"
BINANCE_TICKER_URL = "https://api.binance.com/api/v3/ticker/24hr"

_running = True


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


def fetch_binance_ticker(symbol: str) -> dict:
    resp = requests.get(BINANCE_TICKER_URL, params={"symbol": symbol}, timeout=15)
    resp.raise_for_status()
    return resp.json()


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


def publish_symbol_discovery(client: mqtt.Client, symbol: str) -> tuple[str, str]:
    slug = symbol.lower()
    base_topic = f"market_tracker/{slug}"
    state_topic = f"{base_topic}/state"
    attrs_topic = f"{base_topic}/attributes"
    discovery_topic = f"homeassistant/sensor/market_tracker_{slug}/price/config"

    unit = infer_unit(symbol)
    payload = {
        "name": f"Binance {symbol}",
        "unique_id": f"market_tracker_binance_{slug}_price",
        "state_topic": state_topic,
        "json_attributes_topic": attrs_topic,
        "icon": infer_icon(symbol),
        "state_class": "measurement",
        "device": DEVICE_INFO,
    }
    if unit:
        payload["unit_of_measurement"] = unit

    client.publish(discovery_topic, json.dumps(payload), qos=1, retain=True)
    print(f"[INFO] MQTT Discovery publié sur {discovery_topic}", flush=True)
    return state_topic, attrs_topic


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
                state_topic, attrs_topic = topics[sym]
                try:
                    data = fetch_binance_ticker(sym)
                    price = format_price(float(data["lastPrice"]))
                    attrs = {
                        "symbol": sym,
                        "price_change_percent_24h": round(float(data["priceChangePercent"]), 2),
                        "high_24h": format_price(float(data["highPrice"])),
                        "low_24h": format_price(float(data["lowPrice"])),
                        "volume_24h": round(float(data["volume"]), 4),
                        "source": "binance",
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                    }
                    client.publish(state_topic, str(price), qos=1, retain=True)
                    client.publish(attrs_topic, json.dumps(attrs), qos=1, retain=True)
                    print(
                        f"[INFO] {sym} = {price} (24h: {attrs['price_change_percent_24h']}%)",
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
