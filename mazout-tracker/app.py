"""Mazout Tracker — Récupère les prix du mazout (€/L) chez Lurquin, Jasmin et Groupasol et les publie en MQTT Discovery."""

from dataclasses import dataclass
from datetime import datetime, timezone
import html as html_lib
import json
import os
import re
import signal
import sys
import time

import paho.mqtt.client as mqtt
import requests

OPTIONS_PATH = "/data/options.json"
LURQUIN_URL = "https://www.mazout-lurquin.be/livreur-mazout.php"
JASMIN_URL = "https://mazout-jasmin.be/produits/mazout/"
JASMIN_AJAX_URL = "https://mazout-jasmin.be/wp-admin/admin-ajax.php"
DEFAULT_GROUPASOL_URL = (
    "https://groupasol.com/fr/prix/Mazout/Belgique/Province%20du%20Hainaut/7100/Haine-Saint-Paul"
    "?country=BE&field_product_type_value=oil_be&field_minimum_quantity_value=2000"
    "&field_unit_value=All&field_product_subtype_value=oil_be_standard"
    "&field_campaign_target_id=&maximum_quantity=1000"
)
REQUEST_TIMEOUT = 20
USER_AGENT = "Mozilla/5.0 (compatible; HomeAssistant-MazoutTracker/0.2)"

_running = True


@dataclass(frozen=True)
class MazoutQuote:
    """Représente un relevé de prix de mazout."""

    supplier_slug: str
    supplier_name: str
    product: str
    quantity_liters: int
    total_eur: float
    unit_eur_per_l: float
    url: str
    extra_attrs: dict


def _handle_signal(signum, _frame):
    global _running
    print(f"[INFO] Signal {signum} reçu, arrêt en cours...", flush=True)
    _running = False


def load_options() -> dict:
    """Charge les options de l'add-on Home Assistant."""
    with open(OPTIONS_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def _http_session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})
    return session


def _parse_be_eur(html_fragment: str) -> float:
    """Convertit un montant belge/français (ex: '2.399' ou '1,1995') en float."""
    text = re.sub(r"<[^>]+>", "", html_fragment)
    text = html_lib.unescape(text).replace("€", "").replace("\xa0", "").replace(" ", "").strip()
    if "," in text:
        text = text.replace(".", "").replace(",", ".")
    elif text.count(".") == 1 and len(text.split(".")[1]) == 3:
        # Format millier sans décimales (ex: "2.399")
        text = text.replace(".", "")
    return float(text)


def fetch_lurquin_price(quantity_liters: int = 2000) -> MazoutQuote:
    """Récupère le prix du Gasoil de chauffage 10ppm chez Lurquin."""
    with _http_session() as session:
        resp = session.get(LURQUIN_URL, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        page_html = resp.text

    section_match = re.search(
        r"<b>\s*Gasoil de chauffage 10ppm\s*</b>\s*<ul[^>]*class=[\"']ul_prix[\"'][^>]*>(.*?)</ul>",
        page_html,
        re.IGNORECASE | re.DOTALL,
    )
    if not section_match:
        raise ValueError("Bloc 'Gasoil de chauffage 10ppm' introuvable sur la page Lurquin")

    price_match = re.search(
        rf"{quantity_liters}\s*L\s*<span>\s*([\d.,]+)\s*€",
        section_match.group(1),
        re.IGNORECASE,
    )
    if not price_match:
        raise ValueError(f"Tarif pour {quantity_liters} L introuvable chez Lurquin")

    total_eur = round(float(price_match.group(1).replace(",", ".")), 2)
    unit_eur = round(total_eur / quantity_liters, 4)
    return MazoutQuote(
        supplier_slug="lurquin",
        supplier_name="Lurquin",
        product="Gasoil de chauffage 10ppm",
        quantity_liters=quantity_liters,
        total_eur=total_eur,
        unit_eur_per_l=unit_eur,
        url=LURQUIN_URL,
        extra_attrs={},
    )


def fetch_jasmin_price(quantity_liters: int = 2000, postcode: str = "7130") -> MazoutQuote:
    """Récupère le prix du Gasoil 10PPM chez Jasmin via le configurateur WooCommerce."""
    with _http_session() as session:
        resp = session.get(JASMIN_URL, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        page_html = resp.text

        nonce_match = re.search(r'"nonce"\s*:\s*"([a-f0-9]+)"', page_html)
        cat_match = re.search(r'data-category-id="(\d+)"', page_html)
        product_match = re.search(
            r'data-product-id="(\d+)".*?<strong>\s*Gasoil 10PPM\s*</strong>',
            page_html,
            re.IGNORECASE | re.DOTALL,
        )
        if not (nonce_match and cat_match and product_match):
            raise ValueError("Paramètres du configurateur Jasmin introuvables (nonce/category/product)")

        product_id = product_match.group(1)
        payload = {
            "action": "bbs_pd_preview_configurator",
            "nonce": nonce_match.group(1),
            "postcode": postcode,
            "category_id": cat_match.group(1),
            "min_qty": 500,
            "step": 100,
            "items[0][product_id]": product_id,
            "items[0][quantity]": quantity_liters,
        }
        ajax_resp = session.post(JASMIN_AJAX_URL, data=payload, timeout=REQUEST_TIMEOUT)
        ajax_resp.raise_for_status()
        body = ajax_resp.json()

    if not body.get("success"):
        raise ValueError(f"Erreur API Jasmin: {body}")

    prices = body.get("data", {}).get("prices", {})
    product_price = prices.get(product_id)
    if not product_price or "total" not in product_price:
        raise ValueError(f"Prix introuvable pour product_id={product_id} dans la réponse Jasmin")

    total_eur = round(_parse_be_eur(product_price["total"]), 2)
    unit_eur = (
        round(_parse_be_eur(product_price["unit"]), 4)
        if "unit" in product_price
        else round(total_eur / quantity_liters, 4)
    )
    return MazoutQuote(
        supplier_slug="jasmin",
        supplier_name="Jasmin",
        product="Gasoil 10PPM",
        quantity_liters=quantity_liters,
        total_eur=total_eur,
        unit_eur_per_l=unit_eur,
        url=JASMIN_URL,
        extra_attrs={"postcode": postcode},
    )


def fetch_groupasol_price(url: str = DEFAULT_GROUPASOL_URL, quantity_liters: int = 2000) -> MazoutQuote:
    """Récupère le meilleur prix au litre sur Groupasol (offres locales en priorité)."""
    with _http_session() as session:
        resp = session.get(url, timeout=REQUEST_TIMEOUT)
        resp.raise_for_status()
        page_text = html_lib.unescape(resp.text)

    offer_blocks = re.findall(r'class="price-wrapper[^"]*">.{0,400}', page_text, re.S)
    offer_unit_prices = []
    for block in offer_blocks:
        clean_block = re.sub(r"<[^>]+>", " ", block)
        m = re.search(r"([\d.,]+)[\s\xa0]*€/litre", clean_block, re.IGNORECASE)
        if m:
            offer_unit_prices.append(float(m.group(1).replace(",", ".")))

    if offer_unit_prices:
        unit_eur = round(min(offer_unit_prices), 4)
    else:
        match = re.search(
            r"Meilleur prix Groupasol.*?soit[\s\xa0]+([\d.,]+)[\s\xa0]*€/L",
            page_text,
            re.IGNORECASE | re.DOTALL,
        )
        if not match:
            raise ValueError("Prix Groupasol (€/L) introuvable sur la page")
        unit_eur = round(float(match.group(1).replace(",", ".")), 4)

    total_eur = round(unit_eur * quantity_liters, 2)
    return MazoutQuote(
        supplier_slug="groupasol",
        supplier_name="Groupasol",
        product="Mazout standard (H0)",
        quantity_liters=quantity_liters,
        total_eur=total_eur,
        unit_eur_per_l=unit_eur,
        url=url,
        extra_attrs={},
    )


def connect_mqtt(host: str, port: int, username: str, password: str) -> mqtt.Client:
    """Connecte le client MQTT."""
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="ha_mazout_tracker")
    if username:
        client.username_pw_set(username, password or None)
    client.connect(host, port, keepalive=60)
    client.loop_start()
    return client


def clear_legacy_discovery(client: mqtt.Client) -> None:
    """Supprime les anciennes entités 2000L (EUR) si présentes."""
    for slug in ("lurquin", "jasmin"):
        client.publish(f"homeassistant/sensor/mazout_tracker_{slug}/price/config", "", qos=1, retain=True)


def publish_discovery(client: mqtt.Client, supplier_slug: str, supplier_name: str) -> tuple[str, str]:
    """Publie la configuration MQTT Discovery (€/L) pour un fournisseur."""
    base_topic = f"mazout_tracker/{supplier_slug}"
    state_topic = f"{base_topic}/unit_state"
    attrs_topic = f"{base_topic}/unit_attributes"
    discovery_topic = f"homeassistant/sensor/mazout_tracker_{supplier_slug}/unit_price/config"

    payload = {
        "name": f"Mazout {supplier_name}",
        "unique_id": f"mazout_tracker_{supplier_slug}_unit_price",
        "state_topic": state_topic,
        "json_attributes_topic": attrs_topic,
        "unit_of_measurement": "EUR/L",
        "state_class": "measurement",
        "suggested_display_precision": 4,
        "icon": "mdi:barrel",
        "device": {
            "identifiers": ["mazout_tracker"],
            "name": "Mazout Tracker",
            "manufacturer": "jervds",
            "model": "Web Scraper -> MQTT",
        },
    }

    client.publish(discovery_topic, json.dumps(payload), qos=1, retain=True)
    print(f"[INFO] MQTT Discovery publié sur {discovery_topic}", flush=True)
    return state_topic, attrs_topic


def publish_quote(client: mqtt.Client, state_topic: str, attrs_topic: str, quote: MazoutQuote) -> None:
    """Publie le prix au litre et les attributs d'un fournisseur sur MQTT."""
    attrs = {
        "supplier": quote.supplier_name,
        "product": quote.product,
        "quantity_liters": quote.quantity_liters,
        "total_eur": quote.total_eur,
        "unit_price_eur_per_l": quote.unit_eur_per_l,
        "url": quote.url,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        **quote.extra_attrs,
    }
    client.publish(state_topic, f"{quote.unit_eur_per_l:.4f}", qos=1, retain=True)
    client.publish(attrs_topic, json.dumps(attrs), qos=1, retain=True)
    print(
        f"[INFO] {quote.supplier_name} = {quote.unit_eur_per_l:.4f} EUR/L "
        f"({quote.quantity_liters}L: {quote.total_eur:.2f} EUR)",
        flush=True,
    )


def main() -> int:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    options = load_options()
    quantity_liters = max(500, int(options.get("quantity_liters", 2000)))
    postcode = str(options.get("postcode", "7130")).strip() or "7130"
    groupasol_url = str(options.get("groupasol_url", DEFAULT_GROUPASOL_URL)).strip() or DEFAULT_GROUPASOL_URL
    interval_hours = max(1, int(options.get("interval_hours", 24)))
    interval_seconds = interval_hours * 3600

    mqtt_host = os.environ.get("MQTT_HOST", "core-mosquitto")
    mqtt_port = int(os.environ.get("MQTT_PORT", "1883") or "1883")
    mqtt_user = os.environ.get("MQTT_USER", "")
    mqtt_pass = os.environ.get("MQTT_PASS", "")

    print(
        f"[INFO] Configuration: quantity={quantity_liters}L, postcode={postcode}, "
        f"interval={interval_hours}h, mqtt={mqtt_host}:{mqtt_port}",
        flush=True,
    )

    client = connect_mqtt(mqtt_host, mqtt_port, mqtt_user, mqtt_pass)
    clear_legacy_discovery(client)
    topics = {
        "lurquin": publish_discovery(client, "lurquin", "Lurquin"),
        "jasmin": publish_discovery(client, "jasmin", "Jasmin"),
        "groupasol": publish_discovery(client, "groupasol", "Groupasol"),
    }

    fetchers = {
        "lurquin": lambda: fetch_lurquin_price(quantity_liters),
        "jasmin": lambda: fetch_jasmin_price(quantity_liters, postcode),
        "groupasol": lambda: fetch_groupasol_price(groupasol_url, quantity_liters),
    }

    try:
        while _running:
            for slug, fetcher in fetchers.items():
                try:
                    quote = fetcher()
                    state_topic, attrs_topic = topics[slug]
                    publish_quote(client, state_topic, attrs_topic, quote)
                except Exception as err:
                    print(f"[ERROR] Échec récupération/publication {slug}: {err}", flush=True)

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
