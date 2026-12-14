# ha-apps

Dépôt d'applications (add-ons) Home Assistant personnalisées.

## Applications disponibles

- [**Market Tracker**](./market-tracker/) : récupération périodique des cours crypto depuis l'API publique Binance et publication vers Home Assistant via **MQTT Discovery**.
- [**Mazout Tracker**](./mazout-tracker/) : suivi quotidien des prix du mazout de chauffage (€/L) chez Lurquin, Jasmin et Groupasol et publication vers Home Assistant via **MQTT Discovery**.

## Installation dans Home Assistant

1. Aller dans **Paramètres → Modules complémentaires (Apps) → Boutique des modules complémentaires → ⋮ → Dépôts**.
2. Ajouter l'URL : `https://github.com/jervds/ha-apps`
3. Installer **Market Tracker**, configurer la liste des symboles (ex. `BTCEUR`, `ETHEUR`) et l'intervalle (par défaut `15` minutes), puis démarrer.
