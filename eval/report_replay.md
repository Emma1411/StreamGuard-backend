# Évaluation du rejeu (jeu public Sparkov)

- Source : `fraudTrain.csv` | 100,000 transactions | 990 fraudes (0.99%)
- Alertes uniques dans la fenêtre : 1,245

| Règle | Alertes | Sur fraude | Précision | Fraudes détectées | Rappel |
|---|---|---|---|---|---|
| AMOUNT_OUTLIER | 189 | 23 | 12.2% | 23 | 2.3% |
| IMPOSSIBLE_TRAVEL | 1,056 | 39 | 3.7% | 39 | 3.9% |

**Toutes règles confondues (niveau transaction)**
- Rappel : 6.2% (61 / 990)
- Précision : 4.9%
- Fausses alertes : 119.3 pour 10 000 transactions normales

Les motifs de fraude du jeu sont propres à son générateur : un rappel faible pour les règles de vélocité, de voyage impossible ou de card testing est attendu et doit être dit tel quel.
