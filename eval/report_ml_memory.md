# Évaluation en mémoire (même code que le detector, sans Kafka)

- Période de test : 2020-03-06 → 2020-06-21 | 259,335 transactions | 1,538 fraudes | événements en retard ignorés (toute la run) : 0

| Détection | Transactions alertées | Fraudes détectées | Précision | Rappel | Fausses alertes / 10 000 tx normales |
|---|---|---|---|---|---|
| VELOCITY | 0 | 0 | n/a | 0.0% | 0.0 |
| AMOUNT_OUTLIER | 724 | 132 | 18.2% | 8.6% | 23.0 |
| IMPOSSIBLE_TRAVEL | 3,585 | 96 | 2.7% | 6.2% | 135.3 |
| CARD_TESTING | 0 | 0 | n/a | 0.0% | 0.0 |
| ML_SCORE | 2,648 | 797 | 30.1% | 51.8% | 71.8 |
| **Règles seules (union)** | 4,289 | 214 | 5.0% | 13.9% | 158.1 |
| **Règles + ML (union)** | 6,425 | 837 | 13.0% | 54.4% | 216.8 |

**Cohérence avec l'entraînement (ML_SCORE seul)**
- Entraînement : PR-AUC 0.2125 | précision 0.301 | rappel 0.518
- En mémoire   : PR-AUC 0.2125 | précision 0.301 | rappel 0.518
- Écart        : PR-AUC +0.0000 | précision +0.000 | rappel +0.000 -> COHÉRENT (±0,01)
