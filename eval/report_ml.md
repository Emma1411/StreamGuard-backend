# Évaluation du modèle dans le pipeline (période de test uniquement)

- Période de test : 2020-03-06 → 2020-06-21 | 259,335 transactions | 1,538 fraudes (0.59%)
- Alertes uniques lues : 0 | seuil ML : 0.890

| Détection | Transactions alertées | Fraudes détectées | Précision | Rappel | Fausses alertes / 10 000 tx normales |
|---|---|---|---|---|---|
| VELOCITY | 0 | 0 | n/a | 0.0% | 0.0 |
| AMOUNT_OUTLIER | 0 | 0 | n/a | 0.0% | 0.0 |
| IMPOSSIBLE_TRAVEL | 0 | 0 | n/a | 0.0% | 0.0 |
| CARD_TESTING | 0 | 0 | n/a | 0.0% | 0.0 |
| ML_SCORE | 0 | 0 | n/a | 0.0% | 0.0 |
| **Règles seules (union)** | 0 | 0 | n/a | 0.0% | 0.0 |
| **Règles + ML (union)** | 0 | 0 | n/a | 0.0% | 0.0 |

**Cohérence entraînement / production (ML_SCORE seul)**
- Entraînement : précision 0.301, rappel 0.518, PR-AUC 0.212
- Pipeline      : précision 0.000, rappel 0.000
- Écart         : précision -0.301, rappel -0.518 -> ÉCART À EXPLIQUER
