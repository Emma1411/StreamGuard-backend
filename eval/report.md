# Évaluation du detector

- Vérité terrain : `run-20261127-222933.jsonl` (364 transactions de fraude, 29 déclencheurs)
- Alertes uniques dans la fenêtre : 29 (lignes lues, tous fichiers : 1486)
- Paramètres de la run : 1000 msg/s demandés, 60 s, 200,000 comptes, fraudes 0.005
- Transactions normales : 59,634

| Règle | Attendues | VP | FN | FP (compte normal) | FP (compte fraude) | Précision | Rappel | FP / 10 000 tx normales |
|---|---|---|---|---|---|---|---|---|
| VELOCITY | 9 | 9 | 0 | 0 | 0 | 100.0% | 100.0% | 0.00 |
| AMOUNT_OUTLIER | 10 | 10 | 0 | 0 | 0 | 100.0% | 100.0% | 0.00 |
| IMPOSSIBLE_TRAVEL | 6 | 6 | 0 | 0 | 0 | 100.0% | 100.0% | 0.00 |
| CARD_TESTING | 4 | 4 | 0 | 0 | 0 | 100.0% | 100.0% | 0.00 |

Latence `detected_at − produced_at` (ms), toutes alertes de la fenêtre :
p50=474 | p95=760 | p99=803 | max=803
(elle inclut le lag si le pipeline n'a pas suivi le débit)
