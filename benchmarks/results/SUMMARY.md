# Résultats des benchmarks

Machine : Intel64 Family 6 Model 140 Stepping 1, GenuineIntel | 8 cœurs logiques | 16.5 Go | Windows-11-10.0.26200-SP0
Valeurs : médiane sur les répétitions. Le débit dépend de cette machine.

| Config | Rép. | partitions | validators | detectors | cible msg/s | producteur msg/s | validator msg/s | detector msg/s | alertes (n) | p50 ms | p95 ms | p99 ms | lag max detector | CPU detector % |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| rate-1000 | 2 | 6 | 2 | 1 | 1,000 | 1,000 | 499 | 505 | 48 | 374 | 547 | 608 | 60,443 | 15 |
| rate-10000 | 2 | 6 | 2 | 1 | 10,000 | 9,983 | 6,195 | 3,439 | 10,188 | 123,770 | 147,083 | 150,784 | 329,177 | 99 |
| rate-5000 | 2 | 6 | 2 | 1 | 5,000 | 4,999 | 4,999 | 3,915 | 551 | 19,200 | 26,100 | 26,562 | 129,932 | 101 |
