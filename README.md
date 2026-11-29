# StreamGuard

> Détection de fraude bancaire en temps réel sur Apache Kafka, sans base de données applicative.

## Description

StreamGuard est un projet d'ingénierie de données en temps réel. Il simule un flux de transactions bancaires, le valide, détecte les comportements suspects avec des règles à état et un modèle statistique, puis diffuse les alertes en direct.

Kafka y est la source de vérité : aucune base de données ne stocke les données applicatives. Le projet met en scène ce qui rend un pipeline de streaming fiable (exactly-once, reprise après panne, dead-letter queue, évolution de schéma, rejeu) et il mesure ce qu'il affirme : débit, latence, précision et rappel.

Les données sont synthétiques : un simulateur qui injecte des fraudes avec vérité terrain, et le jeu public Sparkov. Aucun identifiant de compte n'est manipulé en clair : il est haché (SHA-256 salé) avant publication.


## Caractéristiques principales

- Pipeline de bout en bout : simulateur, validation avec DLQ, détection à état, alertes diffusées en SSE
- Traitement exactly-once (transactions Kafka), état RocksDB reconstruit depuis un topic changelog
- Quatre règles de détection (vélocité, montant anormal, voyage impossible, card testing) paramétrées dans un fichier YAML, et un modèle de régression logistique optionnel
- Contrats Avro avec Schema Registry (compatibilité `BACKWARD`, vérifiée dans les deux sens)
- Six scripts de panne avec rapports JSON (cinq exécutés, voir « Limites connues »)
- Observabilité : Prometheus, Grafana, kafka-exporter
- Rapport nocturne Airflow + PySpark (Parquet) avec contrôle qualité
- API REST et flux SSE avec reprise (`Last-Event-ID`)
- Dashboard React (en cours)
- 102 tests unitaires et de contrat, 5 tests d'intégration contre un Kafka réel

Aucune base de données applicative n'est nécessaire. Restent l'état embarqué des state stores (RocksDB, reconstruit depuis les topics changelog) et la base de métadonnées interne d'Airflow.

## Stack technique

| Composant | Technologie |
|---|---|
| Langages | Python 3.12 (services) |
| Broker | Apache Kafka 3.8 (mode KRaft) |
| Contrats de données | Avro, Confluent Schema Registry 7.7 |
| Traitement de flux | Quix Streams 3.28 (exactly-once, state stores RocksDB) |
| Clients Kafka | confluent-kafka 2.6, aiokafka 0.12 |
| API | FastAPI 0.115, Server-Sent Events, Pydantic 2.9 |
| Modèle de détection | scikit-learn (entraînement hors ligne), export JSON |
| Orchestration | Apache Airflow 2.10 |
| Traitement batch | PySpark 3.5 |
| Observabilité | Prometheus, Grafana, kafka-exporter |
| Tests | pytest |
| Qualité du code | ruff, ESLint |
| Conteneurisation | Docker, Docker Compose |
| CI/CD | GitHub Actions (workflow défini, pas encore exécuté sur GitHub) |
| Exécution | Locale, par Docker Compose |

## Architecture technique

```
Simulateur / Rejeu Sparkov         producer idempotent, acks=all, clé = account_id (haché)
            │
            ▼
   [transactions.raw] ──► VALIDATOR ──► [transactions.valid] ──► DETECTOR ──► [alerts]
                              │            (exactly-once)        (exactly-once)  └─► [account.profile] (compacté)
                              └──► [transactions.dlq]
                                   payload original + en-têtes de diagnostic

Groupes de consommateurs indépendants
  sg-sink       lit alerts + dlq ───► fichiers JSONL (par heure) ──► Airflow + PySpark ──► rapport Parquet
  sg-metrics    lit valid + alerts ─► Prometheus ──► Grafana
  sg-dashboard  lit alerts ─────────► API FastAPI (REST + SSE) ──► Dashboard React
                lit account.profile ► table en mémoire (profil du compte)
```

| Topic | Partitions | Rôle |
|---|---|---|
| `transactions.raw` | 6 | transactions brutes, clé = `account_id` |
| `transactions.valid` | 6 | transactions validées |
| `transactions.dlq` | 1 | rejets, payload inchangé, 14 jours |
| `account.profile` | 6 | vue publique du profil (`cleanup.policy=compact`) |
| `alerts` | 3 | alertes, `alert_id` déterministe, 14 jours |

## Concepts démontrés

| Concept | Où | Preuve |
|---|---|---|
| Exactly-once, reprise d'état | `validator/`, `detector/` | `chaos/kill_detector.py` |
| Dead-letter queue, payload inchangé | `validator/` | `chaos/poison_message.py` |
| Évolution de schéma | `schemas/` | `chaos/schema_evolution.py`, `tests/contracts/` |
| Topic compacté utilisé comme table | `account.profile` | `api/repositories/profile_table.py` |
| Rejeu avec un nouveau groupe | `chaos/replay_rules_v2.py` | règles v1 contre v2 |
| Événements en retard (grace period 30 s) | `detector/middlewares/` | `scripts/late_events_check.py`, tests unitaires |
| Rafale | `chaos/burst.py` | lag et conservation des messages |

## Résultats mesurés

Machine unique : Intel 8 cœurs logiques, 16,5 Go de RAM, Windows 11. Kafka, les applications et le simulateur partagent les mêmes cœurs : les débits en dépendent. Rapports dans `benchmarks/results/`.

### Fiabilité

| Test | Résultat |
|---|---|
| Kill du detector en pleine transaction, état local détruit | 4 exécutions, alertes identiques à l'exécution sans panne (423, 212, 423, 211), **0 doublon, 0 perte**. Entre 6 et 17 écritures non validées, isolées par `read_committed`. Reprise observée : 47 à 51 s |
| 3 messages corrompus au milieu de 2 000 valides (même partition) | 3 en DLQ (`SCHEMA_ERROR`, payload inchangé), 2 000 traités : la partition n'est pas bloquée |
| Évolution de schéma | v2 (champ nullable avec défaut) acceptée, schéma cassant refusé. 1 000 messages v2 lus par le validator v1 sans erreur |
| Rafale ×10 (500 → 5 000 msg/s pendant 30 s) | Aucun message perdu (209 997 en `raw` = `valid` + `dlq`). Pic de lag du validator de 3 125 à 7 539 selon la run |
| Événements en retard | 5 événements antérieurs de 90 s : `late_events_total` +5, aucune alerte |
| Rejeu avec règles corrigées (`velocity.max_tx` 5 → 4) | Nouveau groupe lisant depuis le début : 212 → 364 alertes, uniquement sur `VELOCITY` |

### Détection

**Scénarios injectés** (1 000 msg/s, 60 s, 59 634 transactions normales) : 29 déclencheurs sur 29 détectés, aucune fausse alerte. Ce résultat vérifie la cohérence entre l'implémentation et ses scénarios, écrits sur les mêmes seuils. Il ne mesure pas la qualité des règles.

**Jeu public Sparkov**, période de test 2020-03-06 → 2020-06-21 (259 335 transactions, 1 538 fraudes, 0,59 %). Séparation temporelle stricte (70 % / 10 % / 20 %), seuil choisi sur la validation :

| Détection | Précision | Rappel | Fausses alertes / 10 000 tx |
|---|---|---|---|
| `AMOUNT_OUTLIER` | 18,2 % | 8,6 % | 23,0 |
| `IMPOSSIBLE_TRAVEL` | 2,7 % | 6,2 % | 135,3 |
| `VELOCITY`, `CARD_TESTING` | aucune alerte | 0 % | 0 |
| Modèle (régression logistique, PR-AUC 0,2125) | 30,1 % | 51,8 % | 71,8 |
| Règles seules (union) | 5,0 % | 13,9 % | 158,1 |
| Règles + modèle (union) | 13,0 % | 54,4 % | 216,8 |

Les règles de comportement supposent des rafales et une continuité physique que ce jeu synthétique (1 000 cartes) ne produit pas. Elles ajoutent 40 fraudes au modèle seul au prix de 3 737 fausses alertes de plus. Le score calculé par le code du detector reproduit exactement l'entraînement (PR-AUC 0,2125 des deux côtés, vérifié en mémoire par `scripts/ml_parity_check.py`). Le modèle est désactivé par défaut.

### Débit et latence

Configuration : 6 partitions, 2 instances du validator, 1 instance du detector, `linger.ms=10`, `batch.size=65536`, 120 s dont 20 s d'échauffement exclues, 2 exécutions (moyenne).

| Débit cible | Producteur | Validator | Detector | CPU du detector | Lag max du detector |
|---|---|---|---|---|---|
| 5 000 msg/s | 4 999 | 4 999 | 3 915 | 101 % d'un cœur | 129 932 |
| 10 000 msg/s | 9 983 | 6 195 | 3 439 | 99 % d'un cœur | 329 177 |

<!-- BENCH-1000 : ajoute ici la ligne à 1 000 msg/s après la nouvelle mesure (3 exécutions) -->

Sur cette machine, une instance du detector sature un cœur vers 3 400 à 3 900 msg/s. Le lag maximal mesuré correspond à l'écart cumulé entre le débit cible et le débit soutenu. Au-delà de cette capacité, la latence d'alerte mesure l'attente dans la file (p50 de 19 s à 5 000 msg/s), pas le coût du traitement. La montée en charge se fait par partitions et instances.

Latence d'une alerte en dessous de la capacité (`detected_at − produced_at`) : p50 de 316 à 474 ms et p99 de 564 à 1 342 ms selon la run (de 17 à 485 alertes par mesure). Elle inclut l'intervalle de commit de l'exactly-once (0,5 s par étage, voir l'ADR 0009). Le lag affiché a un plancher d'environ `débit × 0,5 s` : ce n'est pas du retard.

### Orchestration

DAG `nightly_report` : capteur sur les fichiers du sink, job PySpark (alertes par règle, comptes les plus touchés, latences), rapport Parquet, contrôle qualité (taux de DLQ, lag du detector, règles muettes). Une exécution réussie documentée.

## Démarrage rapide

Prérequis : Docker, Python 3.12+, `make`, Node 20+ pour le dashboard.

```bash
cp .env.example .env
make demo
```

| Service | URL |
|---|---|
| Kafka UI | http://localhost:8080 |
| API | http://localhost:8000/docs |
| Flux d'alertes (SSE) | http://localhost:8000/stream/alerts |
| Grafana | http://localhost:3000 |

Commandes utiles :

| Commande | Rôle |
|---|---|
| `make test`, `make test-int`, `make lint` | tests unitaires, d'intégration, lint |
| `make check-api`, `make check-validator`, `make check-detector` | vérifications de bout en bout |
| `make chaos-kill-detector`, `make chaos-poison`, `make chaos-schema`, `make chaos-burst` | tests de panne |
| `make bench-quick`, `make bench-summary` | benchmarks |
| `make up-ml`, `make replay-full`, `make eval-ml` | modèle sur le jeu Sparkov |
| `make reset` | repartir d'un état vide |

