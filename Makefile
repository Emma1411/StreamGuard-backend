
.PHONY: up down reset logs topics ps build restart

# Demarrer tous les services
up:
	docker compose up -d

# Arreter les services
down:
	docker compose down

# Supprimer les conteneurs et volumes
reset:
	docker compose down -v

# Afficher les logs en temps reel
logs:
	docker compose logs -f

# Creer/verifier les topics Kafka
topics:
	python -m core.repositories.kafka_admin

# Afficher les conteneurs
ps:
	docker compose ps

# Construire les images
build:
	docker compose build

# Redemarrer les services
restart:
	docker compose restart

schemas:
	python -m core.repositories.schema_registry

smoke:
	python -m scripts.smoke_test