.PHONY: setup up migrate capture pipeline dashboard ps logs down nuke topics ch tail-chat replay keepawake

DC = docker compose

setup:  ## create .env with generated secrets (won't overwrite)
	@test -f .env && echo ".env already exists, leaving it alone" || ( \
	  cp .env.example .env && \
	  sed -i '' "s|^PII_SALT=.*|PII_SALT=$$(openssl rand -hex 32)|" .env && \
	  sed -i '' "s|^CLICKHOUSE_ADMIN_PASSWORD=.*|CLICKHOUSE_ADMIN_PASSWORD=$$(openssl rand -hex 16)|" .env && \
	  sed -i '' "s|^CLICKHOUSE_ANALYST_PASSWORD=.*|CLICKHOUSE_ANALYST_PASSWORD=$$(openssl rand -hex 16)|" .env && \
	  sed -i '' "s|^CLICKHOUSE_PUBLIC_PASSWORD=.*|CLICKHOUSE_PUBLIC_PASSWORD=$$(openssl rand -hex 16)|" .env && \
	  echo "created .env: now add your TWITCH_CLIENT_ID / TWITCH_CLIENT_SECRET" )

up:  ## kafka, karapace, clickhouse
	$(DC) up -d --build kafka topic-init karapace clickhouse

migrate:  ## apply ClickHouse migrations to an existing volume (idempotent, keeps data)
	$(DC) exec clickhouse bash /docker-entrypoint-initdb.d/003_kick.sh
	$(DC) exec clickhouse bash /docker-entrypoint-initdb.d/004_low_latency_chat.sh

capture:  ## producers + parquet archiver (START THIS BEFORE LAUNCH)
	$(DC) --profile capture up -d --build

pipeline:  ## PySpark streaming job, UI on http://localhost:4040 (idempotent)
	$(DC) --profile pipeline up -d --build spark

dashboard:  ## Taipy on http://localhost:8501
	$(DC) --profile dashboard up -d --build dashboard

ps:
	$(DC) --profile capture --profile pipeline --profile dashboard ps

logs:  ## e.g. make logs s=twitch-chat (or s=spark)
	$(DC) --profile capture --profile pipeline --profile dashboard logs -f --tail=100 $(s)

down:  ## stop everything, KEEP data
	$(DC) --profile capture --profile dashboard --profile pipeline down

nuke:  ## stop everything and DELETE kafka/clickhouse/spark volumes (archive in ./data is kept)
	@read -p "Delete Kafka + ClickHouse + Spark checkpoint volumes? Type 'yes': " a && [ "$$a" = yes ]
	$(DC) --profile capture --profile dashboard --profile pipeline down -v

topics:
	$(DC) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe | grep -v '^\s*Topic:.*Partition:'

ch:  ## clickhouse client as admin
	$(DC) exec clickhouse bash -c 'clickhouse client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" -d pulse'

tail-chat:  ## peek at the masked chat stream
	$(DC) exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic pii.twitch.chat --max-messages 10

replay:  ## load test, e.g. make replay args="--topic raw.twitch.chat --speed 10"
	$(DC) run --rm archiver python -m scripts.replay $(args)

keepawake:  ## stop the Mac sleeping while capturing (Ctrl-C to end)
	caffeinate -dimsu
