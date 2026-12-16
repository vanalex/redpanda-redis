# Streaming vector search with Redpanda and Redis

Python publishes UTF-8 text chunks to Redpanda. Redpanda Connect embeds each chunk in a branch and writes the enriched document with JSON.SET. Redis 8 indexes the vectors using HNSW and cosine distance. The Python CLI retrieves three matches and optionally asks OpenAI to answer with sources.

## Try it locally

Use Docker Compose v2 with Linux containers. Run from this directory. The first build downloads images and Python dependencies. No host ports are exposed.

```sh
docker compose up -d --build
docker compose run --rm cli smoke
docker compose run --rm cli search "Iceberg compaction"
```

Expect redis.txt to rank first in the smoke test and iceberg.txt for the second query. Lower distances are better. The default mock server uses deterministic word hashing, so this mode tests plumbing and word overlap only. Keep the sample files for the smoke test.

## Enable semantic search and answers

Stop the stack with docker compose down. Copy .env.example to .env and fill in OPENAI_API_KEY. Keep the other values together. The shell can override .env values. Never commit credentials. OpenAI mode sends text chunks and queries to OpenAI, and sends retrieved excerpts for answers. API charges apply.

```sh
docker compose up -d --build
docker compose run --rm cli ingest
docker compose run --rm cli search "How do I consolidate tiny files?"
docker compose run --rm cli ask "How can consumers recover after failure?"
```

Local and OpenAI modes use separate topics, key prefixes and indexes. Both use 1536 dimensions. Return to local mode by moving .env aside and restarting the stack.

## Add data and inspect the pipeline

Place short UTF-8 .txt files in data and run ingest again. Files are split every 1200 characters. Filename and chunk position determine the key. Replay overwrites that key. Ingestion embeds every chunk again, even if unchanged. Removing or shortening files leaves stale chunks. The ingest check verifies stored text and can match previously indexed content. Search indexing can lag writes.

```sh
docker compose logs --tail 80 connect setup
docker compose exec redis redis-cli FT.INFO idx:local
docker compose exec broker rpk topic list -X brokers=broker:9092
docker compose down
```

Use idx:openai for the live index. Setup should exit with code 0. Failed pipeline messages are rejected for redelivery. A permanently invalid event may stall progress. Check the Connect logs before retrying. This is a single-node development demo with no production authentication, dead-letter queue or automatic deletion handling. The named volumes survive normal shutdown. Only use docker compose down -v if you intend to delete the demo event log and Redis data.

## Stream live Wikipedia edits

The optional connect-wiki service reads the free Wikimedia EventStreams feed (Server-Sent Events, no key). It keeps human edits and new articles on English Wikipedia, fetches each page summary from the REST API and publishes it to the same topic. The main pipeline embeds and indexes it unchanged. Each article is one document, so new edits overwrite it.

```sh
docker compose --profile wiki up -d
docker compose run --rm cli search "rugby union player"
docker compose exec redis redis-cli FT.SEARCH idx:local '@source:{wikipedia}' RETURN 1 text
```

WIKI_INTERVAL (default 2s) caps how many articles go through per second. In OpenAI mode every article costs one embedding call. WIKI sets the wiki (default enwiki). Set WIKI_USER_AGENT to something that identifies you, as Wikimedia's User-Agent policy asks. Stop it with docker compose stop connect-wiki.

## Tests and references

Run python3 -m unittest -v with Python 3.12 for offline tests. The Docker smoke test exercises the actual broker, Connect and Redis.

Original implementation for this package, inspired by [Redpanda Labs](https://github.com/redpanda-data/redpanda-labs/tree/main/connect-plugins/processor/embeddings/openai). See [Connect branches](https://docs.redpanda.com/connect/components/processors/branch/) and [Redis vectors](https://redis.io/docs/latest/develop/ai/search-and-query/vectors/).
