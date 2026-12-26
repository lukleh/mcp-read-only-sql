# Tests

```bash
./run_tests.sh  # starts the databases in Docker, runs everything, stops them
```

`test_e2e_read_only.py` is the main proof for changes to the read-only checks: it runs the real server
over MCP against the real databases and compares their state before and after. Add new bypasses there
first, and keep unit tests for edge cases of the parsers.

To keep the databases running between test runs:

```bash
docker-compose --profile test up -d
docker cp mcp-ssh-bastion:/tmp/test_key /tmp/docker_test_key && chmod 600 /tmp/docker_test_key
pytest -m docker
docker-compose --profile test down
```

CI runs the suite on other database versions every week. To do the same:

```bash
TEST_POSTGRES_VERSION=15 TEST_CLICKHOUSE_VERSION=25.3 ./run_tests.sh
```

If Docker does not publish its ports on `localhost`, set `TEST_DOCKER_HOST` and `TEST_SSH_HOST`. With
Colima on macOS, `colima start --network-address` gives the VM an address the Mac can reach. For other
port numbers, set `TEST_POSTGRES_PORT`, `TEST_CLICKHOUSE_PORT`, `TEST_CLICKHOUSE_HTTP_PORT` and
`TEST_SSH_PORT`.
