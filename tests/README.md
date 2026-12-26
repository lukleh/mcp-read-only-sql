# Tests

```bash
uv sync --extra dev
./run_tests.sh  # starts the databases in Docker, runs everything, stops them
```

You need Docker, `nc`, `psql`, `clickhouse-client` and `sshpass`. Tests of the `cli` implementation are skipped
when its client is missing.

`test_e2e_read_only.py` is the main proof for changes to the read-only checks: it runs the real server
over MCP against the real databases and compares their state before and after. Add new bypasses there
first, and keep unit tests for edge cases of the parsers.

To keep the databases running between test runs:

```bash
docker-compose --profile test up -d
docker cp mcp-ssh-bastion:/tmp/test_key /tmp/docker_test_key && chmod 600 /tmp/docker_test_key
uv run pytest -m docker
docker-compose --profile test down
```

CI runs the suite on other database versions every week. To do the same:

```bash
TEST_POSTGRES_VERSION=15 TEST_CLICKHOUSE_VERSION=25.3 ./run_tests.sh
```

If Docker does not publish its ports on `localhost`, set `TEST_DOCKER_HOST` and `TEST_SSH_HOST`. With
Colima on macOS, `colima start --network-address` gives the VM an address the Mac can reach. The top of
`run_tests.sh` lists the variables for other ports.
