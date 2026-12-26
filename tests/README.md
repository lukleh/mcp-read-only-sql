# Test Suite Organization

This test suite is organized by functionality to clearly test the core security features of the MCP Read-Only SQL Server.

## Core Functionality Tests

### Configuration & Setup
- **test_config_parser.py** - Tests YAML configuration parsing
- **test_connector_implementations.py** - Tests CLI vs Python connector implementations

### MCP Protocol
- **test_mcp_protocol.py** - Tests MCP server/client communication
- **test_mcp_server.py** - Tests MCP server functionality

### Database Connectivity
- **test_docker_connectivity.py** - Verifies Docker databases are accessible

## Security Tests

### End to end
- **test_e2e_read_only.py** - The main proof for guard changes: the real server process over MCP against the live databases, both implementations, direct and over SSH, with full state comparison. Add new bypasses here first and keep unit tests for parser edge cases

### Layer 1: Client-side statement policy
- **test_security_readonly.py** - Both implementations refuse INSERT, UPDATE, DELETE, DROP, CREATE, ALTER, TRUNCATE and more before connecting. Also checks the read-only flags they send
- **test_sql_guard_postgresql.py** - The PostgreSQL parse-tree allow-list: accepted shapes, refused statements and functions, `allowed_functions`
- **test_clickhouse_sql.py** - Native read commands, quoting, statement boundaries and output control
- **test_guard_paths.py** - Real CLI and Python reads, MCP file cleanup, before/after data and schema checks, computed fields and ClickHouse request settings

### Layer 2: Database-level read-only
- **test_security_readonly_integration.py** - Refusals by the Docker databases themselves, with the client-side guard bypassed, plus the guard's live checks

### Layer 3: Timeouts
- **test_limits.py** - Tests timeout enforcement and hard timeout behavior
  - Ensures long-running queries are terminated

### Managed result files
- **test_run_query_file_output.py** - Tests managed result-file creation
  - Ensures query results are written under the managed state directory with `0600` permissions

### Integration
- **test_security_layers.py** - Tests the layers working together

## Running Tests

```bash
# Run all tests: starts the Docker fixtures, runs pytest, tears them down
./run_tests.sh          # or: just test

# Run specific test categories
pytest tests/test_security_*.py tests/test_guard_paths.py tests/test_sql_guard_postgresql.py tests/test_clickhouse*.py
pytest tests/test_mcp_*.py       # All MCP protocol tests

# Keep the Docker fixtures running between pytest invocations
docker-compose --profile test up -d   # every service sits behind the "test" profile
docker cp mcp-ssh-bastion:/tmp/test_key /tmp/docker_test_key && chmod 600 /tmp/docker_test_key
pytest -m docker                      # Tests requiring Docker
docker-compose --profile test down

# Run everything on other database versions (CI does this every week)
TEST_POSTGRES_VERSION=15 TEST_CLICKHOUSE_VERSION=25.3 ./run_tests.sh

# Override the Docker-exposed host/ports when localhost is not correct
TEST_DOCKER_HOST=your-db-host TEST_SSH_HOST=your-ssh-host pytest -m docker
```

Docker-backed tests default to `localhost` plus the standard published ports.
You can override them when your Docker runtime exposes services elsewhere:
- `TEST_DOCKER_HOST` for PostgreSQL and ClickHouse direct connections
- `TEST_SSH_HOST` for SSH-tunnel tests
- `TEST_POSTGRES_PORT`, `TEST_CLICKHOUSE_PORT`, and `TEST_SSH_PORT` for nonstandard published ports
- `TEST_CLICKHOUSE_HTTP_PORT` for `run_tests.sh` preflight checks of ClickHouse's HTTP port

On macOS with Colima, if published container ports are not reachable from `localhost`,
enable a host-reachable VM address before running the Docker-backed suite:

```bash
colima start --network-address
```

## Test Markers

- `@pytest.mark.docker` - Requires Docker containers running
- `@pytest.mark.security` - Security-related tests
- `@pytest.mark.slow` - Tests that may take longer (timeouts)
- `@pytest.mark.integration` - Integration tests using real MCP protocol
