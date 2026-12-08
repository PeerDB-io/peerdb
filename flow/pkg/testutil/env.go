package testutil

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/joho/godotenv"
	"github.com/stretchr/testify/require"
)

const timeZoneEnvKey = "TZ"

var loadedEnv sync.Once

func forceTimeZone(tzString string) error {
	location, err := time.LoadLocation(tzString)
	if err != nil {
		return err
	}
	time.Local = location
	return nil
}

// LoadEnv walks up from the current directory until the project root
// is found and loads the .env file if it exists.
// After the first call, subsequent calls to LoadEnv are no-ops.
func LoadEnv() {
	loadedEnv.Do(func() {
		loadEnvOnce()
	})
}

func loadEnvOnce() {
	ctx := context.Background()
	dir, err := os.Getwd()
	if err != nil {
		slog.ErrorContext(ctx, "LoadEnv: failed to get working directory", "error", err)
		return
	}

	slog.InfoContext(ctx, "LoadEnv: starting search", "cwd", dir)

	var lastVisited string

	rootReached := false

	for !rootReached {
		envPath := filepath.Join(dir, ".env")
		if _, err := os.Stat(envPath); err == nil && filepath.Base(lastVisited) == "flow" {
			slog.InfoContext(ctx, "LoadEnv: found .env", "path", envPath)
			if err := godotenv.Load(envPath); err != nil {
				slog.ErrorContext(ctx, "LoadEnv: failed to load .env", "path", envPath, "error", err)
			}

			maybeForcedTZ := os.Getenv(timeZoneEnvKey)

			if maybeForcedTZ != "" {
				slog.InfoContext(ctx, "LoadEnv: attempting to force time zone from environment variable",
					"key", timeZoneEnvKey, "forced_value", maybeForcedTZ)
				if err := forceTimeZone(maybeForcedTZ); err != nil {
					slog.ErrorContext(ctx, "LoadEnv: failed to force time zone", "error", err)
				}
			}

			return
		}

		lastVisited = dir

		parent := filepath.Dir(dir)
		if parent == dir {
			rootReached = true
		}
		dir = parent
	}

	slog.WarnContext(ctx, "LoadEnv: no .env file found above flow directory")
}

func ClickHouseTestHost() string {
	host, ok := os.LookupEnv("CI_CLICKHOUSE_HOST")
	if !ok {
		return "localhost"
	}
	return host
}

func ClickHouseTestPort() uint32 {
	portString, ok := os.LookupEnv("CI_CLICKHOUSE_NATIVE_PORT")
	if !ok {
		return 9000
	}
	port, err := strconv.ParseUint(portString, 10, 16)
	if err != nil {
		return 9000
	}
	return uint32(port)
}

func PostgresTestHost() string {
	return getEnvString("PG_HOST", "localhost")
}

func PostgresTestPort() uint16 {
	port, err := strconv.ParseUint(getEnvString("PG_PORT", "5432"), 10, 16)
	if err != nil {
		panic(fmt.Sprintf("Failed to parse PG_PORT: %v", err))
	}
	return uint16(port)
}

func PostgresTestUser() string {
	return getEnvString("PG_USER", "postgres")
}

func PostgresTestPassword() string {
	return getEnvString("PG_PASSWORD", "postgres")
}

func PostgresTestDatabase() string {
	return getEnvString("PG_DATABASE", "postgres")
}

func getEnvString(name string, defaultValue string) string {
	val, ok := os.LookupEnv(name)
	if !ok {
		return defaultValue
	}
	return val
}

func MySQLSSHUpstreamHost() string {
	return getEnvString("CI_SSH_MYSQL_HOST", "")
}

func MySQLTestHost() string {
	return getEnvString("CI_MYSQL_HOST", "localhost")
}

func MySQLTestPortWithFallback(fallback uint32) uint32 {
	return mysqlTestPortWithEnvFallback("CI_MYSQL_PORT", fallback)
}

func mysqlTestPortWithEnvFallback(envName string, fallback uint32) uint32 {
	envPortStr, ok := os.LookupEnv(envName)
	if !ok {
		return fallback
	}
	envPort, err := strconv.ParseUint(strings.TrimSpace(strings.Split(envPortStr, "#")[0]), 10, 32)
	if err != nil {
		panic(fmt.Sprintf("Failed to parse %s: %v", envName, err))
	}
	return uint32(envPort)
}

func MySQLTestPort() uint32 {
	return MySQLTestPortWithFallback(3306)
}

func MySQLTestRootPasswordWithFallback(fallback string) string {
	return getEnvString("CI_MYSQL_ROOT_PASSWORD", fallback)
}

type MongoTestCredentials struct {
	URI      string
	Username string
	Password string
}

func MongoAdminTestCredentials(t *testing.T) MongoTestCredentials {
	t.Helper()
	creds := MongoTestCredentials{
		URI:      os.Getenv("CI_MONGO_ADMIN_URI"),
		Username: os.Getenv("CI_MONGO_ADMIN_USERNAME"),
		Password: os.Getenv("CI_MONGO_ADMIN_PASSWORD"),
	}
	require.NotEmpty(t, creds.URI, "missing CI_MONGO_ADMIN_URI env var")
	require.NotEmpty(t, creds.Username, "missing CI_MONGO_ADMIN_USERNAME env var")
	require.NotEmpty(t, creds.Password, "missing CI_MONGO_ADMIN_PASSWORD env var")
	return creds
}

func MongoUserTestCredentials(t *testing.T) MongoTestCredentials {
	t.Helper()
	creds := MongoTestCredentials{
		URI:      os.Getenv("CI_MONGO_URI"),
		Username: os.Getenv("CI_MONGO_USERNAME"),
		Password: os.Getenv("CI_MONGO_PASSWORD"),
	}
	require.NotEmpty(t, creds.URI, "missing CI_MONGO_URI env var")
	require.NotEmpty(t, creds.Username, "missing CI_MONGO_USERNAME env var")
	require.NotEmpty(t, creds.Password, "missing CI_MONGO_PASSWORD env var")
	return creds
}
