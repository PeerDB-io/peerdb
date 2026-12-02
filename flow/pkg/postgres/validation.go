package postgres

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/jackc/pgx/v5"
)

var yugabyteVersionPattern = regexp.MustCompile(`^PostgreSQL \d+(?:\.\d+)*-YB-\d+(?:\.\d+)*-`)

func IsYugabyteVersion(version string) bool {
	return yugabyteVersionPattern.MatchString(version)
}

func CheckUnsupportedDatabase(ctx context.Context, conn *pgx.Conn) error {
	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		return fmt.Errorf("failed to get postgres version: %w", err)
	}

	if IsYugabyteVersion(version) {
		return fmt.Errorf("YugabyteDB is not supported")
	}

	return nil
}

const postgres19 = 190000

// CheckWalLevel checks that the server's WAL level allows logical decoding.
// From PG19 a primary with wal_level=replica enables logical decoding on the first logical slot,
// and a standby can decode only once its primary has.
func CheckWalLevel(ctx context.Context, conn *pgx.Conn) error {
	var serverVersion int32
	if err := conn.QueryRow(ctx, "SELECT current_setting('server_version_num')::INTEGER").Scan(&serverVersion); err != nil {
		return fmt.Errorf("failed to get server version: %w", err)
	}
	var inRecovery bool
	if err := conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&inRecovery); err != nil {
		return fmt.Errorf("failed to check if Postgres is in recovery: %w", err)
	}
	var walLevel string
	if err := conn.QueryRow(ctx, "SHOW wal_level").Scan(&walLevel); err != nil {
		return err
	}
	var effectiveWalLevel string
	if serverVersion >= postgres19 && inRecovery {
		if err := conn.QueryRow(ctx, "SHOW effective_wal_level").Scan(&effectiveWalLevel); err != nil {
			return err
		}
	}
	return checkWalLevel(serverVersion, inRecovery, walLevel, effectiveWalLevel)
}

func checkWalLevel(serverVersion int32, inRecovery bool, walLevel string, effectiveWalLevel string) error {
	pg19AndAbove := serverVersion >= postgres19
	switch {
	case !pg19AndAbove && walLevel != "logical":
		return errors.New("wal_level is not logical")
	case pg19AndAbove && inRecovery && effectiveWalLevel != "logical":
		return fmt.Errorf("effective_wal_level is %q on the standby, logical decoding must be enabled on the primary", effectiveWalLevel)
	case pg19AndAbove && walLevel != "replica" && walLevel != "logical":
		return fmt.Errorf("wal_level is %q, must be replica or logical", walLevel)
	default:
		return nil
	}
}
