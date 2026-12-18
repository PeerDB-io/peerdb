package mysql

import (
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// minimum binlog retention required so a paused or lagging mirror can resume without a resync
const (
	minBinlogRetentionHours   = 72
	minBinlogRetentionSeconds = minBinlogRetentionHours * 3600
)

const (
	MySQLMinVersionForBinlogRowMetadata            = "8.0.1"
	MariaDBMinVersionForBinlogRowMetadata          = "10.5.0"
	MySQLMinVersionForBinlogTransactionCompression = "8.0.20"
	MySQLMinVersionForInvisibleColumns             = "8.0.23"
	MariaDBMinVersionForInvisibleColumns           = "10.3.0"
	// MDEV-13916: from 10.4.3 MariaDB adds a json_valid check to a column declared JSON
	MariaDBMinVersionForJSONCheck                  = "10.4.3"
	MySQLMinVersionForGeneratedInvisiblePrimaryKey = "8.0.30"
)

func CompareServerVersion(conn *client.Conn, version string) (int, error) {
	rr, err := conn.Execute("SELECT version()")
	if err != nil {
		return 0, fmt.Errorf("failed to get server version: %w", err)
	}

	serverVersion, err := rr.GetString(0, 0)
	if err != nil {
		return 0, fmt.Errorf("failed to get server version: %w", err)
	}

	cmp, err := mysql.CompareServerVersions(serverVersion, version)
	if err != nil {
		return 0, fmt.Errorf("failed to compare server version: %w", err)
	}
	return cmp, nil
}

// only for MySQL 5.7 and below
func CheckMySQL5BinlogSettings(conn *client.Conn, logger log.Logger) error {
	if cmp, err := CompareServerVersion(conn, "5.5.0"); err != nil {
		return fmt.Errorf("failed to get server version: %w", err)
	} else if cmp < 0 {
		// TODO: revisit this when we have more data
		logger.Warn("cannot validate mysql prior to 5.5.0, bypass")
		return nil
	}

	// MySQL 5.6.6 introduced GTIDs so they may work, no need to enforce filepos for now

	query := "SELECT @@binlog_format"
	checkBinlogRowImage := false

	if cmp, err := CompareServerVersion(conn, "5.6.2"); err != nil {
		return fmt.Errorf("failed to get server version: %w", err)
	} else if cmp >= 0 {
		query += ", @@binlog_row_image"
		checkBinlogRowImage = true
	}

	// binlog_expire_logs_seconds was introduced in 8.0 https://dev.mysql.com/worklog/task/?id=10924
	// before that only expire_logs_days exists, so enforce the retention floor rounded up to whole days
	query += ", @@expire_logs_days"
	rs, err := conn.Execute(query)
	if err != nil {
		return fmt.Errorf("failed to retrieve settings <5.7: %w", err)
	}
	if len(rs.Values) == 0 {
		return fmt.Errorf("no value returned for settings <5.7")
	}
	row := rs.Values[0]

	binlogFormat := string(row[0].AsString())
	if binlogFormat != "ROW" {
		return fmt.Errorf("binlog_format must be set to 'ROW', currently %s", binlogFormat)
	}
	nextIdx := 1
	if checkBinlogRowImage {
		binlogRowImage := string(row[nextIdx].AsString())
		if binlogRowImage != "FULL" {
			return fmt.Errorf("binlog_row_image must be set to 'FULL', currently %s", binlogRowImage)
		}
		nextIdx++
	}

	// 0 means binlogs are never purged automatically
	const minExpireLogsDays = (minBinlogRetentionHours + 23) / 24
	expireLogsDays := row[nextIdx].AsUint64()
	if expireLogsDays < minExpireLogsDays && expireLogsDays != 0 {
		return fmt.Errorf("expire_logs_days must be set to at least %d days (%d hours), currently %d",
			minExpireLogsDays, minBinlogRetentionHours, expireLogsDays)
	}

	return nil
}

func CheckMySQL8BinlogSettings(conn *client.Conn, logger log.Logger) error {
	query := "SELECT @@binlog_expire_logs_seconds, @@binlog_format, @@binlog_row_image, @@binlog_row_metadata"
	// check if binlog_row_value_options is available
	checkRowValueOptions := false
	if cmp, err := CompareServerVersion(conn, "8.0.3"); err != nil {
		return fmt.Errorf("failed to get server version: %w", err)
	} else if cmp >= 0 {
		checkRowValueOptions = true
		query += ", @@binlog_row_value_options"
	}

	rs, err := conn.Execute(query)
	if err != nil {
		return fmt.Errorf("failed to retrieve settings: %w", err)
	}
	if len(rs.Values) == 0 {
		return fmt.Errorf("no value returned for settings")
	}
	row := rs.Values[0]

	binlogExpireLogsSeconds := row[0].AsUint64()
	if binlogExpireLogsSeconds < minBinlogRetentionSeconds && binlogExpireLogsSeconds != 0 {
		return fmt.Errorf("binlog_expire_logs_seconds must be set to at least %d (%d hours), currently %d",
			minBinlogRetentionSeconds, minBinlogRetentionHours, binlogExpireLogsSeconds)
	}
	binlogFormat := string(row[1].AsString())
	if binlogFormat != "ROW" {
		return fmt.Errorf("binlog_format must be set to 'ROW', currently %s", binlogFormat)
	}
	binlogRowImage := string(row[2].AsString())
	if binlogRowImage != "FULL" {
		return fmt.Errorf("binlog_row_image must be set to 'FULL', currently %s", binlogRowImage)
	}
	binlogRowMetadata := string(row[3].AsString())
	if binlogRowMetadata != "FULL" {
		return fmt.Errorf("binlog_row_metadata must be set to 'FULL', currently %s", binlogRowMetadata)
	}
	if checkRowValueOptions {
		binlogRowValueOptions := string(row[4].AsString())
		if binlogRowValueOptions != "" {
			return fmt.Errorf("binlog_row_value_options must be disabled, currently %s", binlogRowValueOptions)
		}
	}

	return nil
}

func CheckMariaDBBinlogSettings(conn *client.Conn, logger log.Logger, requireRowMetadata bool) error {
	query := "SELECT @@binlog_format, @@binlog_row_image"

	checkBinlogRowMetadata := false
	cmp, err := CompareServerVersion(conn, MariaDBMinVersionForBinlogRowMetadata)
	if err != nil {
		return fmt.Errorf("failed to get server version: %w", err)
	}
	if cmp >= 0 {
		checkBinlogRowMetadata = true
		query += ", @@binlog_row_metadata"
	} else {
		if requireRowMetadata {
			return fmt.Errorf("MariaDB version too old for column exclusion support, "+
				"please disable it or upgrade to >=%s (binlog_row_metadata needed)",
				MariaDBMinVersionForBinlogRowMetadata)
		}
		logger.Warn("MariaDB version does not support binlog_row_metadata, skipping check")
		// to keep index ordering
		query += ", NULL"
	}
	checkBinlogExpiry := false
	// if binlog_row_metadata is not supported, this isn't either
	if checkBinlogRowMetadata {
		cmp, err = CompareServerVersion(conn, "10.6.1")
		if err != nil {
			return fmt.Errorf("failed to get server version: %w", err)
		}
		if cmp >= 0 {
			checkBinlogExpiry = true
			query += ", @@binlog_expire_logs_seconds"
		} else {
			logger.Warn("MariaDB version does not support binlog_expire_logs_seconds, skipping check")
		}
	}

	rs, err := conn.Execute(query)
	if err != nil {
		return fmt.Errorf("failed to retrieve settings: %w", err)
	}
	if len(rs.Values) == 0 {
		return fmt.Errorf("no value returned for settings")
	}
	row := rs.Values[0]

	binlogFormat := string(row[0].AsString())
	if binlogFormat != "ROW" {
		return fmt.Errorf("binlog_format must be set to 'ROW', currently %s", binlogFormat)
	}

	binlogRowImage := string(row[1].AsString())
	if binlogRowImage != "FULL" {
		return fmt.Errorf("binlog_row_image must be set to 'FULL', currently %s", binlogRowImage)
	}

	if checkBinlogRowMetadata {
		binlogRowMetadata := string(row[2].AsString())
		if binlogRowMetadata != "FULL" {
			// only strictly required for column exclusion support, but let's enforce it for consistency
			return fmt.Errorf("binlog_row_metadata must be set to 'FULL', currently %s", binlogRowMetadata)
		}
	}

	if checkBinlogExpiry {
		binlogExpireLogsSeconds := row[3].AsUint64()
		if binlogExpireLogsSeconds < minBinlogRetentionSeconds && binlogExpireLogsSeconds != 0 {
			return fmt.Errorf("binlog_expire_logs_seconds must be set to at least %d (%d hours), currently %d",
				minBinlogRetentionSeconds, minBinlogRetentionHours, binlogExpireLogsSeconds)
		}
	}

	return nil
}

// readRDSBinlogRetentionHours reads the RDS/Aurora 'binlog retention hours' setting.
// found is false when the server is not RDS/Aurora or the setting has no row.
func readRDSBinlogRetentionHours(conn *client.Conn, logger log.Logger) (string, bool, error) {
	rs, err := conn.Execute("SELECT value FROM mysql.rds_configuration WHERE name='binlog retention hours'")
	if err == nil {
		if len(rs.Values) == 0 {
			logger.Warn("binlog retention hours returned nothing, skipping Aurora/RDS binlog retention check")
			return "", false, nil
		}
		return string(rs.Values[0][0].AsString()), true, nil
	}
	mErr, isMySQLError := errors.AsType[*mysql.MyError](err)
	if !isMySQLError {
		return "", false, err
	}
	switch mErr.Code {
	case mysql.ER_NO_SUCH_TABLE:
		logger.Warn("mysql.rds_configuration table does not exist, skipping Aurora/RDS binlog retention check",
			slog.Any("error", err))
		return "", false, nil
	case mysql.ER_TABLEACCESS_DENIED_ERROR:
		// Denied SELECT is ambiguous: RDS MariaDB master users lack it on the mysql schema,
		// but so do restricted users on self-hosted servers.
		if looksLikeRDS(conn) {
			return "", false, fmt.Errorf("grant SELECT on mysql.rds_configuration to the replication user: %w", err)
		}
		logger.Warn("SELECT on mysql.rds_configuration denied and server does not look like RDS/Aurora, skipping check",
			slog.Any("error", err))
		return "", false, nil
	default:
		return "", false, err
	}
}

// RDS/Aurora install under /rdsdbbin and keep data under /rdsdbdata; both variables are readable without privileges.
// Not documented by AWS, observed on RDS MySQL (https://gist.github.com/blasto333/9e82b6261681303f7369c3a2652e03f2)
// and RDS MariaDB (https://repost.aws/questions/QUMgoPwKcpRbisC8ywPhfu2w).
func looksLikeRDS(conn *client.Conn) bool {
	rs, err := conn.Execute("SELECT @@basedir, @@datadir")
	if err != nil || len(rs.Values) == 0 {
		return false
	}
	for _, v := range rs.Values[0] {
		if strings.HasPrefix(string(v.AsString()), "/rdsdb") {
			return true
		}
	}
	return false
}

func CheckRDSBinlogSettings(conn *client.Conn, logger log.Logger) error {
	// AWS RDS/Aurora has its own binlog retention setting that we need to check
	binlogRetentionHoursStr, found, err := readRDSBinlogRetentionHours(conn, logger)
	if err != nil {
		return fmt.Errorf("failed to check RDS/Aurora binlog retention hours: %w", err)
	}
	if !found {
		return nil
	}
	if binlogRetentionHoursStr == "" {
		return fmt.Errorf("RDS/Aurora setting 'binlog retention hours' should be at least %d, currently unset", minBinlogRetentionHours)
	}
	if binlogRetentionHours, err := strconv.Atoi(binlogRetentionHoursStr); err != nil {
		return fmt.Errorf("failed to parse RDS/Aurora setting 'binlog retention hours': %w", err)
	} else if binlogRetentionHours < minBinlogRetentionHours {
		return fmt.Errorf("RDS/Aurora setting 'binlog retention hours' should be at least %d, currently %s",
			minBinlogRetentionHours, binlogRetentionHoursStr)
	}

	return nil
}

// CheckLogReplicaUpdates verifies that a source acting as a replica records replicated
// events in its own binary log. Without this, rows applied to the replica through its own
// upstream replication are not written to the replica's binlog, leaving gaps that surface
// as errors when PeerDB reconnects and resumes from a binlog position/GTID.
func CheckLogReplicaUpdates(conn *client.Conn) error {
	isReplica, err := ServerIsReplica(conn)
	if err != nil {
		return fmt.Errorf("failed to determine whether source is a replica: %w", err)
	}
	if !isReplica {
		return nil
	}

	rs, err := conn.Execute("SHOW VARIABLES WHERE Variable_name IN ('log_slave_updates', 'log_replica_updates')")
	if err != nil {
		return fmt.Errorf("failed to retrieve log_replica_updates setting: %w", err)
	}
	if len(rs.Values) == 0 {
		// every MySQL/MariaDB exposes one of these variables, so a replica that reports
		// neither is unexpected and we cannot confirm it records replicated events
		return fmt.Errorf("could not read log_replica_updates/log_slave_updates on replica source")
	}
	for _, row := range rs.Values {
		name := string(row[0].AsString())
		value := string(row[1].AsString())
		if !strings.EqualFold(value, "ON") && value != "1" {
			return fmt.Errorf(
				"%s must be enabled when replicating from a replica so replicated events are written to its binlog, currently %s",
				name, value)
		}
	}

	return nil
}

// ServerIsReplica reports whether the server is configured as a replica of an upstream primary.
func ServerIsReplica(conn *client.Conn) (bool, error) {
	rs, err := conn.Execute("SHOW REPLICA STATUS")
	if err != nil {
		// older MySQL (<8.0.22) and MariaDB (<10.5.1) don't recognize SHOW REPLICA STATUS
		if mErr, ok := errors.AsType[*mysql.MyError](err); ok && mErr.Code == mysql.ER_PARSE_ERROR {
			if rs, err = conn.Execute("SHOW SLAVE STATUS"); err != nil {
				return false, fmt.Errorf("failed to check replica status: %w", err)
			}
		} else {
			return false, fmt.Errorf("failed to check replica status: %w", err)
		}
	}
	return len(rs.Values) > 0, nil
}

// check if the server is a Vitess server, currently only works for initial load only
func IsVitess(conn *client.Conn) (bool, error) {
	if _, err := conn.Execute("SHOW VITESS_TABLETS"); err != nil {
		if mErr, ok := errors.AsType[*mysql.MyError](err); ok && mErr.Code == mysql.ER_PARSE_ERROR {
			return false, nil // not a Vitess server
		}
		return false, fmt.Errorf("failed to check if Vitess: %w", err)
	}
	return true, nil // is a Vitess server
}

// MariaDB marks a compressed column in information_schema COLUMN_TYPE with an
// executable comment, e.g. `blob /*M!100301 COMPRESSED*/`. Match that exact form
// rather than a bare "COMPRESSED" substring, which would false-positive on values
// like enum('compressed').
var compressedColumnTypeRe = regexp.MustCompile(`(?i)/\*M!\d+\s+COMPRESSED\s*\*/`)

func IsCompressedColumnType(columnType string) bool {
	return compressedColumnTypeRe.MatchString(columnType)
}

// CheckCompressedColumns fetches column types for all tables in a single query to
// avoid a per-table round trip during validation, which is costly for mirrors with
// many tables against a distant database.
func CheckCompressedColumns(conn *client.Conn, tables []*common.QualifiedTable) error {
	if len(tables) == 0 {
		return nil
	}

	predicates := make([]string, 0, len(tables))
	for _, table := range tables {
		predicates = append(predicates, fmt.Sprintf("('%s', '%s')",
			mysql.Escape(table.Namespace), mysql.Escape(table.Table)))
	}

	rs, err := conn.Execute(fmt.Sprintf(
		"SELECT table_schema, table_name, column_name, column_type FROM information_schema.columns "+
			"WHERE (table_schema, table_name) IN (%s)",
		strings.Join(predicates, ", ")))
	if err != nil {
		return fmt.Errorf("failed to fetch column types: %w", err)
	}

	compressed := make(map[string][]string)
	for idx := range rs.RowNumber() {
		columnType, err := rs.GetString(idx, 3)
		if err != nil {
			return err
		}
		if !IsCompressedColumnType(columnType) {
			continue
		}
		schema, err := rs.GetString(idx, 0)
		if err != nil {
			return err
		}
		table, err := rs.GetString(idx, 1)
		if err != nil {
			return err
		}
		columnName, err := rs.GetString(idx, 2)
		if err != nil {
			return err
		}
		key := schema + "." + table
		compressed[key] = append(compressed[key], columnName)
	}

	if len(compressed) > 0 {
		offending := make([]string, 0, len(compressed))
		for _, table := range tables {
			key := table.Namespace + "." + table.Table
			if columns, ok := compressed[key]; ok {
				offending = append(offending, fmt.Sprintf("%s [%s]", key, strings.Join(columns, ", ")))
				delete(compressed, key) // avoid duplicates if a table is listed more than once
			}
		}
		return fmt.Errorf(
			"the following table(s) have MariaDB COMPRESSED column(s), which cannot be replicated via CDC; "+
				"convert them to a non-compressed type or remove the table from the mirror: %s",
			strings.Join(offending, "; "))
	}
	return nil
}

func HasReplicaWithServerId(conn *client.Conn, serverID uint32, logger log.Logger) (bool, error) {
	// This check assumes that the number of replicas is not beyond the order of magnitude of thousands.
	// This is a reasonable assumption given that services like RDS limit them to 15 and that
	// this number is constrained by concurrent connections and main server resources.
	rs, err := conn.Execute("SHOW REPLICAS")
	if err != nil {
		var legacyErr error
		if rs, legacyErr = conn.Execute("SHOW SLAVE HOSTS"); legacyErr != nil {
			isAccessDenied := func(err error) bool {
				mErr, ok := errors.AsType[*mysql.MyError](err)
				return ok && mErr.Code == mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR
			}
			joinedErr := errors.Join(err, legacyErr)
			// MariaDB has no SHOW REPLICAS and MySQL 8.4 has no SHOW SLAVE HOSTS, so either may hold the denial.
			if isAccessDenied(err) || isAccessDenied(legacyErr) {
				// MariaDB 10.5.2+ requires REPLICATION MASTER ADMIN, which RDS does not grant even to the admin user.
				logger.Warn("not permitted to list replicas registered on the source, skipping server_id uniqueness check",
					slog.Uint64("serverId", uint64(serverID)), slog.Any("error", joinedErr))
				return false, nil
			}
			return false, fmt.Errorf("failed to query source for registered replicas: %w", joinedErr)
		}
	}

	serverIDCol := -1
	for i, field := range rs.Fields {
		// Case insensitive match because the column name differs between MySQL and MariaDB.
		if strings.EqualFold(string(field.Name), "Server_id") {
			serverIDCol = i
			break
		}
	}
	if serverIDCol < 0 {
		return false, fmt.Errorf("no Server_id column in replica list, got fields %v", rs.Fields)
	}

	for row := range rs.RowNumber() {
		got, err := rs.GetInt(row, serverIDCol)
		if err != nil {
			return false, err
		}
		if uint32(got) == serverID {
			return true, nil
		}
	}
	return false, nil
}
