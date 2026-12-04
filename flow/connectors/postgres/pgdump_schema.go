package connpostgres

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
)

// pg_dump from newer Postgres versions emits SET transaction_timeout = 0;
// (a PG17+ session GUC) that older destinations don't recognize. It's session
// housekeeping and safe to drop on the wire so we keep ON_ERROR_STOP=1 for
// genuine DDL failures while remaining cross-version.
var incompatibleLineRE = regexp.MustCompile(`^SET\s+transaction_timeout\s*=`)

// PgDumpSchemaResult reports the problems a schema migration ran into without failing.
type PgDumpSchemaResult struct {
	// IgnoredErrors are the errors of statements psql skipped; empty when
	// everything applied cleanly.
	IgnoredErrors string
	// ExtensionWarnings describe source extensions the destination already had,
	// but in another schema or at another version.
	ExtensionWarnings []string
}

// RunPgDumpSchema streams a schema-only pg_dump from source directly into psql
// on the destination, piping stdout into stdin without intermediate files.
//
// It first creates the source's extensions on the destination, and fails
// without running the dump when the destination can't install them (see
// prepareDestinationExtensions).
//
// The dump is applied in a single transaction, but individual statement
// failures are rolled back to a savepoint and skipped (ON_ERROR_ROLLBACK) so
// the remaining statements still apply. The result reports any
// skipped-statement errors psql emitted.
func RunPgDumpSchema(
	ctx context.Context, srcConfig *protos.PostgresConfig, dstConfig *protos.PostgresConfig,
) (PgDumpSchemaResult, error) {
	srcAddr, err := resolvePgAddr(ctx, srcConfig)
	if err != nil {
		return PgDumpSchemaResult{}, fmt.Errorf("source: %w", err)
	}
	dstAddr, err := resolvePgAddr(ctx, dstConfig)
	if err != nil {
		return PgDumpSchemaResult{}, fmt.Errorf("destination: %w", err)
	}

	extensions, err := createSourceExtensionsOnDestination(ctx, srcConfig, dstConfig)
	if err != nil {
		return PgDumpSchemaResult{}, err
	}

	ignoredErrors, err := pipeCommand(ctx, srcConfig, dstConfig, srcAddr, dstAddr,
		"pg_dump", buildPgDumpArgs(srcConfig, srcAddr.host), newDumpFilter(extensions.Schemas))
	if err != nil {
		return PgDumpSchemaResult{}, fmt.Errorf("pg_dump schema migration failed: %w", err)
	}

	return PgDumpSchemaResult{IgnoredErrors: ignoredErrors, ExtensionWarnings: extensions.Warnings}, nil
}

// createSourceExtensionsOnDestination connects to both peers and runs
// prepareDestinationExtensions.
func createSourceExtensionsOnDestination(
	ctx context.Context, srcConfig *protos.PostgresConfig, dstConfig *protos.PostgresConfig,
) (extensionPlan, error) {
	srcConn, err := NewPostgresConnector(ctx, nil, srcConfig)
	if err != nil {
		return extensionPlan{}, fmt.Errorf("source: %w", err)
	}
	defer srcConn.Close()
	dstConn, err := NewPostgresConnector(ctx, nil, dstConfig)
	if err != nil {
		return extensionPlan{}, fmt.Errorf("destination: %w", err)
	}
	defer dstConn.Close()

	plan, err := prepareDestinationExtensions(ctx, srcConn.conn, dstConn.conn)
	if err != nil {
		return extensionPlan{}, fmt.Errorf("failed to create the source's extensions on the destination: %w", err)
	}
	return plan, nil
}

// pipeCommand runs srcBinary with the given args, piping its stdout through
// filter into psql on the destination. On success it returns psql's stderr
// output, which with ON_ERROR_ROLLBACK contains the errors of any statements
// that were skipped.
func pipeCommand(
	ctx context.Context,
	srcConfig *protos.PostgresConfig,
	dstConfig *protos.PostgresConfig,
	srcAddr pgAddr,
	dstAddr pgAddr,
	srcBinary string,
	srcArgs []string,
	filter func(context.Context, io.Reader, io.Writer) error,
) (string, error) {
	psqlArgs := buildPsqlArgs(dstConfig, dstAddr.host)

	srcCmd := exec.CommandContext(ctx, srcBinary, srcArgs...)
	psqlCmd := exec.CommandContext(ctx, "psql", psqlArgs...)

	// Provide psql's stderr buffer ourselves so we can report skipped-statement
	// errors even when the pipeline exits successfully.
	var psqlStderr bytes.Buffer
	psqlCmd.Stderr = &psqlStderr

	// set PGPASSWORD for each command via separate env slices
	srcCmd.Env = append(os.Environ(), "PGPASSWORD="+srcConfig.Password)
	psqlCmd.Env = append(os.Environ(), "PGPASSWORD="+dstConfig.Password)

	if srcAddr.hostaddr != "" {
		srcCmd.Env = append(srcCmd.Env, "PGHOSTADDR="+srcAddr.hostaddr)
	}
	if dstAddr.hostaddr != "" {
		psqlCmd.Env = append(psqlCmd.Env, "PGHOSTADDR="+dstAddr.hostaddr)
	}

	// handle TLS env vars
	appendTLSEnv(ctx, srcCmd, srcConfig, srcAddr)
	appendTLSEnv(ctx, psqlCmd, dstConfig, dstAddr)

	if err := runPipeline(ctx, srcCmd, psqlCmd, srcBinary, "psql", filter); err != nil {
		return "", err
	}
	return strings.TrimSpace(psqlStderr.String()), nil
}

// newDumpFilter returns a filter that drops incompatible lines (see
// filterIncompatibleLines) and makes the dump's CREATE SCHEMA for each of
// existingSchemas tolerate the schema existing. Those are the schemas of the
// extensions created before the dump; without this, every non-public extension
// schema would be reported as a skipped "schema already exists" statement.
func newDumpFilter(existingSchemas []string) func(context.Context, io.Reader, io.Writer) error {
	if len(existingSchemas) == 0 {
		return filterIncompatibleLines
	}
	rewrites := make(map[string][]byte, 2*len(existingSchemas))
	for _, schema := range existingSchemas {
		replacement := []byte("CREATE SCHEMA IF NOT EXISTS " + common.QuoteIdentifier(schema) + ";\n")
		// pg_dump quotes a name only when it has to, so match both spellings.
		// The bare one can only be pg_dump's spelling of this very schema: had
		// the name needed quoting, pg_dump would not have emitted it bare.
		rewrites["CREATE SCHEMA "+common.QuoteIdentifier(schema)+";\n"] = replacement
		rewrites["CREATE SCHEMA "+schema+";\n"] = replacement
	}
	return func(ctx context.Context, r io.Reader, w io.Writer) error {
		return filterLines(ctx, r, w, func(line []byte) []byte {
			if replacement, ok := rewrites[string(line)]; ok {
				return replacement
			}
			return line
		})
	}
}

// filterIncompatibleLines copies r->w line by line, dropping statements that
// are valid in newer pg_dump output but rejected by older psql/destinations.
func filterIncompatibleLines(ctx context.Context, r io.Reader, w io.Writer) error {
	return filterLines(ctx, r, w, nil)
}

// filterLines is filterIncompatibleLines, with rewrite (when set) applied to
// each line kept.
func filterLines(ctx context.Context, r io.Reader, w io.Writer, rewrite func([]byte) []byte) error {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			if !incompatibleLineRE.Match(line) {
				if rewrite != nil {
					line = rewrite(line)
				}
				if _, werr := w.Write(line); werr != nil {
					return werr
				}
			} else {
				slog.DebugContext(ctx, "dropping incompatible line from pg_dump stream",
					slog.String("line", string(bytes.TrimRight(line, "\n"))))
			}
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

// runPipeline wires srcCmd's stdout into dstCmd's stdin (optionally through a
// filter goroutine) and waits for both processes.
//
// Pipe topology:
//
//	without filter:  src.stdout -> srcW |--pipe--| srcR -> dst.stdin
//	with filter:     src.stdout -> srcW |--pipe--| srcR -> filter -> dstW |--pipe--| dstR -> dst.stdin
//
// File descriptor ownership matters here -- if the parent keeps a write end
// open after the child consumer dies, the producer can hang forever on a
// blocked write. We close each fd as soon as the child or filter goroutine
// owns it.
func runPipeline(
	ctx context.Context,
	srcCmd, dstCmd *exec.Cmd,
	srcName, dstName string,
	filter func(context.Context, io.Reader, io.Writer) error,
) error {
	srcR, srcW, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("create src pipe: %w", err)
	}
	srcCmd.Stdout = srcW

	var (
		dstR, dstW *os.File
		filterDone chan error
	)
	if filter == nil {
		dstCmd.Stdin = srcR
	} else {
		dstR, dstW, err = os.Pipe()
		if err != nil {
			srcR.Close()
			srcW.Close()
			return fmt.Errorf("create dst pipe: %w", err)
		}
		dstCmd.Stdin = dstR
		filterDone = make(chan error, 1)
	}

	var srcStderr bytes.Buffer
	srcCmd.Stderr = &srcStderr
	// Keep a caller-provided stderr buffer (pipeCommand sets one so it can
	// report skipped-statement errors on success); otherwise capture locally.
	dstStderr, ok := dstCmd.Stderr.(*bytes.Buffer)
	if !ok {
		dstStderr = new(bytes.Buffer)
		dstCmd.Stderr = dstStderr
	}

	// Start dst first so it's ready to read.
	if err := dstCmd.Start(); err != nil {
		srcR.Close()
		srcW.Close()
		if dstW != nil {
			dstR.Close()
			dstW.Close()
		}
		return fmt.Errorf("start %s: %w", dstName, err)
	}
	// dst owns its stdin fd in its child; close our copy.
	if filter == nil {
		srcR.Close()
	} else {
		dstR.Close()
	}

	if err := srcCmd.Start(); err != nil {
		srcW.Close()
		if dstW != nil {
			// filter never started; close its writer so dst sees EOF.
			dstW.Close()
			// and the read side we still hold if filter==nil path wasn't taken.
			if filter != nil {
				srcR.Close()
			}
		}
		_ = dstCmd.Process.Kill()
		_ = dstCmd.Wait()
		return fmt.Errorf("start %s: %w", srcName, err)
	}
	// src owns its stdout fd in its child; close our copy.
	srcW.Close()

	// Run the filter goroutine if configured. It bridges srcR -> dstW.
	if filter != nil {
		go func() {
			err := filter(ctx, srcR, dstW)
			// Always close both ends so the producer/consumer unblock.
			srcR.Close()
			dstW.Close()
			filterDone <- err
		}()
	}

	srcDone := make(chan error, 1)
	dstDone := make(chan error, 1)
	go func() { srcDone <- srcCmd.Wait() }()
	go func() { dstDone <- dstCmd.Wait() }()

	// Wait goroutines write ProcessState; take each exit from its own channel instead.
	var (
		srcErr, dstErr       error
		srcKilled, dstKilled bool
		srcExited, dstExited bool
	)
	for range 2 {
		select {
		case err := <-srcDone:
			srcErr, srcExited = err, true
			if err != nil && !dstExited {
				if killErr := dstCmd.Process.Kill(); killErr == nil {
					dstKilled = true
				}
			}
		case err := <-dstDone:
			dstErr, dstExited = err, true
			if !srcExited {
				// dst exited (success or failure) while src is still running;
				// kill src so it doesn't block on a pipe with no reader.
				if killErr := srcCmd.Process.Kill(); killErr == nil {
					srcKilled = true
				}
			}
		}
	}

	// Wait for the filter to finish so we surface any I/O error and so the
	// goroutine doesn't outlive this function.
	var filterErr error
	if filterDone != nil {
		filterErr = <-filterDone
	}

	srcKilledByUs, dstKilledByUs := killedByUs(srcErr, srcKilled), killedByUs(dstErr, dstKilled)

	// An exit code is one the process chose, so it is the cause: report it before the context.
	if dstErr != nil && !signaled(dstErr) {
		return fmt.Errorf("%s failed: %w\nstderr:\n%s", dstName, dstErr, dstStderr.String())
	}
	if srcErr != nil && !signaled(srcErr) {
		return fmt.Errorf("%s failed: %w\nstderr:\n%s", srcName, srcErr, srcStderr.String())
	}

	// A cancellation explains the signal deaths it caused, and nothing else.
	if ctxErr := ctx.Err(); ctxErr != nil &&
		((signaled(srcErr) && !srcKilledByUs) || (signaled(dstErr) && !dstKilledByUs)) {
		return fmt.Errorf("pipeline cancelled: %w", ctxErr)
	}

	// A filter EPIPE means the destination stopped reading. Other filter errors remain failures
	// even if closing the pipe led us to kill a process.
	ignoreFilterErr := errors.Is(filterErr, syscall.EPIPE) && (srcKilledByUs || dstKilledByUs)
	if filterErr != nil && !ignoreFilterErr {
		return fmt.Errorf("filter failed: %w", filterErr)
	}

	// Signal deaths this function did not send.
	if srcErr != nil && !srcKilledByUs {
		return fmt.Errorf("%s failed: %w\nstderr:\n%s", srcName, srcErr, srcStderr.String())
	}
	if dstErr != nil && !dstKilledByUs {
		return fmt.Errorf("%s failed: %w\nstderr:\n%s", dstName, dstErr, dstStderr.String())
	}
	return nil
}

func waitStatus(err error) (syscall.WaitStatus, bool) {
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return 0, false
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	return ws, ok
}

func signaled(err error) bool {
	ws, ok := waitStatus(err)
	return ok && ws.Signaled()
}

// killedByUs reports whether err is this function's own kill, which can only be SIGKILL. The flag
// alone is not enough: Kill() on a process that has already exited still succeeds.
func killedByUs(err error, killed bool) bool {
	if !killed {
		return false
	}
	ws, ok := waitStatus(err)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
}

// pgAddr is how a raw libpq invocation (pg_dump/psql) should address one peer.
type pgAddr struct {
	// host is the -h value. When hostaddr is empty, it is simply what libpq
	// resolves and dials. When hostaddr is set, libpq dials hostaddr instead
	// and host is only the SNI name sent and the name the server certificate
	// is checked against.
	host string
	// hostaddr is the numeric IP libpq dials (PGHOSTADDR), bypassing DNS.
	// Set only when the dial target and the certificate name differ.
	hostaddr string
}

// lookupHost is swappable for tests.
var lookupHost = func(ctx context.Context, host string) ([]string, error) {
	return net.DefaultResolver.LookupHost(ctx, host)
}

// resolvePgAddr mirrors the pgx path's semantics (ParseConfig/CreateTlsConfig):
// always dial Host; TlsHost, when TLS is in play, is only the name the server
// certificate is checked against.
func resolvePgAddr(ctx context.Context, config *protos.PostgresConfig) (pgAddr, error) {
	host := internal.SanitizePGHost(config.Host)
	tlsHost := internal.SanitizePGHost(config.TlsHost)

	hasRootCA := config.RootCa != nil && *config.RootCa != ""
	shouldUseTls := internal.PGMustUseTlsConnection(config) || hasRootCA

	if !shouldUseTls || tlsHost == "" || tlsHost == host {
		return pgAddr{host: host}, nil
	}

	// Connect to Host, verify as TlsHost: libpq spells it host=TlsHost
	// hostaddr=Host, but hostaddr only accepts numeric IPs, so resolve
	// hostnames ourselves.
	hostaddr := host
	if _, err := netip.ParseAddr(hostaddr); err != nil {
		addrs, err := lookupHost(ctx, host)
		if err != nil {
			return pgAddr{}, fmt.Errorf("failed to resolve host %s: %w", host, err)
		}
		if len(addrs) == 0 {
			return pgAddr{}, fmt.Errorf("host %s resolved to no addresses", host)
		}
		hostaddr = addrs[0]
	}
	return pgAddr{host: tlsHost, hostaddr: hostaddr}, nil
}

func buildPgDumpArgs(config *protos.PostgresConfig, host string) []string {
	port := config.Port
	if port == 0 {
		port = 5432
	}

	args := []string{
		"--schema-only",
		"--no-owner",
		"--no-privileges",
		// RLS policies reference roles that may not exist on the destination.
		"--no-policies",
		// PeerDB's internal bookkeeping schema
		"--exclude-schema=_peerdb_internal",
		"-h", host,
		"-p", strconv.FormatUint(uint64(port), 10),
		"-d", config.Database,
	}
	if config.User != "" {
		args = append(args, "-U", config.User)
	}
	return args
}

func buildPsqlArgs(config *protos.PostgresConfig, host string) []string {
	port := config.Port
	if port == 0 {
		port = 5432
	}

	args := []string{
		"-h", host,
		"-p", strconv.FormatUint(uint64(port), 10),
		"-d", config.Database,
		// Wrap the entire dump in a single transaction so a pipeline failure
		// rolls back cleanly (makes the activity safely retryable) and avoid
		// per-statement autocommit overhead on high-latency links.
		"--single-transaction",
		// Set a savepoint before each statement and roll back to it on error,
		// so a failed statement (e.g. an object that already exists on the
		// destination) is skipped while subsequent statements still apply.
		// psql reports each skipped statement's error on stderr but exits 0,
		// so the caller surfaces those errors from stderr instead of failing.
		// Fatal problems (lost connection, unreadable script) still exit
		// non-zero and fail the pipeline.
		"-v", "ON_ERROR_ROLLBACK=on",
		// Quiet informational chatter; errors still go to stderr.
		"--quiet",
	}
	if config.User != "" {
		args = append(args, "-U", config.User)
	}
	return args
}

func appendTLSEnv(ctx context.Context, cmd *exec.Cmd, config *protos.PostgresConfig, addr pgAddr) {
	hasRootCA := config.RootCa != nil && *config.RootCa != ""
	if !internal.PGMustUseTlsConnection(config) && !hasRootCA {
		return
	}

	// libpq checks the certificate name against the -h value (addr.host).
	// Mirror CreateTlsConfig: a cert presented on an IP connection may not
	// carry a matching IP SAN, so we only do name verification for hostnames.
	_, ipErr := netip.ParseAddr(addr.host)
	hostIsIP := ipErr == nil

	switch {
	case config.SkipCertVerification:
		cmd.Env = append(cmd.Env, "PGSSLMODE=require")
	case hasRootCA && hostIsIP:
		cmd.Env = append(cmd.Env, "PGSSLMODE=verify-ca")
	case hasRootCA:
		cmd.Env = append(cmd.Env, "PGSSLMODE=verify-full")
	case hostIsIP:
		// No CA and an IP host: libpq can't verify the chain without also
		// checking the name (sslrootcert=system forces verify-full), so
		// encryption only.
		cmd.Env = append(cmd.Env, "PGSSLMODE=require")
	default:
		// No CA and a hostname: verify against the system trust store.
		// sslrootcert=system needs libpq 16+.
		cmd.Env = append(cmd.Env, "PGSSLMODE=verify-full", "PGSSLROOTCERT=system")
	}

	if hasRootCA && !config.SkipCertVerification {
		tmpFile, err := os.CreateTemp("", "peerdb-root-ca-*.pem")
		if err != nil {
			slog.WarnContext(ctx, "failed to create temp file for root CA, skipping sslrootcert", slog.Any("error", err))
			return
		}
		if _, err := tmpFile.WriteString(*config.RootCa); err != nil {
			slog.WarnContext(ctx, "failed to write root CA to temp file", slog.Any("error", err))
			tmpFile.Close()
			os.Remove(tmpFile.Name())
			return
		}
		tmpFile.Close()
		cmd.Env = append(cmd.Env, "PGSSLROOTCERT="+tmpFile.Name())
	}
}
