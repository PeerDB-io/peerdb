package cmd

import (
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInstallCommandLine(t *testing.T) {
	t.Parallel()

	require.Equal(t, "psql -X -1 -v ON_ERROR_STOP=1 -v role=peerdb -f peerdb_ddl_capture.sql", installCommandLine("peerdb"))
	require.Equal(t, `psql -X -1 -v ON_ERROR_STOP=1 -v 'role=O'\''Brien' -f peerdb_ddl_capture.sql`, installCommandLine("O'Brien"))

	// the shell hands psql each argument as InstallCommand gives it
	for _, role := range []string{"Mixed.Case@host", "it's", "two words", `$HOME;"x"`, "a\nb", ""} {
		line := installCommandLine(role)
		require.True(t, strings.HasPrefix(line, "psql "), line)
		script := `printf '%s\n' ` + strings.TrimPrefix(line, "psql ")
		out, err := exec.CommandContext(t.Context(), "sh", "-c", script).Output()
		require.NoError(t, err)
		require.Equal(t, "-X\n-1\n-v\nON_ERROR_STOP=1\n-v\nrole="+role+"\n-f\npeerdb_ddl_capture.sql\n", string(out))
	}
}
