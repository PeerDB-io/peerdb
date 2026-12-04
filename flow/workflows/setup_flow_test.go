package peerflow

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/PeerDB-io/peerdb/flow/shared/exceptions"
)

// A setup child whose activity failed non-retryably must not be rerun by the
// parent's retry policy (CDCFlowWorkflow allows 20 attempts), while other
// failures still are.
func TestSetupFlowErrorStopsChildRetries(t *testing.T) {
	notAvailable := exceptions.ApplicationErrorTypeIrrecoverableExtensionNotAvailable.String()
	for name, tc := range map[string]struct {
		activityErr error
		retried     bool
	}{
		"non-retryable": {temporal.NewNonRetryableApplicationError("extension postgis is not available", notAvailable, nil), false},
		"retryable":     {errors.New("connection reset"), true},
	} {
		t.Run(name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterActivityWithOptions(func(context.Context) error { return tc.activityErr },
				activity.RegisterOptions{Name: "failing"})
			attempts := 0
			env.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				attempts++
				ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
					StartToCloseTimeout: time.Minute,
					RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
				})
				err := workflow.ExecuteActivity(ctx, "failing").Get(ctx, nil)
				return wrapSetupFlowError(fmt.Errorf("failed to run pg_dump schema migration: %w", err))
			}, workflow.RegisterOptions{Name: "setup"})

			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
					RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 3},
				})
				return workflow.ExecuteChildWorkflow(ctx, "setup").Get(ctx, nil)
			})

			require.True(t, env.IsWorkflowCompleted())
			err := env.GetWorkflowError()
			require.ErrorContains(t, err, "failed to execute setup flow")
			// The test environment reruns a failed child only once, whatever
			// MaximumAttempts says, so a retry shows as more than one attempt.
			if tc.retried {
				require.Greater(t, attempts, 1)
			} else {
				require.Equal(t, 1, attempts)
				appErr, ok := errors.AsType[*temporal.ApplicationError](err)
				require.True(t, ok)
				require.Equal(t, notAvailable, appErr.Type())
				require.ErrorContains(t, err, "extension postgis is not available")
			}
		})
	}
}
