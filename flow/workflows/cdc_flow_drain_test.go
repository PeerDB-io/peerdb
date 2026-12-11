package peerflow

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/workflows/cdc_state"
)

func drainTestEnvironment(t *testing.T, onStatus ...func(protos.FlowStatus)) *testsuite.TestWorkflowEnvironment {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	updateStatus := func(_ context.Context, _ string, status protos.FlowStatus) (protos.FlowStatus, error) {
		for _, callback := range onStatus {
			callback(status)
		}
		return status, nil
	}
	env.RegisterActivityWithOptions(updateStatus, activity.RegisterOptions{Name: "updateFlowStatusInCatalogActivity"})
	env.OnActivity("updateFlowStatusInCatalogActivity", mock.Anything, mock.Anything, mock.Anything).Return(updateStatus)
	env.RegisterActivity(flowable.DrainActivity)
	return env
}

func assertDrainStatus(t *testing.T, env *testsuite.TestWorkflowEnvironment, status protos.FlowStatus) {
	t.Helper()
	value, err := env.QueryWorkflow(shared.CDCFlowStateQuery)
	require.NoError(t, err)
	var state cdc_state.CDCFlowWorkflowState
	require.NoError(t, value.Get(&state))
	require.Equal(t, status, state.CurrentFlowStatus)
}

func TestPauseDrainWaitsForNormalize(t *testing.T) {
	for _, drain := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary pause", true: "drain retries before paused"}[drain], func(t *testing.T) {
			env := drainTestEnvironment(t)
			if drain {
				env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).
					Return(errors.New("destination unavailable")).Once()
				env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).
					Return(nil).After(10 * time.Second).Once()
			}
			env.RegisterDelayedCallback(func() {
				expected := protos.FlowStatus_STATUS_PAUSED
				if drain {
					expected = protos.FlowStatus_STATUS_DRAINING
				}
				assertDrainStatus(t, env, expected)
			}, 5*time.Second)
			env.RegisterDelayedCallback(func() {
				assertDrainStatus(t, env, protos.FlowStatus_STATUS_PAUSED)
				env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
			}, 20*time.Second)
			initialStatus := protos.FlowStatus_STATUS_PAUSING
			if drain {
				initialStatus = protos.FlowStatus_STATUS_DRAINING
			}
			env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
				&cdc_state.CDCFlowWorkflowState{
					ActiveSignal: model.PauseSignal, CurrentFlowStatus: initialStatus,
				})
			var continueErr *workflow.ContinueAsNewError
			require.ErrorAs(t, env.GetWorkflowError(), &continueErr)
			env.AssertExpectations(t)
			if !drain {
				env.AssertNotCalled(t, "DrainActivity", mock.Anything, mock.Anything, mock.Anything)
			}
		})
	}
}

func TestPauseDrainFailureDoesNotReportPaused(t *testing.T) {
	var statuses []protos.FlowStatus
	env := drainTestEnvironment(t, func(status protos.FlowStatus) { statuses = append(statuses, status) })
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).
		Return(temporal.NewNonRetryableApplicationError("cannot normalize", "test", nil)).Once()
	env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
		&cdc_state.CDCFlowWorkflowState{
			ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_DRAINING,
		})
	require.ErrorContains(t, env.GetWorkflowError(), "cannot normalize")
	require.Equal(t, []protos.FlowStatus{protos.FlowStatus_STATUS_FAILED}, statuses)
	assertDrainStatus(t, env, protos.FlowStatus_STATUS_FAILED)
}

func TestPauseDrainCanBeInterrupted(t *testing.T) {
	var statuses []protos.FlowStatus
	env := drainTestEnvironment(t, func(status protos.FlowStatus) { statuses = append(statuses, status) })
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).
		Return(nil).After(time.Hour)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_DRAINING)
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
	}, time.Second)
	env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
		&cdc_state.CDCFlowWorkflowState{
			ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_DRAINING,
		})
	var continueErr *workflow.ContinueAsNewError
	require.ErrorAs(t, env.GetWorkflowError(), &continueErr)
	assertDrainStatus(t, env, protos.FlowStatus_STATUS_RUNNING)
	require.NotContains(t, statuses, protos.FlowStatus_STATUS_PAUSED)
}

func TestDrainPauseSignalStopsSyncAndSurvivesContinueAsNew(t *testing.T) {
	env := drainTestEnvironment(t)
	env.RegisterActivity(flowable.SyncFlow)
	env.OnActivity(flowable.SyncFlow, mock.Anything, mock.Anything, mock.Anything).
		Return(nil).After(time.Hour)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, &protos.FlowStateChangeRequest{
			RequestedFlowState: protos.FlowStatus_STATUS_PAUSED, Drain: true,
		})
	}, time.Second)
	env.ExecuteWorkflow(func(ctx workflow.Context) (*cdc_state.CDCFlowWorkflowState, error) {
		state := &cdc_state.CDCFlowWorkflowState{CurrentFlowStatus: protos.FlowStatus_STATUS_RUNNING}
		next, err := startCDC(ctx, workflow.GetLogger(ctx), &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
			state, model.FlowSignal.GetSignalChannel(ctx), model.FlowSignalStateChange.GetSignalChannel(ctx))
		if next != nextRunCDC {
			return nil, errors.New("expected continue as new")
		}
		return state, err
	})
	require.NoError(t, env.GetWorkflowError())
	var state cdc_state.CDCFlowWorkflowState
	require.NoError(t, env.GetWorkflowResult(&state))
	require.Equal(t, model.PauseSignal, state.ActiveSignal)
	require.Equal(t, protos.FlowStatus_STATUS_DRAINING, state.CurrentFlowStatus)
}

func TestResumeWhileSyncIsStoppingSkipsDrain(t *testing.T) {
	var env *testsuite.TestWorkflowEnvironment
	env = drainTestEnvironment(t, func(status protos.FlowStatus) {
		if status == protos.FlowStatus_STATUS_DRAINING {
			env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
		}
	})
	env.RegisterActivity(flowable.SyncFlow)
	env.OnActivity(flowable.SyncFlow, mock.Anything, mock.Anything, mock.Anything).
		Return(nil).After(time.Hour)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, &protos.FlowStateChangeRequest{
			RequestedFlowState: protos.FlowStatus_STATUS_PAUSED, Drain: true,
		})
	}, time.Second)
	env.ExecuteWorkflow(func(ctx workflow.Context) (*cdc_state.CDCFlowWorkflowState, error) {
		state := &cdc_state.CDCFlowWorkflowState{CurrentFlowStatus: protos.FlowStatus_STATUS_RUNNING}
		next, err := startCDC(ctx, workflow.GetLogger(ctx), &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
			state, model.FlowSignal.GetSignalChannel(ctx), model.FlowSignalStateChange.GetSignalChannel(ctx))
		if next != nextRunCDC {
			return nil, errors.New("expected continue as new")
		}
		return state, err
	})
	require.NoError(t, env.GetWorkflowError())
	var state cdc_state.CDCFlowWorkflowState
	require.NoError(t, env.GetWorkflowResult(&state))
	require.Equal(t, model.NoopSignal, state.ActiveSignal)
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, state.CurrentFlowStatus)
}

func TestNormalPauseWhileSyncIsStoppingSkipsDrain(t *testing.T) {
	var env *testsuite.TestWorkflowEnvironment
	env = drainTestEnvironment(t, func(status protos.FlowStatus) {
		if status == protos.FlowStatus_STATUS_DRAINING {
			env.SignalWorkflow(model.FlowSignal.Name, model.PauseSignal)
		}
	})
	env.RegisterActivity(flowable.SyncFlow)
	env.OnActivity(flowable.SyncFlow, mock.Anything, mock.Anything, mock.Anything).
		Return(nil).After(time.Hour)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, &protos.FlowStateChangeRequest{
			RequestedFlowState: protos.FlowStatus_STATUS_PAUSED, Drain: true,
		})
	}, time.Second)
	env.ExecuteWorkflow(func(ctx workflow.Context) (*cdc_state.CDCFlowWorkflowState, error) {
		state := &cdc_state.CDCFlowWorkflowState{CurrentFlowStatus: protos.FlowStatus_STATUS_RUNNING}
		next, err := startCDC(ctx, workflow.GetLogger(ctx), &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
			state, model.FlowSignal.GetSignalChannel(ctx), model.FlowSignalStateChange.GetSignalChannel(ctx))
		if next != nextRunCDC {
			return nil, errors.New("expected continue as new")
		}
		return state, err
	})
	require.NoError(t, env.GetWorkflowError())
	var state cdc_state.CDCFlowWorkflowState
	require.NoError(t, env.GetWorkflowResult(&state))
	require.Equal(t, model.PauseSignal, state.ActiveSignal)
	require.Equal(t, protos.FlowStatus_STATUS_PAUSING, state.CurrentFlowStatus)
}

func TestPauseDrainNormalPauseCancelsNormalize(t *testing.T) {
	var statuses []protos.FlowStatus
	env := drainTestEnvironment(t, func(status protos.FlowStatus) { statuses = append(statuses, status) })
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(nil).After(time.Hour)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_DRAINING)
		env.SignalWorkflow(model.FlowSignal.Name, model.PauseSignal)
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_PAUSED)
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
	}, 2*time.Second)
	env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
		&cdc_state.CDCFlowWorkflowState{ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_DRAINING})
	var continueErr *workflow.ContinueAsNewError
	require.ErrorAs(t, env.GetWorkflowError(), &continueErr)
	require.Contains(t, statuses, protos.FlowStatus_STATUS_PAUSING)
	require.Contains(t, statuses, protos.FlowStatus_STATUS_PAUSED)
}

func pausedDrainRequest() *protos.FlowStateChangeRequest {
	return &protos.FlowStateChangeRequest{RequestedFlowState: protos.FlowStatus_STATUS_PAUSED, Drain: true}
}

func executePausedWorkflow(env *testsuite.TestWorkflowEnvironment) {
	env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
		&cdc_state.CDCFlowWorkflowState{ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_PAUSED})
}

func requireContinueAsNew(t *testing.T, env *testsuite.TestWorkflowEnvironment, workflowName string) {
	t.Helper()
	var continueErr *workflow.ContinueAsNewError
	require.ErrorAs(t, env.GetWorkflowError(), &continueErr)
	require.Equal(t, workflowName, continueErr.WorkflowType.Name)
}

func queryDrainState(t *testing.T, env *testsuite.TestWorkflowEnvironment) cdc_state.CDCFlowWorkflowState {
	t.Helper()
	value, err := env.QueryWorkflow(shared.CDCFlowStateQuery)
	require.NoError(t, err)
	var state cdc_state.CDCFlowWorkflowState
	require.NoError(t, value.Get(&state))
	return state
}

// A drain request on a paused mirror runs DrainActivity in the same run and returns to PAUSED.
func TestPausedMirrorDrainRunsThenPauses(t *testing.T) {
	var statuses []protos.FlowStatus
	env := drainTestEnvironment(t, func(status protos.FlowStatus) { statuses = append(statuses, status) })
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(nil).After(10 * time.Second).Once()
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_PAUSED)
		env.SignalWorkflow(model.FlowSignalStateChange.Name, pausedDrainRequest())
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_DRAINING)
		// a second drain request while draining is ignored
		env.SignalWorkflow(model.FlowSignalStateChange.Name, pausedDrainRequest())
	}, 5*time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_PAUSED)
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
	}, 20*time.Second)
	executePausedWorkflow(env)
	requireContinueAsNew(t, env, "CDCFlowWorkflow")
	env.AssertExpectations(t)
	require.Equal(t, []protos.FlowStatus{
		protos.FlowStatus_STATUS_PAUSED, protos.FlowStatus_STATUS_DRAINING,
		protos.FlowStatus_STATUS_PAUSED, protos.FlowStatus_STATUS_RUNNING,
	}, statuses)
}

// A resume during a drain that started from PAUSED cancels the drain and resumes the mirror.
func TestPausedMirrorDrainCanBeInterrupted(t *testing.T) {
	env := drainTestEnvironment(t)
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(nil).After(time.Hour)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, pausedDrainRequest())
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_DRAINING)
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
	}, 5*time.Second)
	executePausedWorkflow(env)
	requireContinueAsNew(t, env, "CDCFlowWorkflow")
	state := queryDrainState(t, env)
	require.Equal(t, model.NoopSignal, state.ActiveSignal)
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, state.CurrentFlowStatus)
}

// A pause request without drain on a paused mirror is ignored.
func TestPausedMirrorPauseWithoutDrainStaysPaused(t *testing.T) {
	env := drainTestEnvironment(t)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name,
			&protos.FlowStateChangeRequest{RequestedFlowState: protos.FlowStatus_STATUS_PAUSED})
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_PAUSED)
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
	}, 2*time.Second)
	executePausedWorkflow(env)
	requireContinueAsNew(t, env, "CDCFlowWorkflow")
	assertDrainStatus(t, env, protos.FlowStatus_STATUS_RUNNING)
}

// A terminate sent in the same workflow task as the drain request cancels the drain and drops the mirror.
func TestPausedMirrorDrainThenTerminateDrops(t *testing.T) {
	env := drainTestEnvironment(t)
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(nil).After(time.Hour).Maybe()
	env.RegisterActivity(flowable.UpdateCDCConfigInCatalogActivity)
	env.OnActivity(flowable.UpdateCDCConfigInCatalogActivity, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, pausedDrainRequest())
		env.SignalWorkflow(model.FlowSignalStateChange.Name,
			&protos.FlowStateChangeRequest{RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING})
	}, time.Second)
	// processTerminate reads SyncFlowOptions to build the drop config.
	env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
		&cdc_state.CDCFlowWorkflowState{
			ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_PAUSED,
			SyncFlowOptions: &protos.SyncFlowOptions{},
		})
	requireContinueAsNew(t, env, "DropFlowWorkflow")
	require.Equal(t, model.TerminateSignal, queryDrainState(t, env).ActiveSignal)
}

// A resume sent with the drain request resumes the mirror. It must not continue as new in DRAINING
// with a NoopSignal, which would send the next run into setup and snapshot.
func TestPausedMirrorDrainThenResumeResumes(t *testing.T) {
	env := drainTestEnvironment(t)
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(nil).After(time.Hour).Maybe()
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, pausedDrainRequest())
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
	}, time.Second)
	executePausedWorkflow(env)
	requireContinueAsNew(t, env, "CDCFlowWorkflow")
	state := queryDrainState(t, env)
	require.Equal(t, model.NoopSignal, state.ActiveSignal)
	require.Equal(t, protos.FlowStatus_STATUS_RUNNING, state.CurrentFlowStatus)
}

// A config update that arrives during a drain does not cancel it: the drain completes, then the
// update is applied and resumes the mirror.
func TestConfigUpdateDuringDrainIsAppliedAfterDrain(t *testing.T) {
	var statuses []protos.FlowStatus
	env := drainTestEnvironment(t, func(status protos.FlowStatus) { statuses = append(statuses, status) })
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(nil).After(10 * time.Second).Once()
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, pausedDrainRequest())
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_DRAINING)
		env.SignalWorkflow(model.CDCDynamicPropertiesSignal.Name, &protos.CDCFlowConfigUpdate{BatchSize: 42})
	}, 5*time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_DRAINING)
	}, 8*time.Second)
	env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
		&cdc_state.CDCFlowWorkflowState{
			ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_PAUSED,
			SyncFlowOptions: &protos.SyncFlowOptions{},
		})
	requireContinueAsNew(t, env, "CDCFlowWorkflow")
	env.AssertExpectations(t)
	state := queryDrainState(t, env)
	require.Equal(t, uint32(42), state.SyncFlowOptions.BatchSize)
	require.Nil(t, state.FlowConfigUpdate)
	require.Equal(t, model.NoopSignal, state.ActiveSignal)
	require.Equal(t, []protos.FlowStatus{
		protos.FlowStatus_STATUS_PAUSED, protos.FlowStatus_STATUS_DRAINING,
		protos.FlowStatus_STATUS_PAUSED, protos.FlowStatus_STATUS_RUNNING,
	}, statuses)
}

// A terminate queued behind the resume that interrupts a drain is handled before the workflow
// continues as new, so it drops the mirror instead of being lost with the resume.
func TestTerminateBehindResumeDuringDrainDrops(t *testing.T) {
	env := drainTestEnvironment(t)
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(nil).After(time.Hour).Maybe()
	env.RegisterActivity(flowable.UpdateCDCConfigInCatalogActivity)
	env.OnActivity(flowable.UpdateCDCConfigInCatalogActivity, mock.Anything, mock.Anything).Return(nil)
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(model.FlowSignalStateChange.Name, pausedDrainRequest())
	}, time.Second)
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_DRAINING)
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
		env.SignalWorkflow(model.FlowSignalStateChange.Name,
			&protos.FlowStateChangeRequest{RequestedFlowState: protos.FlowStatus_STATUS_TERMINATING})
	}, 5*time.Second)
	env.ExecuteWorkflow(CDCFlowWorkflow, &protos.FlowConnectionConfigsCore{FlowJobName: "drain-test"},
		&cdc_state.CDCFlowWorkflowState{
			ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_PAUSED,
			SyncFlowOptions: &protos.SyncFlowOptions{},
		})
	requireContinueAsNew(t, env, "DropFlowWorkflow")
	require.Equal(t, model.TerminateSignal, queryDrainState(t, env).ActiveSignal)
}

// The drain gets the sync options, whose table mappings include tables added after the mirror was
// created; the workflow's cfg keeps only the original ones.
func TestDrainReceivesCurrentTableMappings(t *testing.T) {
	env := drainTestEnvironment(t)
	var drained []string
	env.OnActivity(flowable.DrainActivity, mock.Anything, mock.Anything, mock.Anything).Return(
		func(_ context.Context, _ *protos.FlowConnectionConfigsCore, options *protos.SyncFlowOptions) error {
			for _, tableMapping := range options.GetTableMappings() {
				drained = append(drained, tableMapping.SourceTableIdentifier)
			}
			return nil
		}).Once()
	env.RegisterDelayedCallback(func() {
		assertDrainStatus(t, env, protos.FlowStatus_STATUS_PAUSED)
		env.SignalWorkflow(model.FlowSignal.Name, model.NoopSignal)
	}, time.Second)
	env.ExecuteWorkflow(CDCFlowWorkflow,
		&protos.FlowConnectionConfigsCore{
			FlowJobName:   "drain-test",
			TableMappings: []*protos.TableMapping{{SourceTableIdentifier: "public.original"}},
		},
		&cdc_state.CDCFlowWorkflowState{
			ActiveSignal: model.PauseSignal, CurrentFlowStatus: protos.FlowStatus_STATUS_DRAINING,
			SyncFlowOptions: &protos.SyncFlowOptions{TableMappings: []*protos.TableMapping{
				{SourceTableIdentifier: "public.original"}, {SourceTableIdentifier: "public.added"},
			}},
		})
	requireContinueAsNew(t, env, "CDCFlowWorkflow")
	env.AssertExpectations(t)
	require.Equal(t, []string{"public.original", "public.added"}, drained)
}
