package internal

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/converter"
	ilog "go.temporal.io/sdk/internal/log"
	"go.temporal.io/sdk/internal/common/metrics"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type asyncCompletionTestActivity struct {
	executed atomic.Bool
}

func (a *asyncCompletionTestActivity) Execute(ctx context.Context, _ *commonpb.Payloads) (*commonpb.Payloads, error) {
	a.executed.Store(true)
	return nil, ErrActivityResultPending
}

func (a *asyncCompletionTestActivity) ActivityType() ActivityType {
	return ActivityType{Name: "asyncCompletionTestActivity"}
}

func (a *asyncCompletionTestActivity) GetFunction() interface{} {
	return a.Execute
}

func TestAsyncCompletionPersistSuccess(t *testing.T) {
	t.Parallel()

	var persistCalls atomic.Int32
	registry := newRegistryWithOptions(registryOptions{disableAliasing: true})
	registry.RegisterActivityWithOptions(
		(&asyncCompletionTestActivity{}).Execute,
		RegisterActivityOptions{
			Name: "asyncCompletionTestActivity",
			AsyncCompletion: &AsyncCompletionRegisterOptions{
				PersistTaskToken: func(_ context.Context, info ActivityInfo) error {
					persistCalls.Add(1)
					if len(info.TaskToken) == 0 {
						return errors.New("missing task token")
					}
					return nil
				},
			},
		},
	)

	activityImpl := &asyncCompletionTestActivity{}
	handler := &activityTaskHandlerImpl{
		taskQueueName:    "test-task-queue",
		identity:         "test-identity",
		namespace:        "default",
		logger:           ilog.NewDefaultLogger(),
		registry:         registry,
		dataConverter:    converter.GetDefaultDataConverter(),
		failureConverter: GetDefaultFailureConverter(),
		metricsHandler:   metrics.NopHandler,
		client: &WorkflowClient{
			workflowService: &asyncCompletionNoopService{},
		},
		activityProvider: func(name string) activity {
			if name == "asyncCompletionTestActivity" {
				return activityImpl
			}
			return nil
		},
	}

	now := timestamppb.Now()
	task := &workflowservice.PollActivityTaskQueueResponse{
		TaskToken:    []byte("task-token"),
		ActivityId:   "activity-id",
		ActivityType: &commonpb.ActivityType{Name: "asyncCompletionTestActivity"},
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
			RunId:      "run-id",
		},
		WorkflowType:           &commonpb.WorkflowType{Name: "workflow-type"},
		ScheduledTime:          now,
		StartedTime:            now,
		ScheduleToCloseTimeout: durationpb.New(time.Minute),
		StartToCloseTimeout:    durationpb.New(time.Minute),
	}

	result, err := handler.Execute("test-task-queue", task)
	require.NoError(t, err)
	require.Equal(t, ErrActivityResultPending, result)
	require.Equal(t, int32(1), persistCalls.Load())
	require.True(t, activityImpl.executed.Load())
}

func TestAsyncCompletionPersistFailureSkipsActivity(t *testing.T) {
	t.Parallel()

	persistErr := errors.New("persist failed")
	registry := newRegistryWithOptions(registryOptions{disableAliasing: true})
	registry.RegisterActivityWithOptions(
		(&asyncCompletionTestActivity{}).Execute,
		RegisterActivityOptions{
			Name: "asyncCompletionTestActivity",
			AsyncCompletion: &AsyncCompletionRegisterOptions{
				PersistTaskToken: func(context.Context, ActivityInfo) error {
					return persistErr
				},
			},
		},
	)

	activityImpl := &asyncCompletionTestActivity{}
	handler := &activityTaskHandlerImpl{
		taskQueueName:  "test-task-queue",
		identity:       "test-identity",
		namespace:      "default",
		logger:         ilog.NewDefaultLogger(),
		registry:       registry,
		dataConverter:  converter.GetDefaultDataConverter(),
		failureConverter: GetDefaultFailureConverter(),
		metricsHandler: metrics.NopHandler,
		client: &WorkflowClient{
			workflowService: &asyncCompletionNoopService{},
		},
		activityProvider: func(name string) activity {
			if name == "asyncCompletionTestActivity" {
				return activityImpl
			}
			return nil
		},
	}

	now := timestamppb.Now()
	task := &workflowservice.PollActivityTaskQueueResponse{
		TaskToken:    []byte("task-token"),
		ActivityId:   "activity-id",
		ActivityType: &commonpb.ActivityType{Name: "asyncCompletionTestActivity"},
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: "workflow-id",
			RunId:      "run-id",
		},
		WorkflowType:           &commonpb.WorkflowType{Name: "workflow-type"},
		ScheduledTime:          now,
		StartedTime:            now,
		ScheduleToCloseTimeout: durationpb.New(time.Minute),
		StartToCloseTimeout:    durationpb.New(time.Minute),
	}

	result, err := handler.Execute("test-task-queue", task)
	require.NoError(t, err)
	failed, ok := result.(*workflowservice.RespondActivityTaskFailedRequest)
	require.True(t, ok)
	require.NotNil(t, failed.GetFailure())
	require.False(t, activityImpl.executed.Load())
}

func TestRegisterAsyncCompletionRequiresPersistFunc(t *testing.T) {
	t.Parallel()

	registry := newRegistryWithOptions(registryOptions{disableAliasing: true})
	require.Panics(t, func() {
		registry.RegisterActivityWithOptions(
			func(context.Context) error { return nil },
			RegisterActivityOptions{
				Name:            "badAsyncActivity",
				AsyncCompletion: &AsyncCompletionRegisterOptions{},
			},
		)
	})
}

type asyncCompletionNoopService struct {
	workflowservice.WorkflowServiceClient
}
