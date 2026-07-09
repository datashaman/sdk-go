package internal

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/api/workflowservice/v1"
)

// headerCheckInterceptor is a ClientInterceptor that verifies the header is
// present on the context when ExecuteActivity is called. This ensures that
// contextWithNewHeader is called before the interceptor chain runs, so
// interceptors (like the tracing interceptor) can read/write headers.
type headerCheckInterceptor struct {
	ClientInterceptorBase
	headerWasPresent bool
}

func (h *headerCheckInterceptor) InterceptClient(next ClientOutboundInterceptor) ClientOutboundInterceptor {
	return &headerCheckOutbound{
		ClientOutboundInterceptorBase: ClientOutboundInterceptorBase{Next: next},
		parent:                        h,
	}
}

type headerCheckOutbound struct {
	ClientOutboundInterceptorBase
	parent *headerCheckInterceptor
}

func (h *headerCheckOutbound) ExecuteActivity(
	ctx context.Context,
	in *ClientExecuteActivityInput,
) (ClientActivityHandle, error) {
	h.parent.headerWasPresent = Header(ctx) != nil
	// Return an error to short-circuit the rest of the chain (avoids needing a
	// real gRPC connection for the base interceptor).
	return nil, fmt.Errorf("short-circuit")
}

func TestExecuteActivityHeaderAvailableToInterceptors(t *testing.T) {
	interceptor := &headerCheckInterceptor{}

	client := NewServiceClient(nil, nil, ClientOptions{
		Interceptors: []ClientInterceptor{interceptor},
	})
	// Pre-set capabilities so ensureInitialized doesn't make a gRPC call.
	client.capabilities = &workflowservice.GetSystemInfoResponse_Capabilities{}

	// Register a dummy activity so getValidatedActivityFunction succeeds.
	dummyActivity := func(ctx context.Context) error { return nil }
	client.registry.RegisterActivityWithOptions(dummyActivity, RegisterActivityOptions{})

	_, err := client.ExecuteActivity(context.Background(), ClientStartActivityOptions{
		TaskQueue:           "test-tq",
		ID:                  "test-activity-id",
		StartToCloseTimeout: 1,
	}, dummyActivity)
	// We expect the short-circuit error from our interceptor.
	require.ErrorContains(t, err, "short-circuit")
	require.True(t, interceptor.headerWasPresent,
		"Header should be set on context before interceptor chain runs")
}

// activityTypeCaptureInterceptor records the resolved activity type ExecuteActivity dispatches and
// short-circuits the chain (so no real gRPC connection is needed).
type activityTypeCaptureInterceptor struct {
	ClientInterceptorBase
	captured *string
}

func (i *activityTypeCaptureInterceptor) InterceptClient(next ClientOutboundInterceptor) ClientOutboundInterceptor {
	return &activityTypeCaptureOutbound{
		ClientOutboundInterceptorBase: ClientOutboundInterceptorBase{Next: next},
		captured:                      i.captured,
	}
}

type activityTypeCaptureOutbound struct {
	ClientOutboundInterceptorBase
	captured *string
}

func (o *activityTypeCaptureOutbound) ExecuteActivity(
	ctx context.Context,
	in *ClientExecuteActivityInput,
) (ClientActivityHandle, error) {
	*o.captured = in.ActivityType
	return nil, fmt.Errorf("short-circuit")
}

// TestExecuteActivityResolvesNameViaSuppliedRegistry verifies that when a registry is supplied on the
// options (as temporalnexus does with the worker registry), ExecuteActivity resolves an activity
// function reference to the name it was registered under there — even though the client's own
// registry does not know that activity. Without the supplied registry it would fall back to the raw
// Go function name.
func TestExecuteActivityResolvesNameViaSuppliedRegistry(t *testing.T) {
	var capturedType string
	interceptor := &activityTypeCaptureInterceptor{captured: &capturedType}

	client := NewServiceClient(nil, nil, ClientOptions{
		Interceptors: []ClientInterceptor{interceptor},
	})
	client.capabilities = &workflowservice.GetSystemInfoResponse_Capabilities{}

	// The activity is registered under a custom name in a separate (worker) registry, not the
	// client's own registry.
	act := func(ctx context.Context, s string) (string, error) { return s, nil }
	workerRegistry := newRegistry()
	workerRegistry.RegisterActivityWithOptions(act, RegisterActivityOptions{Name: "custom.activity.name"})

	opts := ClientStartActivityOptions{
		TaskQueue:           "test-tq",
		ID:                  "test-activity-id",
		StartToCloseTimeout: 1,
	}
	SetRegistryFromNexusOperationContext(&opts, &NexusOperationContext{registry: workerRegistry})

	_, err := client.ExecuteActivity(context.Background(), opts, act, "hello")
	require.ErrorContains(t, err, "short-circuit")
	require.Equal(t, "custom.activity.name", capturedType)
}
