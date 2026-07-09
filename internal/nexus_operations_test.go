package internal

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestNexusOperationContextResolveActivityName verifies that an activity provided to a Nexus
// operation as a function reference is resolved to its registered name using the worker's registry.
// Activities are commonly registered under a custom name via RegisterActivityWithOptions; resolving
// against an empty registry would fall back to the raw Go function name and the server would fail to
// find the activity type when temporalnexus.StartActivity dispatches it.
func TestNexusOperationContextResolveActivityName(t *testing.T) {
	act := func(ctx context.Context, s string) (string, error) { return s, nil }

	reg := newRegistry()
	reg.RegisterActivityWithOptions(act, RegisterActivityOptions{Name: "custom.activity.name"})
	nctx := &NexusOperationContext{registry: reg}

	// A function reference resolves to the registered custom name, not the raw Go function name.
	name, err := nctx.ResolveActivityName(act)
	require.NoError(t, err)
	require.Equal(t, "custom.activity.name", name)

	// A string name passes through unchanged.
	name, err = nctx.ResolveActivityName("some.string.name")
	require.NoError(t, err)
	require.Equal(t, "some.string.name", name)

	// A function that was never registered falls back to its Go function name.
	unregistered := func(ctx context.Context) error { return nil }
	name, err = nctx.ResolveActivityName(unregistered)
	require.NoError(t, err)
	require.NotEmpty(t, name)
	require.NotEqual(t, "custom.activity.name", name)

	// A value that is neither a function nor a string is rejected.
	_, err = nctx.ResolveActivityName(42)
	require.ErrorContains(t, err, "invalid activity")
}
