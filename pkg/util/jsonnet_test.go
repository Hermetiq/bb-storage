package util_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/util"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestUnmarshalConfigurationFromFile(t *testing.T) {
	t.Run("ImportFromSameDirectory", func(t *testing.T) {
		// Imports should be resolved relative to the directory
		// containing the configuration file. Not relative to the
		// working directory of the process.
		directory := t.TempDir()
		require.NoError(t, os.WriteFile(
			filepath.Join(directory, "common.libsonnet"),
			[]byte("{ message: 'Hello' }"),
			0o644,
		))
		configurationPath := filepath.Join(directory, "example.jsonnet")
		require.NoError(t, os.WriteFile(
			configurationPath,
			[]byte("(import 'common.libsonnet').message"),
			0o644,
		))

		var configuration wrapperspb.StringValue
		require.NoError(t, util.UnmarshalConfigurationFromFile(configurationPath, &configuration))
		require.Equal(t, "Hello", configuration.Value)
	})
}
