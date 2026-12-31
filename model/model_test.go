package model

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// A node decides what it answers, so an answer of the wrong type must not panic.
func TestResultOfWrongType(t *testing.T) {
	for _, result := range []string{`12`, `true`, `{"a":1}`, `["0xaa"]`} {
		v := &JsonRpcResult{}
		require.NoError(t, json.Unmarshal([]byte(`{"result":`+result+`}`), v))
		s, err := v.ToString()
		require.Error(t, err, result)
		require.Empty(t, s)
	}
	for _, result := range []string{`12`, `true`, `"0xaa"`, `["0xaa"]`, `null`, `{}`} {
		v := &JsonRpcResult{}
		require.NoError(t, json.Unmarshal([]byte(`{"result":`+result+`}`), v))
		require.Nil(t, v.ToBlock(), result)
	}
}

func TestResultOfRightType(t *testing.T) {
	v := &JsonRpcResult{Result: "0xaa"}
	s, err := v.ToString()
	require.NoError(t, err)
	require.Equal(t, "0xaa", s)

	s, err = (&JsonRpcResult{}).ToString()
	require.NoError(t, err, "null is an empty string")
	require.Empty(t, s)

	require.NoError(t, json.Unmarshal([]byte(`{"result":{"block":{"header":{"number":"0x5"}}}}`), v))
	require.Equal(t, "0x5", v.ToBlock().Block.Header.Number)
}
