// Copyright 2026 The CubeFS Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGetSlice(t *testing.T) {
	cfg := LoadConfigString(`{"list":["a","b"],"str":"a","num":1}`)
	require.Equal(t, []interface{}{"a", "b"}, cfg.GetSlice("list"))
	require.Empty(t, cfg.GetSlice("missing"))
	require.NotPanics(t, func() { require.Empty(t, cfg.GetSlice("str")) })
	require.NotPanics(t, func() { require.Empty(t, cfg.GetSlice("num")) })
}

func TestGetStringSlice(t *testing.T) {
	cfg := LoadConfigString(`{"list":["a","b"],"str":"a","nums":[1,2],"mixed":["a",1]}`)
	require.Equal(t, []string{"a", "b"}, cfg.GetStringSlice("list"))
	require.Empty(t, cfg.GetStringSlice("missing"))
	require.NotPanics(t, func() { require.Empty(t, cfg.GetStringSlice("str")) })
	require.NotPanics(t, func() { require.Empty(t, cfg.GetStringSlice("nums")) })
	require.NotPanics(t, func() { require.Empty(t, cfg.GetStringSlice("mixed")) })
}
