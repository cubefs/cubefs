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

package objectnode

import (
	"net/http"
	"testing"

	"github.com/cubefs/cubefs/proto"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
)

func TestGetRequestPeerIP(t *testing.T) {
	cases := []struct {
		name       string
		remoteAddr string
		headers    map[string]string
		expect     string
	}{
		{
			name:       "ipv4 peer",
			remoteAddr: "203.0.113.9:40001",
			expect:     "203.0.113.9",
		},
		{
			name:       "ipv6 peer",
			remoteAddr: "[2001:db8::1]:40001",
			expect:     "2001:db8::1",
		},
		{
			name:       "peer without port",
			remoteAddr: "203.0.113.9",
			expect:     "203.0.113.9",
		},
		{
			name:       "x-real-ip is not trusted",
			remoteAddr: "203.0.113.9:40001",
			headers:    map[string]string{"X-Real-Ip": "192.168.1.10"},
			expect:     "203.0.113.9",
		},
		{
			name:       "x-forwarded-for is not trusted",
			remoteAddr: "203.0.113.9:40001",
			headers:    map[string]string{"X-Forwarded-For": "192.168.1.10, 203.0.113.9"},
			expect:     "203.0.113.9",
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, err := http.NewRequest(http.MethodGet, "http://127.0.0.1/bucket/key", nil)
			require.NoError(t, err)
			r.RemoteAddr = c.remoteAddr
			for k, v := range c.headers {
				r.Header.Set(k, v)
			}
			require.Equal(t, c.expect, getRequestPeerIP(r))
		})
	}
}

func TestRequestParamSourceIP(t *testing.T) {
	r, err := http.NewRequest(http.MethodGet, "http://127.0.0.1/bucket/key", nil)
	require.NoError(t, err)
	r.RemoteAddr = "203.0.113.9:40001"
	r.Header.Set("X-Real-Ip", "192.168.1.10")
	r.Header.Set("X-Forwarded-For", "192.168.1.11")
	r = mux.SetURLVars(r, map[string]string{
		ContextKeyBucket:        "bucket",
		ContextKeyObject:        "key",
		ContextKeyRequestAction: proto.OSSGetObjectAction.String(),
	})

	param := ParseRequestParam(r)
	require.Equal(t, "203.0.113.9", param.sourceIP)
}
