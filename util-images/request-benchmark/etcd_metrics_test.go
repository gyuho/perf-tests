/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"flag"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func checkMetrics(t *testing.T, reg prometheus.Gatherer, op string, want ...string) {
	t.Helper()
	rec := httptest.NewRecorder()
	metricsHandler(reg).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, sample := range want {
		line := "request_benchmark_etcd_" + op + "_" + sample
		if !strings.Contains(body, "\n"+line+"\n") {
			t.Errorf("missing sample %q in /metrics", line)
		}
	}
}

func TestRequestMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := newRequestMetrics(reg, "put")
	first := m.start()
	checkMetrics(t, reg, "put", "started_total 1", "in_flight 1", `completed_total{outcome="timeout"} 0`)

	for _, err := range []error{
		context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "timeout"),
		rpctypes.ErrTimeout, rpctypes.ErrTimeoutDueToLeaderFail,
		rpctypes.ErrTimeoutDueToConnectionLost, rpctypes.ErrTimeoutWaitAppliedIndex,
		context.Canceled, status.Error(codes.Canceled, "canceled"),
		status.Error(codes.Unavailable, "unavailable"),
	} {
		m.finish(m.start(), err)
	}
	checkMetrics(t, reg, "put", "started_total 10", "in_flight 1", "duration_seconds_count 0")
	m.finish(first, nil)
	checkMetrics(t, reg, "put", "started_total 10", "in_flight 0", "duration_seconds_count 1",
		`completed_total{outcome="success"} 1`,
		`completed_total{outcome="timeout"} 6`,
		`completed_total{outcome="canceled"} 2`,
		`completed_total{outcome="error"} 1`)
}

func TestEtcdFlagsRejectPositionalArguments(t *testing.T) {
	fs := flag.NewFlagSet("etcd-put", flag.ContinueOnError)
	fs.Int("total-writes", 0, "")
	if _, err := parseEtcdFlags(fs, []string{"extra", "--total-writes=1"}); err == nil {
		t.Fatal("accepted a positional argument that hides the write limit")
	}
}

func TestFailedSeedWrites(t *testing.T) {
	// The init Job must fail if it cannot populate the reader's key range.
	err := runEtcdPut([]string{
		"--endpoints=http://127.0.0.1:1", "--request-timeout=1ns", "--compact-interval=0",
		"--total-writes=2", "--key-count=2", "--concurrency=2",
	})
	if err == nil || !strings.Contains(err.Error(), "0 of 2 PUTs succeeded") {
		t.Fatalf("expected two failed seed writes, got %v", err)
	}
}
