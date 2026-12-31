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
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

type requestMetrics struct {
	started   prometheus.Counter
	completed *prometheus.CounterVec
	inFlight  prometheus.Gauge
	duration  prometheus.Histogram
}

func newRequestMetrics(reg prometheus.Registerer, op string) *requestMetrics {
	// A LIST can span hundreds of pages, each with its own timeout.
	buckets := prometheus.ExponentialBucketsRange(0.0001, 10, 51)
	if op == "list" {
		buckets = prometheus.ExponentialBucketsRange(0.0001, 1000, 71)
	}
	prefix := "request_benchmark_etcd_" + op + "_"
	m := &requestMetrics{
		started: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "started_total",
			Help: "Number of requests started by the client.",
		}),
		completed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: prefix + "completed_total",
			Help: "Number of completed requests by client outcome.",
		}, []string{"outcome"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: prefix + "in_flight",
			Help: "Number of requests in progress.",
		}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    prefix + "duration_seconds",
			Help:    "Client latency of successful requests in seconds.",
			Buckets: buckets,
		}),
	}
	// Without a zero sample, increase() misses the first error of each kind.
	for _, outcome := range []string{"success", "timeout", "canceled", "error"} {
		m.completed.WithLabelValues(outcome)
	}
	reg.MustRegister(m.started, m.completed, m.inFlight, m.duration)
	return m
}

func metricsHandler(reg prometheus.Gatherer) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return mux
}

func serveMetrics(address string, reg prometheus.Gatherer) (*http.Server, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	server := &http.Server{Handler: metricsHandler(reg), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			klog.Errorf("Serving etcd client metrics: %v", err)
		}
	}()
	return server, nil
}

func (m *requestMetrics) start() time.Time {
	if m == nil {
		return time.Time{}
	}
	m.started.Inc()
	m.inFlight.Inc()
	return time.Now()
}

func (m *requestMetrics) finish(start time.Time, err error) {
	if m != nil {
		m.record(time.Since(start), err)
	}
}

func (m *requestMetrics) record(elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	m.inFlight.Dec()
	outcome := "error"
	switch {
	case err == nil:
		outcome = "success"
		m.duration.Observe(elapsed.Seconds())
	case isTimeout(err):
		outcome = "timeout"
	case errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled:
		outcome = "canceled"
	}
	m.completed.WithLabelValues(outcome).Inc()
}

func isTimeout(err error) bool {
	// etcd also uses Unavailable for failures unrelated to timeouts.
	return errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded ||
		errors.Is(err, rpctypes.ErrTimeout) || errors.Is(err, rpctypes.ErrTimeoutDueToLeaderFail) ||
		errors.Is(err, rpctypes.ErrTimeoutDueToConnectionLost) || errors.Is(err, rpctypes.ErrTimeoutWaitAppliedIndex)
}
