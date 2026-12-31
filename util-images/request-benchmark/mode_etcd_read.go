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
	"bytes"
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/klog/v2"
)

func runEtcdRead(args []string) error {
	fs := flag.NewFlagSet("etcd-read", flag.ExitOnError)
	klog.InitFlags(fs)

	prefix := fs.String("key-prefix", defaultEtcdKeyPrefix, "Prefix of the keys written by etcd-put.")
	keyCount := fs.Int("key-count", defaultEtcdKeyCount, "Number of keys under the prefix.")
	getQPS := fs.Float64("get-qps", 0, "Maximum single-key GETs per second (0 disables GET).")
	listQPS := fs.Float64("list-qps", 0, "Maximum full prefix scans per second (0 disables LIST).")
	pageSize := fs.Int64("list-page-size", 500, "Maximum keys per LIST page.")
	timeout := fs.Duration("request-timeout", 5*time.Second, "Timeout for one GET or LIST page.")
	metricsAddress := fs.String("metrics-address", "", "Listen address for Prometheus read metrics (empty to disable).")

	endpoints, err := parseEtcdFlags(fs, args)
	if err != nil {
		return err
	}
	reader := etcdReader{prefix: *prefix, keyCount: *keyCount, pageSize: *pageSize, timeout: *timeout}
	if err := reader.validate(*getQPS, *listQPS); err != nil {
		return err
	}

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer cli.Close()
	reader.kv = cli

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *metricsAddress != "" {
		reg := prometheus.NewRegistry()
		if *getQPS > 0 {
			reader.getMetrics = newRequestMetrics(reg, "get")
		}
		if *listQPS > 0 {
			reader.listMetrics = newRequestMetrics(reg, "list")
			reader.pageMetrics = newRequestMetrics(reg, "list_page")
		}
		server, err := serveMetrics(*metricsAddress, reg)
		if err != nil {
			return err
		}
		defer server.Close()
	}

	var wg sync.WaitGroup
	if *getQPS > 0 {
		wg.Go(func() {
			index := 0
			runReads(ctx, "GET", *getQPS, func() error {
				err := reader.getKey(ctx, index)
				index = (index + 1) % reader.keyCount
				return err
			})
		})
	}
	if *listQPS > 0 {
		wg.Go(func() {
			runReads(ctx, "LIST", *listQPS, func() error { return reader.listPrefix(ctx) })
		})
	}
	wg.Wait()
	return nil
}

// Separate workers let GETs continue during a LIST. Only one scan runs at a time.
func runReads(ctx context.Context, op string, qps float64, read func() error) {
	limiter := flowcontrol.NewTokenBucketRateLimiter(float32(qps), 1)
	for limiter.Wait(ctx) == nil {
		if err := read(); err != nil && ctx.Err() == nil {
			klog.Warningf("etcd %s failed: %v", op, err)
		}
	}
}

type etcdReader struct {
	kv          clientv3.KV
	prefix      string
	keyCount    int
	pageSize    int64
	timeout     time.Duration
	getMetrics  *requestMetrics
	listMetrics *requestMetrics
	pageMetrics *requestMetrics
}

func (r *etcdReader) validate(getQPS, listQPS float64) error {
	if r.prefix == "" || r.keyCount <= 0 {
		return fmt.Errorf("provide a nonempty --key-prefix and a positive --key-count")
	}
	if r.timeout <= 0 {
		return fmt.Errorf("--request-timeout must be positive")
	}
	for _, qps := range []float64{getQPS, listQPS} {
		if qps < 0 || qps > math.MaxFloat32 || math.IsNaN(qps) {
			return fmt.Errorf("--get-qps and --list-qps must be finite and nonnegative")
		}
	}
	if getQPS == 0 && listQPS == 0 {
		return fmt.Errorf("set --get-qps or --list-qps to enable reads")
	}
	if listQPS > 0 && r.pageSize <= 0 {
		return fmt.Errorf("--list-page-size must be positive when LIST is enabled")
	}
	return nil
}

func (r *etcdReader) getKey(ctx context.Context, index int) error {
	key := etcdKey(r.prefix, uint64(index))
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	start := r.getMetrics.start()
	resp, err := r.kv.Get(ctx, key)
	elapsed := time.Since(start)
	if err == nil && (len(resp.Kvs) != 1 || string(resp.Kvs[0].GetKey()) != key) {
		err = fmt.Errorf("GET did not return key %q", key)
	}
	r.getMetrics.record(elapsed, err)
	return err
}

func (r *etcdReader) listPage(ctx context.Context, key, end string, rev int64) (*clientv3.GetResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	start := r.pageMetrics.start()
	resp, err := r.kv.Get(ctx, key, clientv3.WithRange(end), clientv3.WithLimit(r.pageSize), clientv3.WithRev(rev))
	// Only the full LIST timer includes page validation.
	elapsed := time.Since(start)
	if err == nil {
		err = r.validatePage(key, resp)
	}
	r.pageMetrics.record(elapsed, err)
	return resp, err
}

func (r *etcdReader) validatePage(start string, resp *clientv3.GetResponse) error {
	kvs := resp.Kvs
	if len(kvs) == 0 || int64(len(kvs)) > r.pageSize {
		return fmt.Errorf("LIST page at %q returned %d keys, expected 1 to %d", start, len(kvs), r.pageSize)
	}
	if resp.Header.GetRevision() <= 0 {
		return fmt.Errorf("LIST page at %q has no revision", start)
	}
	if bytes.Compare(kvs[0].GetKey(), []byte(start)) < 0 || !bytes.HasPrefix(kvs[len(kvs)-1].GetKey(), []byte(r.prefix)) {
		return fmt.Errorf("LIST page at %q returned keys outside the requested range", start)
	}
	// A duplicate can mask a missing key in the total count.
	for i := 1; i < len(kvs); i++ {
		if bytes.Compare(kvs[i-1].GetKey(), kvs[i].GetKey()) >= 0 {
			return fmt.Errorf("LIST keys at %q are not strictly increasing", start)
		}
	}
	return nil
}

func (r *etcdReader) listPrefix(ctx context.Context) (err error) {
	start := r.listMetrics.start()
	defer func() { r.listMetrics.finish(start, err) }()

	key, end := r.prefix, clientv3.GetPrefixRangeEnd(r.prefix)
	var rev int64
	count := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		resp, err := r.listPage(ctx, key, end, rev)
		if err != nil {
			return err
		}
		count += len(resp.Kvs)
		if !resp.More {
			if count != r.keyCount {
				return fmt.Errorf("LIST returned %d keys, expected %d", count, r.keyCount)
			}
			return nil
		}
		if count >= r.keyCount {
			return fmt.Errorf("LIST contains more than %d keys under %q", r.keyCount, r.prefix)
		}
		// Keep the first revision. Later headers can reflect concurrent writes.
		if rev == 0 {
			rev = resp.Header.GetRevision()
		}
		// Range starts are inclusive. A trailing NUL skips exactly the last key.
		key = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
	}
}
