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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type fakeKV struct {
	clientv3.KV
	get func(op clientv3.Op) (*clientv3.GetResponse, error)
}

func (kv fakeKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return kv.get(clientv3.OpGet(key, opts...))
}

func page(rev int64, more bool, keys ...string) *clientv3.GetResponse {
	resp := &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: rev}, More: more}
	for _, key := range keys {
		resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{Key: []byte(key)})
	}
	return resp
}

func TestPageSizeOnlyAppliesToList(t *testing.T) {
	r := etcdReader{prefix: "/pods/", keyCount: 10, timeout: time.Second}
	if err := r.validate(1, 0); err != nil {
		t.Fatalf("GET with LIST disabled: %v", err)
	}
	if err := r.validate(1, 0.2); err == nil {
		t.Fatal("accepted a zero page size with LIST enabled")
	}
}

func TestGetKey(t *testing.T) {
	reg := prometheus.NewRegistry()
	kv := fakeKV{get: func(op clientv3.Op) (*clientv3.GetResponse, error) {
		if op.IsSerializable() || op.Rev() != 0 || len(op.RangeBytes()) != 0 {
			t.Fatal("expected a linearizable single-key GET")
		}
		switch key := string(op.KeyBytes()); key {
		case "/pods/00000007":
			return page(10, false, key), nil
		case "/pods/00000009":
			return page(10, false, "/pods/00000010"), nil
		}
		return page(10, false), nil
	}}
	r := etcdReader{kv: kv, prefix: "/pods/", timeout: time.Second, getMetrics: newRequestMetrics(reg, "get")}
	if err := r.getKey(t.Context(), 7); err != nil {
		t.Fatal(err)
	}
	if err := r.getKey(t.Context(), 8); err == nil {
		t.Fatal("missing key counted as a successful GET")
	}
	if err := r.getKey(t.Context(), 9); err == nil {
		t.Fatal("wrong key counted as a successful GET")
	}
	checkMetrics(t, reg, "get", "started_total 3", "duration_seconds_count 1", `completed_total{outcome="error"} 2`)
}

func TestListPrefix(t *testing.T) {
	reg := prometheus.NewRegistry()
	// New writes change the header revision between pages.
	pages := []struct {
		start string
		rev   int64
		resp  *clientv3.GetResponse
	}{
		{"/pods/", 0, page(10, true, "/pods/a", "/pods/b")},
		{"/pods/b\x00", 10, page(11, true, "/pods/b\x00", "/pods/c")},
		{"/pods/c\x00", 10, page(12, false, "/pods/d")},
	}
	kv := fakeKV{get: func(op clientv3.Op) (*clientv3.GetResponse, error) {
		if len(pages) == 0 {
			t.Fatal("requested a page after the end of the range")
		}
		want := pages[0]
		pages = pages[1:]
		if string(op.KeyBytes()) != want.start || string(op.RangeBytes()) != "/pods0" ||
			op.Rev() != want.rev || op.Limit() != 2 || op.IsSerializable() {
			t.Fatalf("unexpected range [%q, %q) at revision %d with limit %d", op.KeyBytes(), op.RangeBytes(), op.Rev(), op.Limit())
		}
		return want.resp, nil
	}}
	r := etcdReader{
		kv: kv, prefix: "/pods/", keyCount: 5, pageSize: 2, timeout: time.Second,
		listMetrics: newRequestMetrics(reg, "list"),
		pageMetrics: newRequestMetrics(reg, "list_page"),
	}
	if err := r.listPrefix(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(pages) != 0 {
		t.Fatalf("skipped %d pages", len(pages))
	}
	checkMetrics(t, reg, "list", "started_total 1", "in_flight 0", "duration_seconds_count 1")
	checkMetrics(t, reg, "list_page", "started_total 3", "in_flight 0", "duration_seconds_count 3")
}

func TestIncompleteList(t *testing.T) {
	for _, tc := range []struct {
		name    string
		resp    *clientv3.GetResponse
		err     error
		outcome string
		pageOK  bool
	}{
		{"compacted", nil, rpctypes.ErrCompacted, "error", false},
		{"timeout", nil, context.DeadlineExceeded, "timeout", false},
		{"canceled", nil, context.Canceled, "canceled", false},
		{"empty page", page(11, true), nil, "error", false},
		{"exceeds page size", page(11, false, "/pods/c", "/pods/d", "/pods/e"), nil, "error", false},
		{"missing revision", page(0, true, "/pods/c"), nil, "error", false},
		{"nonadvancing cursor", page(11, true, "/pods/b"), nil, "error", false},
		{"duplicate keys", page(11, false, "/pods/c", "/pods/c"), nil, "error", false},
		{"unordered keys", page(11, false, "/pods/d", "/pods/c"), nil, "error", false},
		{"outside prefix", page(11, false, "/pods/c", "/pods0"), nil, "error", false},
		{"short scan", page(11, false, "/pods/c"), nil, "error", true},
		{"extra keys", page(11, true, "/pods/c", "/pods/d"), nil, "error", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			calls := 0
			kv := fakeKV{get: func(clientv3.Op) (*clientv3.GetResponse, error) {
				calls++
				if calls == 1 {
					return page(10, true, "/pods/a", "/pods/b"), nil
				}
				if calls > 2 {
					t.Fatal("requested another page after the scan failed")
				}
				return tc.resp, tc.err
			}}
			r := etcdReader{
				kv: kv, prefix: "/pods/", keyCount: 4, pageSize: 2, timeout: time.Second,
				listMetrics: newRequestMetrics(reg, "list"),
				pageMetrics: newRequestMetrics(reg, "list_page"),
			}
			if err := r.listPrefix(t.Context()); err == nil || (tc.err != nil && !errors.Is(err, tc.err)) {
				t.Fatalf("unexpected scan result: %v", err)
			}
			checkMetrics(t, reg, "list", "in_flight 0", "duration_seconds_count 0", `completed_total{outcome="`+tc.outcome+`"} 1`)
			// A scan can fail the key count check even when both page calls succeed.
			if tc.pageOK {
				checkMetrics(t, reg, "list_page", "in_flight 0", "duration_seconds_count 2")
			} else {
				checkMetrics(t, reg, "list_page", "in_flight 0", "duration_seconds_count 1", `completed_total{outcome="`+tc.outcome+`"} 1`)
			}
		})
	}
}
