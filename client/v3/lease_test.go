// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package clientv3

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

type leaseKeepAliveStubClient struct {
	pb.LeaseClient
}

func (s *leaseKeepAliveStubClient) LeaseKeepAlive(ctx context.Context, _ ...grpc.CallOption) (pb.Lease_LeaseKeepAliveClient, error) {
	return &leaseKeepAliveStubStream{ctx: ctx}, nil
}

type leaseKeepAliveStubStream struct {
	pb.Lease_LeaseKeepAliveClient
	ctx context.Context
}

func (s *leaseKeepAliveStubStream) Send(*pb.LeaseKeepAliveRequest) error { return nil }

func (s *leaseKeepAliveStubStream) Recv() (*pb.LeaseKeepAliveResponse, error) {
	<-s.ctx.Done()
	return nil, io.EOF
}

func (s *leaseKeepAliveStubStream) Header() (metadata.MD, error) { return nil, nil }

func (s *leaseKeepAliveStubStream) Trailer() metadata.MD { return nil }

func (s *leaseKeepAliveStubStream) CloseSend() error { return nil }

func (s *leaseKeepAliveStubStream) Context() context.Context { return s.ctx }

func (s *leaseKeepAliveStubStream) SendMsg(any) error { return nil }

func (s *leaseKeepAliveStubStream) RecvMsg(any) error { return nil }

// TestKeepAliveAfterCloseClosesChannel verifies that a KeepAlive that races
// with Close never returns a channel that stays open forever.
func TestKeepAliveAfterCloseClosesChannel(t *testing.T) {
	for i := 0; i < 200; i++ {
		c := &Client{}
		c.lg.Store(zap.NewNop())
		l := NewLeaseFromLeaseClient(&leaseKeepAliveStubClient{}, c, time.Second)
		ctx, cancel := context.WithCancel(t.Context())

		start := make(chan struct{})
		chc := make(chan (<-chan *LeaseKeepAliveResponse), 1)
		errC := make(chan error, 1)
		closeDone := make(chan struct{})
		go func() {
			<-start
			ch, err := l.KeepAlive(ctx, LeaseID(1))
			chc <- ch
			errC <- err
		}()
		go func() {
			<-start
			_ = l.Close()
			close(closeDone)
		}()

		close(start)
		ch := <-chc
		err := <-errC
		<-closeDone
		cancel()

		if err != nil {
			// KeepAlive reported ErrKeepAliveHalted; its channel must be closed.
			select {
			case _, ok := <-ch:
				require.False(t, ok)
			case <-time.After(time.Second):
				t.Fatalf("iteration %d: KeepAlive returned ErrKeepAliveHalted but channel is still open", i)
			}
			continue
		}

		// KeepAlive succeeded; the channel must eventually be closed.
		deadline := time.After(5 * time.Second)
		for closed := false; !closed; {
			select {
			case _, ok := <-ch:
				closed = !ok
			case <-deadline:
				t.Fatalf("iteration %d: KeepAlive succeeded but channel never closed after cancel", i)
			}
		}
	}
}
