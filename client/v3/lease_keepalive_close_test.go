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

type mockLeaseClient struct{ pb.LeaseClient }

func (m *mockLeaseClient) LeaseKeepAlive(ctx context.Context, opts ...grpc.CallOption) (pb.Lease_LeaseKeepAliveClient, error) {
	return &mockKeepAliveStream{ctx: ctx}, nil
}

type mockKeepAliveStream struct{ ctx context.Context }

func (s *mockKeepAliveStream) Send(*pb.LeaseKeepAliveRequest) error {
	<-s.ctx.Done()
	return s.ctx.Err()
}

func (s *mockKeepAliveStream) Recv() (*pb.LeaseKeepAliveResponse, error) {
	<-s.ctx.Done()
	return nil, io.EOF
}

func (s *mockKeepAliveStream) Header() (metadata.MD, error) { return nil, nil }
func (s *mockKeepAliveStream) Trailer() metadata.MD         { return nil }
func (s *mockKeepAliveStream) CloseSend() error             { return nil }
func (s *mockKeepAliveStream) Context() context.Context     { return s.ctx }
func (s *mockKeepAliveStream) SendMsg(any) error            { return nil }
func (s *mockKeepAliveStream) RecvMsg(any) error            { return nil }

// TestKeepAliveVsCloseChannelClosed checks that a KeepAlive racing with Close
// never returns a channel that stays open forever, so consumers ranging over it
// cannot deadlock.
func TestKeepAliveVsCloseChannelClosed(t *testing.T) {
	c := &Client{}
	c.lg.Store(zap.NewNop())

	for i := 0; i < 50000; i++ {
		l := NewLeaseFromLeaseClient(&mockLeaseClient{}, c, time.Second)
		ctx, cancel := context.WithCancel(t.Context())

		start := make(chan struct{})
		kaCh := make(chan (<-chan *LeaseKeepAliveResponse), 1)
		kaErr := make(chan error, 1)
		closeDone := make(chan struct{})

		go func() {
			<-start
			ch, err := l.KeepAlive(ctx, LeaseID(1))
			kaCh <- ch
			kaErr <- err
		}()
		go func() {
			<-start
			_ = l.Close()
			close(closeDone)
		}()

		close(start)
		ch := <-kaCh
		err := <-kaErr
		<-closeDone
		cancel()

		if err != nil {
			// KeepAlive returned ErrKeepAliveHalted with a closed channel.
			select {
			case _, ok := <-ch:
				require.False(t, ok)
			case <-time.After(50 * time.Millisecond):
				t.Fatalf("KeepAlive returned an error but left its channel open")
			}
			continue
		}

		select {
		case _, ok := <-ch:
			require.False(t, ok, "unexpected response from mock stream")
		case <-time.After(50 * time.Millisecond):
			t.Fatalf("iteration %d: KeepAlive returned a channel that was never closed", i)
		}
	}
}
