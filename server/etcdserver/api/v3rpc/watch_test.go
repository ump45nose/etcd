// Copyright 2018 The etcd Authors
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

package v3rpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"go.etcd.io/etcd/server/v3/storage/mvcc"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

func TestSendFragment(t *testing.T) {
	tt := []struct {
		wr              *pb.WatchResponse
		maxRequestBytes uint
		fragments       int
		werr            error
	}{
		{ // large limit should not fragment
			wr:              createResponse(100, 1),
			maxRequestBytes: math.MaxInt32,
			fragments:       1,
		},
		{ // large limit for two messages, expect no fragment
			wr:              createResponse(10, 2),
			maxRequestBytes: 50,
			fragments:       1,
		},
		{ // limit is small but only one message, expect no fragment
			wr:              createResponse(1024, 1),
			maxRequestBytes: 1,
			fragments:       1,
		},
		{ // exceed limit only when combined, expect fragments
			wr:              createResponse(11, 5),
			maxRequestBytes: 20,
			fragments:       5,
		},
		{ // 5 events with each event exceeding limits, expect fragments
			wr:              createResponse(15, 5),
			maxRequestBytes: 10,
			fragments:       5,
		},
		{ // 4 events with some combined events exceeding limits
			wr:              createResponse(10, 4),
			maxRequestBytes: 35,
			fragments:       2,
		},
	}

	for i := range tt {
		fragmentedResp := make([]*pb.WatchResponse, 0)
		testSend := func(wr *pb.WatchResponse) error {
			fragmentedResp = append(fragmentedResp, wr)
			return nil
		}
		err := sendFragments(tt[i].wr, tt[i].maxRequestBytes, testSend)
		if !errors.Is(err, tt[i].werr) {
			t.Errorf("#%d: expected error %v, got %v", i, tt[i].werr, err)
		}
		got := len(fragmentedResp)
		if got != tt[i].fragments {
			t.Errorf("#%d: expected response number %d, got %d", i, tt[i].fragments, got)
		}
		if got > 0 && fragmentedResp[got-1].Fragment {
			t.Errorf("#%d: expected fragment=false in last response, got %+v", i, fragmentedResp[got-1])
		}
	}
}

func TestWatchResponseProtoFieldCount(t *testing.T) {
	const expectedWatchResponseProtoFields = 8

	fields := 0
	typ := reflect.TypeOf(pb.WatchResponse{})
	for i := 0; i < typ.NumField(); i++ {
		if typ.Field(i).Tag.Get("protobuf") != "" {
			fields++
		}
	}

	// NOTE:
	//
	// We do manually value-copy in sendFragments. If there is new
	// protobuf field added to WatchResponse, we need to update sendFragments.
	if fields != expectedWatchResponseProtoFields {
		t.Fatalf("unexpected pb.WatchResponse protobuf field count, got=%d expected=%d", fields, expectedWatchResponseProtoFields)
	}
}

func createResponse(dataSize, events int) (resp *pb.WatchResponse) {
	resp = &pb.WatchResponse{Events: make([]*mvccpb.Event, events)}
	for i := range resp.Events {
		resp.Events[i] = &mvccpb.Event{
			Kv: &mvccpb.KeyValue{
				Key: bytes.Repeat([]byte("a"), dataSize),
			},
		}
	}
	return resp
}

type fakeWatchStream struct {
	mu       sync.Mutex
	ch       chan mvcc.WatchResponse
	watchers map[mvcc.WatchID]struct{}
}

func newFakeWatchStream() *fakeWatchStream {
	return &fakeWatchStream{
		ch:       make(chan mvcc.WatchResponse),
		watchers: make(map[mvcc.WatchID]struct{}),
	}
}

func (f *fakeWatchStream) Watch(_ context.Context, id mvcc.WatchID, _, _ []byte, _ int64, _ ...mvcc.FilterFunc) (mvcc.WatchID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.watchers[id]; ok {
		return -1, mvcc.ErrWatcherDuplicateID
	}
	f.watchers[id] = struct{}{}
	return id, nil
}

func (f *fakeWatchStream) Chan() <-chan mvcc.WatchResponse { return f.ch }

func (f *fakeWatchStream) RequestProgress(mvcc.WatchID) {}

func (f *fakeWatchStream) RequestProgressAll() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.watchers) == 0
}

func (f *fakeWatchStream) Cancel(id mvcc.WatchID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.watchers[id]; !ok {
		return mvcc.ErrWatcherNotExist
	}
	delete(f.watchers, id)
	return nil
}

func (f *fakeWatchStream) Close() { close(f.ch) }

func (f *fakeWatchStream) Rev() int64 { return 0 }

type fakeWatchServerStream struct {
	grpc.ServerStream
	ctx  context.Context
	sent chan *pb.WatchResponse
}

func (s *fakeWatchServerStream) Send(resp *pb.WatchResponse) error {
	s.sent <- resp
	return nil
}

func (s *fakeWatchServerStream) Recv() (*pb.WatchRequest, error) { return nil, io.EOF }

func (s *fakeWatchServerStream) Context() context.Context { return s.ctx }

type fakeRaftStatusGetter struct{}

func (fakeRaftStatusGetter) MemberID() types.ID     { return 0 }
func (fakeRaftStatusGetter) Leader() types.ID       { return 0 }
func (fakeRaftStatusGetter) CommittedIndex() uint64 { return 0 }
func (fakeRaftStatusGetter) AppliedIndex() uint64   { return 0 }
func (fakeRaftStatusGetter) Term() uint64           { return 0 }

func TestCompactedWatcherRemovedFromStream(t *testing.T) {
	ws := newFakeWatchStream()
	id, err := ws.Watch(context.Background(), 1, []byte("foo"), nil, 2)
	require.NoError(t, err)

	grpcStream := &fakeWatchServerStream{
		ctx:  context.Background(),
		sent: make(chan *pb.WatchResponse, 1),
	}
	sws := &serverWatchStream{
		lg:          zap.NewNop(),
		sg:          fakeRaftStatusGetter{},
		gRPCStream:  grpcStream,
		watchStream: ws,
		ctrlStream:  make(chan *pb.WatchResponse, 1),
		progress:    map[mvcc.WatchID]bool{id: true},
		prevKV:      map[mvcc.WatchID]bool{id: true},
		fragment:    map[mvcc.WatchID]bool{id: true},
		closec:      make(chan struct{}),
	}
	sws.wg.Add(1)
	go func() {
		sws.sendLoop()
		sws.wg.Done()
	}()
	defer func() {
		ws.Close()
		sws.wg.Wait()
	}()

	sws.ctrlStream <- &pb.WatchResponse{WatchId: int64(id), Created: true}
	select {
	case resp := <-grpcStream.sent:
		require.True(t, resp.Created)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for created watch response")
	}

	ws.ch <- mvcc.WatchResponse{WatchID: id, CompactRevision: 4}

	select {
	case resp := <-grpcStream.sent:
		require.True(t, resp.Canceled)
		require.Equal(t, int64(4), resp.CompactRevision)
		require.Equal(t, int64(id), resp.WatchId)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for compacted watch response")
	}

	require.True(t, ws.RequestProgressAll(), "progress must not be blocked by a compacted watcher")
	_, err = ws.Watch(context.Background(), id, []byte("foo"), nil, 5)
	require.NoError(t, err, "watch ID should be reusable after compaction")

	sws.mu.RLock()
	require.False(t, sws.progress[id])
	require.False(t, sws.prevKV[id])
	require.False(t, sws.fragment[id])
	sws.mu.RUnlock()
}
