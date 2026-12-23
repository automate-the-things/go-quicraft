package engine

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/golang/snappy"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestApplyEntryLimit_LocalMaxEntrySizeDoesNotBoundApply checks that the
// apply-path entry size limit is the same on every replica: a committed
// compressed entry within proto.MaxEntrySize is applied even when the local
// Config.MaxEntrySize is smaller than its decompressed size.
func TestApplyEntryLimit_LocalMaxEntrySizeDoesNotBoundApply(t *testing.T) {
	const localMax = 1 << 20 // 1 MiB
	cmd := bytes.Repeat([]byte("entry-limit-"), (2<<20)/len("entry-limit-"))
	if len(cmd) <= localMax || len(cmd) > int(proto.MaxEntrySize) {
		t.Fatalf("payload len %d must be above %d and within %d", len(cmd), localMax, proto.MaxEntrySize)
	}
	entries := []proto.Entry{{
		Index: 6, Term: 1, Type: proto.EntryCompressFlag,
		Cmd: snappy.Encode(nil, cmd),
	}}
	node, rec, cb := runDecompressBoundBatch(context.Background(), t, localMax, entries)

	if node.IsFailed() {
		t.Fatal("node must not fail on a committed entry within proto.MaxEntrySize")
	}
	if got := cb.proposalFailedCount.Load(); got != 0 {
		t.Fatalf("OnProposalFailed calls = %d, want 0", got)
	}
	got := rec.recorded()
	if len(got) != 1 || !bytes.Equal(got[0], cmd) {
		t.Fatalf("applied %d commands, want the one %d-byte command", len(got), len(cmd))
	}
	if la := node.lastApplied.Load(); la != 6 {
		t.Fatalf("lastApplied = %d, want 6", la)
	}
}

// TestApplyEntryLimit_AboveProtocolMaxFailsShard checks that an entry
// declaring a decoded size above proto.MaxEntrySize still fails the shard
// with the decompression-bomb error.
func TestApplyEntryLimit_AboveProtocolMaxFailsShard(t *testing.T) {
	entries := []proto.Entry{{
		Index: 6, Term: 1, Type: proto.EntryCompressFlag,
		Cmd: declaredSnappyHeader(int(proto.MaxEntrySize) + 1),
	}}
	node, rec, cb := runDecompressBoundBatch(context.Background(), t, 1<<20, entries)

	if !node.IsFailed() {
		t.Fatal("node must be marked failed on an entry above proto.MaxEntrySize")
	}
	if got := len(rec.recorded()); got != 0 {
		t.Fatalf("recorded commands = %d, want 0", got)
	}
	if got := node.lastApplied.Load(); got != 5 {
		t.Fatalf("lastApplied = %d, want 5", got)
	}
	if got := cb.proposalFailedCount.Load(); got != 1 {
		t.Fatalf("OnProposalFailed calls = %d, want 1", got)
	}
	failed := cb.getProposalFailedCalls()
	if !errors.Is(failed[0].err, raft.ErrDecompressionBomb) {
		t.Fatalf("got %v, want ErrDecompressionBomb", failed[0].err)
	}
}
