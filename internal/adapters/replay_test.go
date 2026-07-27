package adapters

import (
	"bytes"
	"context"
	"math"
	"reflect"
	"sync"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func TestReplayStore(t *testing.T) {
	tests := []struct {
		name string
		run  func(*testing.T)
	}{
		{name: "append copies bytes and advances offsets", run: testReplayAppend},
		{name: "rejects chunks and offsets beyond bounds", run: testReplayBounds},
		{name: "evicts the local oldest and keeps truncation sticky", run: testReplayLocalEviction},
		{name: "evicts the global oldest across PTYs", run: testReplayGlobalEviction},
		{name: "pins immutable sorted baselines until idempotent release", run: testReplayPins},
		{name: "shares immutable pinned bytes within the absolute budget", run: testReplaySharedPinnedBudget},
		{name: "release makes pinned replay data inaccessible", run: testReplayReleaseDropsReferences},
		{name: "retires terminal PTYs while preserving pins", run: testReplayRetirement},
		{name: "rejects pin sets beyond the transient budget", run: testReplayPinLimit},
		{name: "supports concurrent append baseline and release", run: testReplayConcurrent},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.run(t)
		})
	}
}

func testReplayAppend(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 8, liveBytes: 16, pinnedBytes: 16})
	data := []byte("abc")
	first, err := store.append(2, data)
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 'z'
	second, err := store.append(2, []byte("d"))
	if err != nil {
		t.Fatal(err)
	}
	if first.Offset != 0 || second.Offset != 3 || !bytes.Equal(first.Data, []byte("abc")) {
		t.Fatalf("outputs = %#v, %#v", first, second)
	}
	first.Data[1] = 'z'
	baseline, err := store.baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Release()
	replays := baseline.Replays()
	if got := replays[0].Chunks[0].Data; !bytes.Equal(got, []byte("abc")) {
		t.Fatalf("stored bytes = %q, want abc", got)
	}
}

func testReplayBounds(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 2, ptyBytes: 4, liveBytes: 4, pinnedBytes: 4})
	if _, err := store.append(1, []byte("abc")); ports.RuntimeCodeOf(err) != ports.RuntimeInvariant {
		t.Fatalf("oversize append code = %v, want RuntimeInvariant", ports.RuntimeCodeOf(err))
	}
	store.mu.Lock()
	store.byPTY[1] = &ptyReplay{nextOffset: math.MaxUint64 - 1}
	store.mu.Unlock()
	if _, err := store.append(1, []byte("ab")); ports.RuntimeCodeOf(err) != ports.RuntimeInvariant {
		t.Fatalf("overflow append code = %v, want RuntimeInvariant", ports.RuntimeCodeOf(err))
	}
}

func testReplayLocalEviction(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 5, liveBytes: 20, pinnedBytes: 20})
	for _, data := range [][]byte{[]byte("abc"), []byte("de"), []byte("f")} {
		if _, err := store.append(4, data); err != nil {
			t.Fatal(err)
		}
	}
	baseline, err := store.baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Release()
	replay := baseline.Replays()[0]
	if replay.FirstOffset != 3 || replay.NextOffset != 6 || !replay.Truncated {
		t.Fatalf("replay offsets/truncated = %d/%d/%v", replay.FirstOffset, replay.NextOffset, replay.Truncated)
	}
	if got := replayData(replay); !bytes.Equal(got, []byte("def")) {
		t.Fatalf("replay data = %q, want def", got)
	}
}

func testReplayGlobalEviction(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 3, ptyBytes: 9, liveBytes: 5, pinnedBytes: 5})
	for _, appendCase := range []struct {
		pty  domain.ObjectID
		data string
	}{{pty: 2, data: "aa"}, {pty: 1, data: "bb"}, {pty: 2, data: "cc"}} {
		if _, err := store.append(appendCase.pty, []byte(appendCase.data)); err != nil {
			t.Fatal(err)
		}
	}
	baseline, err := store.baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Release()
	replays := baseline.Replays()
	if got, want := []domain.ObjectID{replays[0].PTYID, replays[1].PTYID}, []domain.ObjectID{1, 2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("PTY order = %v, want %v", got, want)
	}
	if !replays[1].Truncated || replays[1].FirstOffset != 2 || !bytes.Equal(replayData(replays[1]), []byte("cc")) {
		t.Fatalf("PTY 2 replay = %#v", replays[1])
	}
}

func testReplayPins(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 4, liveBytes: 4, pinnedBytes: 4})
	if _, err := store.append(9, []byte("old")); err != nil {
		t.Fatal(err)
	}
	baseline, err := store.baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.append(9, []byte("new")); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	live, pinned := store.liveByteCount, store.pinnedByteCount
	store.mu.Unlock()
	if live != 3 || pinned != 3 {
		t.Fatalf("live/pinned bytes = %d/%d, want 3/3", live, pinned)
	}
	first := baseline.Replays()
	if got := first[0].Chunks[0].Data; !bytes.Equal(got, []byte("old")) {
		t.Fatalf("immutable pinned data = %q, want old", got)
	}
	second := baseline.Replays()
	if &first[0].Chunks[0].Data[0] != &second[0].Chunks[0].Data[0] {
		t.Fatal("baseline did not preserve immutable pinned byte references")
	}
	baseline.Release()
	baseline.Release()
	store.mu.Lock()
	pinned = store.pinnedByteCount
	store.mu.Unlock()
	if pinned != 0 {
		t.Fatalf("pinned bytes after release = %d, want 0", pinned)
	}
}

func testReplaySharedPinnedBudget(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 8, liveBytes: 4, pinnedBytes: 4})
	if _, err := store.append(9, []byte("old!")); err != nil {
		t.Fatal(err)
	}
	baseline, err := store.baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer baseline.Release()

	first := baseline.Replays()[0].Chunks[0].Data
	second := baseline.Replays()[0].Chunks[0].Data
	if &first[0] != &second[0] {
		t.Fatal("repeated Replays calls copied immutable pinned bytes")
	}
	if _, err := store.append(9, []byte("new!")); err != nil {
		t.Fatal(err)
	}

	store.mu.Lock()
	live, pinned := store.liveByteCount, store.pinnedByteCount
	store.mu.Unlock()
	if got, want := live+pinned, store.limits.liveBytes+store.limits.pinnedBytes; got != want {
		t.Fatalf("live plus evicted pinned bytes = %d, want absolute bound %d", got, want)
	}
	if next, err := store.baseline(context.Background()); ports.RuntimeCodeOf(err) != ports.RuntimeOverflow || next != nil {
		t.Fatalf("baseline beyond absolute bound = %v, code %v; want nil RuntimeOverflow", next, ports.RuntimeCodeOf(err))
	}
}

func testReplayReleaseDropsReferences(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 4, liveBytes: 4, pinnedBytes: 4})
	if _, err := store.append(9, []byte("old")); err != nil {
		t.Fatal(err)
	}
	baseline, err := store.baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.append(9, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if second, err := store.baseline(context.Background()); ports.RuntimeCodeOf(err) != ports.RuntimeOverflow || second != nil {
		t.Fatalf("baseline before Release = %v, code %v; want nil RuntimeOverflow", second, ports.RuntimeCodeOf(err))
	}
	baseline.Release()
	baseline.Release()
	if replays := baseline.Replays(); replays != nil {
		t.Fatalf("Replays after Release = %#v, want nil", replays)
	}

	store.mu.Lock()
	pinnedBytes, pinnedRefs := store.pinnedByteCount, store.pinnedRefBytes
	store.mu.Unlock()
	if pinnedBytes != 0 || pinnedRefs != 0 {
		t.Fatalf("pinned bytes/refs after Release = %d/%d, want 0/0", pinnedBytes, pinnedRefs)
	}
	if second, err := store.baseline(context.Background()); err != nil {
		t.Fatalf("pin accounting remained consumed after Release: %v", err)
	} else {
		second.Release()
	}
}

func testReplayRetirement(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 128, liveBytes: 512, pinnedBytes: 512})
	if _, err := store.append(1, []byte("pin")); err != nil {
		t.Fatal(err)
	}
	baseline, err := store.baseline(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for ptyID := domain.ObjectID(1); ptyID <= 100; ptyID++ {
		if ptyID != 1 {
			if _, err := store.append(ptyID, []byte("data")); err != nil {
				t.Fatal(err)
			}
		}
		store.retire(ptyID)
	}

	store.mu.Lock()
	metadata, live, pinned := len(store.byPTY), store.liveByteCount, store.pinnedByteCount
	store.mu.Unlock()
	if metadata != 0 || live != 0 || pinned != 3 {
		t.Fatalf("metadata/live/pinned after retirement = %d/%d/%d, want 0/0/3", metadata, live, pinned)
	}
	if got := replayData(baseline.Replays()[0]); !bytes.Equal(got, []byte("pin")) {
		t.Fatalf("pinned retired replay = %q, want pin", got)
	}
	baseline.Release()
	store.mu.Lock()
	pinned = store.pinnedByteCount
	store.mu.Unlock()
	if pinned != 0 {
		t.Fatalf("pinned bytes after release = %d, want 0", pinned)
	}
}

func testReplayPinLimit(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 4, liveBytes: 4, pinnedBytes: 3})
	if _, err := store.append(1, []byte("four")); err != nil {
		t.Fatal(err)
	}
	if baseline, err := store.baseline(context.Background()); ports.RuntimeCodeOf(err) != ports.RuntimeOverflow || baseline != nil {
		t.Fatalf("baseline = %v, code = %v; want nil RuntimeOverflow", baseline, ports.RuntimeCodeOf(err))
	}
}

func testReplayConcurrent(t *testing.T) {
	store := newReplayStore(replayLimits{chunkBytes: 4, ptyBytes: 128, liveBytes: 256, pinnedBytes: 1024})
	var wait sync.WaitGroup
	for worker := range 4 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for iteration := range 100 {
				ptyID := domain.ObjectID(worker%2 + 1)
				if _, err := store.append(ptyID, []byte{byte(worker), byte(iteration)}); err != nil {
					t.Errorf("append: %v", err)
					return
				}
				baseline, err := store.baseline(context.Background())
				if err != nil {
					t.Errorf("baseline: %v", err)
					return
				}
				_ = baseline.Replays()
				baseline.Release()
			}
		}()
	}
	wait.Wait()
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.liveByteCount > store.limits.liveBytes || store.pinnedByteCount != 0 || store.pinnedRefBytes != 0 {
		t.Fatalf("live/pinned/ref bytes = %d/%d/%d", store.liveByteCount, store.pinnedByteCount, store.pinnedRefBytes)
	}
}

func replayData(replay ports.PTYReplay) []byte {
	var data []byte
	for _, chunk := range replay.Chunks {
		data = append(data, chunk.Data...)
	}
	return data
}
