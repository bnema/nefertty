package adapters

import (
	"encoding/binary"
	"hash/crc32"
	"testing"

	"github.com/bnema/nefertty/internal/domain"
	"github.com/bnema/nefertty/internal/ports"
)

func testEnvelope(kind byte, payload []byte) []byte {
	out := make([]byte, 12+len(payload)+4)
	copy(out, "NFTY")
	binary.BigEndian.PutUint16(out[4:6], 1)
	out[6] = kind
	binary.BigEndian.PutUint32(out[8:12], uint32(len(payload)))
	copy(out[12:], payload)
	binary.BigEndian.PutUint32(out[len(out)-4:], crc32.Checksum(out[:len(out)-4], crc32.MakeTable(crc32.Castagnoli)))
	return out
}

func rewriteTestCRC(data []byte) []byte {
	binary.BigEndian.PutUint32(data[len(data)-4:], crc32.Checksum(data[:len(data)-4], crc32.MakeTable(crc32.Castagnoli)))
	return data
}

func requirePersistenceCode(t *testing.T, err error, code ports.ErrorCode) {
	t.Helper()
	if ports.CodeOf(err) != code {
		t.Fatalf("code=%q want=%q err=%v", ports.CodeOf(err), code, err)
	}
}

func mustRatio(t *testing.T, value uint16) domain.SplitRatio {
	t.Helper()
	ratio, err := domain.NewSplitRatio(value)
	if err != nil {
		t.Fatal(err)
	}
	return ratio
}

func fullTestSnapshot(t *testing.T) *domain.Snapshot {
	t.Helper()
	root := domain.NewSplitNode(3, domain.AxisVertical, mustRatio(t, 4321),
		domain.NewShellNode(4, 5), domain.NewShellNode(6, 7))
	monitors := []domain.Monitor{
		domain.NewMonitor(1, []domain.Screen{
			domain.NewScreen(2, root, 4),
			domain.NewScreen(8, nil, 0),
		}, 2, domain.NewOutputBindingHint(domain.NewOutputFingerprint("mk\xff\x00", "model", "serial"), "conn")),
	}
	snapshot, err := domain.NewSnapshot(9, monitors)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func deepTestSnapshot(t *testing.T, depth int) *domain.Snapshot {
	t.Helper()
	var next domain.ObjectID = 3
	root := domain.NewShellNode(next, next+1)
	focus := next
	next += 2
	for level := 1; level < depth; level++ {
		sibling := domain.NewShellNode(next+1, next+2)
		root = domain.NewSplitNode(next, domain.AxisHorizontal, mustRatio(t, 5000), root, sibling)
		next += 3
	}
	snapshot, err := domain.NewSnapshot(1, []domain.Monitor{
		domain.NewMonitor(1, []domain.Screen{domain.NewScreen(2, root, focus)}, 2, nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}
