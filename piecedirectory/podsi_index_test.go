package piecedirectory

import (
	"bytes"
	"os"
	"testing"

	"github.com/ipfs/go-cid"
	"github.com/stretchr/testify/require"

	"github.com/filecoin-project/go-data-segment/datasegment"
	"github.com/filecoin-project/go-data-segment/fr32"
	commcid "github.com/filecoin-project/go-fil-commcid"
	"github.com/filecoin-project/go-state-types/abi"
)

type readSeekCloser struct {
	*bytes.Reader
}

func (readSeekCloser) Close() error { return nil }

func makeSegmentDesc(t *testing.T, offset, size uint64) datasegment.SegmentDesc {
	t.Helper()
	var comm fr32.Fr32
	comm[0] = byte(offset)
	comm[1] = byte(offset >> 8)
	comm[2] = byte(size)
	comm[3] = byte(size >> 8)
	d, err := datasegment.MakeDataSegmentIndexEntry(&comm, offset, size)
	require.NoError(t, err)
	return *d
}

func TestValidateEntriesRejectsInvalidRanges(t *testing.T) {
	const dataEnd = uint64(4096)

	t.Run("valid non-overlapping entries", func(t *testing.T) {
		entries := []datasegment.SegmentDesc{
			makeSegmentDesc(t, 1024, 1024),
			makeSegmentDesc(t, 0, 1024),
		}
		res, err := validateEntries(entries, dataEnd)
		require.NoError(t, err)
		require.Len(t, res, 2)
		require.NoError(t, checkNoOverlap(res))
	})

	t.Run("duplicate entries", func(t *testing.T) {
		e := makeSegmentDesc(t, 0, 1024)
		err := checkNoOverlap([]datasegment.SegmentDesc{e, e})
		require.Error(t, err)
		require.Contains(t, err.Error(), "overlap")
	})

	t.Run("overlapping entries", func(t *testing.T) {
		entries := []datasegment.SegmentDesc{
			makeSegmentDesc(t, 0, 1024),
			makeSegmentDesc(t, 512, 1024),
		}
		err := checkNoOverlap(entries)
		require.Error(t, err)
		require.Contains(t, err.Error(), "overlap")
	})

	t.Run("entry outside the data area", func(t *testing.T) {
		entries := []datasegment.SegmentDesc{
			makeSegmentDesc(t, 3072, 2048),
		}
		_, err := validateEntries(entries, dataEnd)
		require.Error(t, err)
		require.Contains(t, err.Error(), "outside the piece data area")
	})

	t.Run("zero size entry", func(t *testing.T) {
		entries := []datasegment.SegmentDesc{
			makeSegmentDesc(t, 0, 0),
		}
		_, err := validateEntries(entries, dataEnd)
		require.Error(t, err)
		require.Contains(t, err.Error(), "zero size")
	})

	t.Run("checksum or alignment invalid entries are skipped", func(t *testing.T) {
		bad := makeSegmentDesc(t, 0, 1024)
		bad.Checksum[0] ^= 0xff
		unaligned := makeSegmentDesc(t, 1, 1024)
		good := makeSegmentDesc(t, 1024, 1024)

		res, err := validateEntries([]datasegment.SegmentDesc{bad, unaligned, good}, dataEnd)
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.Equal(t, uint64(1024), res[0].Offset)
	})
}

func TestParsePieceWithDataSegmentIndexRejectsDuplicateDescriptors(t *testing.T) {
	data, err := os.ReadFile("testdata/segment.car")
	require.NoError(t, err)

	const paddedSize = abi.PaddedPieceSize(8 * 1024 * 1024)
	require.Equal(t, int(paddedSize.Unpadded()), len(data))

	dsis := datasegment.DataSegmentIndexStartOffset(paddedSize)
	require.Less(t, dsis, uint64(len(data)))

	origIndex, err := datasegment.ParseDataSegmentIndex(bytes.NewReader(data[dsis:]))
	require.NoError(t, err)

	var validDesc datasegment.SegmentDesc
	found := false
	for _, e := range origIndex.Entries {
		if e.Validate() == nil {
			validDesc = e
			found = true
			break
		}
	}
	require.True(t, found, "expected at least one valid descriptor in fixture")

	// Build an index whose descriptors all point at the same CAR range, by
	// filling the index area with repeated copies of a single valid descriptor.
	dupIndex, err := datasegment.SerializeIndex(&datasegment.IndexData{
		Entries: []datasegment.SegmentDesc{validDesc, validDesc, validDesc, validDesc},
	})
	require.NoError(t, err)
	unpadded := make([]byte, len(dupIndex)*127/128)
	fr32.Unpad(unpadded, dupIndex)
	require.LessOrEqual(t, uint64(len(unpadded)), uint64(len(data))-dsis)

	malicious := append([]byte(nil), data...)
	copy(malicious[dsis:], unpadded)
	// Zero out the remainder of the index area; zero descriptors fail the
	// checksum check and are skipped.
	for i := dsis + uint64(len(unpadded)); i < uint64(len(malicious)); i++ {
		malicious[i] = 0
	}

	r := readSeekCloser{bytes.NewReader(malicious)}
	recs, err := parsePieceWithDataSegmentIndex(cid.Undef, int64(paddedSize.Unpadded()), r)
	require.ErrorIs(t, err, ErrInvalidPieceData)
	require.Empty(t, recs)
}

// Verify that indexes produced by the reference aggregate constructor pass
// the new validation, including with alignment gaps between subdeals.
func TestReferenceAggregateIndexPassesValidation(t *testing.T) {
	const dealSize = abi.PaddedPieceSize(8 * 1024 * 1024)
	var subdeals []abi.PieceInfo
	for i, size := range []abi.PaddedPieceSize{1024 * 1024, 512 * 1024, 2 * 1024 * 1024} {
		var comm [32]byte
		comm[0] = byte(i + 1)
		pcid, err := commcid.PieceCommitmentV1ToCID(comm[:])
		require.NoError(t, err)
		subdeals = append(subdeals, abi.PieceInfo{Size: size, PieceCID: pcid})
	}

	agg, err := datasegment.NewAggregate(dealSize, subdeals)
	require.NoError(t, err)

	dsis := datasegment.DataSegmentIndexStartOffset(dealSize)
	valid, err := validateEntries(agg.Index.Entries, dsis)
	require.NoError(t, err)
	require.Len(t, valid, len(subdeals))
	require.NoError(t, checkNoOverlap(valid))
}

// Verify that adding the validation checks still parses a real piece whose
// data segment index was built by the reference implementation.
func TestParsePieceWithDataSegmentIndexValidPiece(t *testing.T) {
	data, err := os.ReadFile("testdata/segment.car")
	require.NoError(t, err)

	const paddedSize = abi.PaddedPieceSize(8 * 1024 * 1024)
	r := readSeekCloser{bytes.NewReader(data)}
	recs, err := parsePieceWithDataSegmentIndex(cid.Undef, int64(paddedSize.Unpadded()), r)
	require.NoError(t, err)
	require.NotEmpty(t, recs)
}
