package storagemarket

import (
	"os"
	"path/filepath"
	"testing"

	carv2 "github.com/ipld/go-car/v2"
	"github.com/stretchr/testify/require"

	"github.com/filecoin-project/go-state-types/abi"
	"github.com/filecoin-project/go-state-types/builtin/v9/market"

	"github.com/filecoin-project/boost/storagemarket/types"
	"github.com/filecoin-project/boost/testutil"
)

func TestValidatePieceData(t *testing.T) {
	dir := t.TempDir()
	bigPieceSize := abi.PaddedPieceSize(1 << 20)

	// A valid CARv2 file is accepted
	src, err := testutil.CreateRandomFile(dir, 1, 1024)
	require.NoError(t, err)
	_, carv2Path, err := testutil.CreateDenseCARv2(dir, src)
	require.NoError(t, err)
	require.NoError(t, validatePieceData(carv2Path, bigPieceSize))

	// A valid CARv1 file is accepted
	carv1Path, _ := testutil.CreateRandomUnixfsFileInCar(t, dir, 1, 1024)
	require.NoError(t, validatePieceData(carv1Path, bigPieceSize))

	// A file larger than the declared piece size is rejected
	require.Error(t, validatePieceData(carv2Path, abi.PaddedPieceSize(128)))

	// An empty file is rejected
	emptyPath := filepath.Join(dir, "empty.car")
	require.NoError(t, os.WriteFile(emptyPath, nil, 0644))
	require.Error(t, validatePieceData(emptyPath, bigPieceSize))

	// A CARv2 file with a valid pragma but an invalid (zeroed) header is
	// rejected. carv2.ReadVersion accepts this file, but carv2.OpenReader (used
	// by addPiece) rejects it, so it must be rejected before publishing.
	malformed := append([]byte{}, carv2.Pragma...)
	malformed = append(malformed, make([]byte, carv2.HeaderSize)...)
	malformed = append(malformed, make([]byte, 973)...)
	malformedPath := filepath.Join(dir, "malformed.car")
	require.NoError(t, os.WriteFile(malformedPath, malformed, 0644))
	require.Error(t, validatePieceData(malformedPath, bigPieceSize))

	// Sanity check that the malformed file really does pass the lax check that
	// is being replaced, i.e. this is a regression test for the vulnerability.
	rd, err := os.Open(malformedPath)
	require.NoError(t, err)
	_, err = carv2.ReadVersion(rd)
	require.NoError(t, err)
	require.NoError(t, rd.Close())

	// A missing file is rejected
	require.Error(t, validatePieceData(filepath.Join(dir, "missing.car"), bigPieceSize))

	// A file of exactly PieceSize.Unpadded() bytes is accepted, and one byte
	// more is rejected (the size check is strictly greater-than). CARv1
	// validation only reads the header, so trailing zeros keep the file valid.
	carv1Data, err := os.ReadFile(carv1Path)
	require.NoError(t, err)
	target := uint64(127)
	for target < uint64(len(carv1Data)) {
		target *= 2
	}
	boundaryData := make([]byte, target)
	copy(boundaryData, carv1Data)
	boundaryPath := filepath.Join(dir, "boundary.car")
	require.NoError(t, os.WriteFile(boundaryPath, boundaryData, 0644))
	boundaryPieceSize := abi.UnpaddedPieceSize(target).Padded()
	require.NoError(t, validatePieceData(boundaryPath, boundaryPieceSize))

	overPath := filepath.Join(dir, "boundary-plus-one.car")
	require.NoError(t, os.WriteFile(overPath, append(append([]byte{}, boundaryData...), 0), 0644))
	require.Error(t, validatePieceData(overPath, boundaryPieceSize))

	// The pre-publish validation maps failures to a fatal retry for online
	// deals and a manual retry for offline deals (so the provider can supply
	// the correct file).
	deal := &types.ProviderDealState{
		InboundFilePath: malformedPath,
		ClientDealProposal: market.ClientDealProposal{
			Proposal: market.DealProposal{PieceSize: bigPieceSize},
		},
	}
	p := &Provider{}
	derr := p.validatePieceDataForDeal(deal)
	require.NotNil(t, derr)
	require.Equal(t, types.DealRetryFatal, derr.retry)

	deal.IsOffline = true
	derr = p.validatePieceDataForDeal(deal)
	require.NotNil(t, derr)
	require.Equal(t, types.DealRetryManual, derr.retry)
}

func TestOpenReaderRejectsInvalidPieceData(t *testing.T) {
	dir := t.TempDir()
	pieceSize := abi.PaddedPieceSize(1 << 20).Unpadded()

	// openReader shares checkPieceData with the pre-publish gate, so malformed
	// and oversized files are rejected here too.
	malformed := append([]byte{}, carv2.Pragma...)
	malformed = append(malformed, make([]byte, carv2.HeaderSize)...)
	malformed = append(malformed, make([]byte, 973)...)
	malformedPath := filepath.Join(dir, "malformed.car")
	require.NoError(t, os.WriteFile(malformedPath, malformed, 0644))
	_, err := openReader(malformedPath, pieceSize)
	require.Error(t, err)

	emptyPath := filepath.Join(dir, "empty.car")
	require.NoError(t, os.WriteFile(emptyPath, nil, 0644))
	_, err = openReader(emptyPath, pieceSize)
	require.Error(t, err)

	// A valid CARv2 file is still accepted
	src, err := testutil.CreateRandomFile(dir, 1, 1024)
	require.NoError(t, err)
	_, carv2Path, err := testutil.CreateDenseCARv2(dir, src)
	require.NoError(t, err)
	r, err := openReader(carv2Path, pieceSize)
	require.NoError(t, err)
	require.NoError(t, r.Close())
}
