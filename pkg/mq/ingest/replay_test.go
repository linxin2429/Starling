package ingest_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

func TestIngressHeadSubject(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	g := ingest.Guard{Epoch: id.String(), Partition: 2, GuardSeq: 1, RetiredThrough: 4096, BlockSize: 4096}
	_, err := ingest.IngressHeadSubject(g, 4096)
	require.ErrorIs(t, err, ingest.ErrClosed)
	head, err := ingest.IngressHeadSubject(g, 4097)
	require.NoError(t, err)
	require.Equal(t, "ingest.plan."+idgen.Compact(id)+".2.block.1.4097.ingress.head", head)
}
