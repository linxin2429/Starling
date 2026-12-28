package workflow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

func TestArchiveGuardPublication(t *testing.T) {
	item := outbox.ArchiveItem{PublishedAt: baseTime(), Data: []byte("immutable")}
	original := archiveWitness{Payload: item.Data, RuleStreamEpoch: 123, RuleStreamSequence: 5}
	require.NoError(t, original.verify(item))
	for name, change := range map[string]func(*archiveWitness){
		"missing stream":   func(w *archiveWitness) { w.RuleStreamEpoch = 0 },
		"missing sequence": func(w *archiveWitness) { w.RuleStreamSequence = 0 },
		"recreated stream": func(w *archiveWitness) { w.StreamEpoch = 124; w.StreamSequence = 5 },
		"changed position": func(w *archiveWitness) { w.StreamEpoch = 123; w.StreamSequence = 6 },
		"changed bytes":    func(w *archiveWitness) { w.Payload = []byte("different") },
		"different ack":    func(w *archiveWitness) { w.PublishedAt = item.PublishedAt.Add(time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			row := original
			change(&row)
			require.Error(t, row.verify(item))
		})
	}
}
