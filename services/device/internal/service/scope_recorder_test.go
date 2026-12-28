package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

type scopeRecorder struct {
	tenants []uuid.UUID
	batches [][]biz.ScopeDelta
	err     error
}

func (s *scopeRecorder) AppendScope(_ context.Context, tenantID uuid.UUID, changes []biz.ScopeDelta) error {
	s.tenants = append(s.tenants, tenantID)
	s.batches = append(s.batches, changes)
	return s.err
}
