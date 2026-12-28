package subscription

import (
	"context"
	"errors"
	"time"

	"buf.build/go/protovalidate"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

func ready(auth biz.Session) *v1.ServerFrame {
	return &v1.ServerFrame{Response: &v1.ServerFrame_Ready_{Ready: &v1.ServerFrame_Ready{
		SessionId: auth.ID, GroupRevision: auth.Ticket.ACL, Generation: auth.Ticket.Generation,
		ExpireTime: stamp(auth.Expires),
		Limits: &v1.ServerFrame_Limits{
			MaxMessages: biz.MaxBatch, MaxInflight: auth.Window, MaxFrameBytes: maxOutput,
			MaxWaitDuration: durationpb.New(20 * time.Second),
		},
	}}}
}

func failure(id string, err error) *v1.ServerFrame {
	x := errorx.From(err)
	details := map[string]string{}
	for _, key := range []string{"outcome_unknown", "completed_not_replayable", "in_progress"} {
		if v := x.Metadata()[key]; v == "true" {
			details[key] = v
		}
	}
	return &v1.ServerFrame{RequestId: id, Response: &v1.ServerFrame_Error_{Error: &v1.ServerFrame_Error{
		Code: int32(x.Code()), Reason: x.Reason(), Message: x.Message(), RequestId: id, Details: details,
	}}}
}

func decodeFrame(data []byte) (*v1.ClientFrame, websocket.StatusCode) {
	if len(data) > maxInbound {
		return nil, websocket.StatusMessageTooBig
	}
	frame := &v1.ClientFrame{}
	if err := (protojson.UnmarshalOptions{RecursionLimit: 12}).Unmarshal(data, frame); err != nil {
		return nil, websocket.StatusProtocolError
	}
	if err := protovalidate.Validate(frame); err != nil {
		return nil, websocket.StatusProtocolError
	}
	if id := frame.GetRequestId(); id != "" && !valid(id, 4) {
		return nil, websocket.StatusProtocolError
	}
	return frame, 0
}

func (s *socket) read(ctx context.Context) (*v1.ClientFrame, websocket.StatusCode) {
	kind, data, err := s.conn.Read(ctx)
	if err != nil {
		if errors.Is(err, websocket.ErrMessageTooBig) {
			return nil, websocket.StatusMessageTooBig
		}
		if ctx.Err() != nil {
			return nil, websocket.StatusPolicyViolation
		}
		return nil, websocket.StatusNormalClosure
	}
	if kind != websocket.MessageText {
		return nil, websocket.StatusProtocolError
	}
	return decodeFrame(data)
}

type request struct {
	cmd  biz.Command
	pull *v1.ClientFrame_Pull
}

type packet struct {
	wire    []byte
	permit  biz.Permit
	pull    bool
	payload bool
}

func (s *socket) dispatch(ctx context.Context, frame *v1.ClientFrame) websocket.StatusCode {
	id := frame.GetRequestId()
	var receipted confirmation
	var method string
	switch op := frame.GetOperation().(type) {
	case *v1.ClientFrame_Pull_:
		if !s.pulling.CompareAndSwap(false, true) {
			return s.reject(id, biz.ErrConflict, false)
		}
		cmd := s.auth.Command("pull")
		cmd.RequestID = id
		s.pull <- request{cmd: cmd, pull: op.Pull}
		return 0
	case *v1.ClientFrame_Ack_:
		method, receipted = "ack", op.Ack
	case *v1.ClientFrame_Nack_:
		method, receipted = "nack", op.Nack
	case *v1.ClientFrame_Extend_:
		method, receipted = "extend", op.Extend
	default:
		return websocket.StatusProtocolError
	}
	c := s.auth.Command(method)
	c.RequestID = id
	limited, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, p, err := s.edge.api.receive(limited, c, receipted)
	if err != nil {
		return s.reject(id, err, false)
	}
	return s.offer(&v1.ServerFrame{RequestId: id, Response: &v1.ServerFrame_Result{Result: result}}, p, false)
}

func (s *socket) reject(id string, err error, pull bool) websocket.StatusCode {
	switch errorx.CodeOf(err) {
	case errorx.CodeUnauthenticated, errorx.CodePermissionDenied, errorx.CodeNotFound, errorx.CodeUnavailable:
		return websocket.StatusPolicyViolation
	default:
		return s.offer(failure(id, err), biz.Permit{}, pull)
	}
}
