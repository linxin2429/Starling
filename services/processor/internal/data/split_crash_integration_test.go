//go:build integration

package data

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const splitWorkerFlag = "STARLING_TEST_SPLIT_WORKER"

type splitCrash struct {
	Endpoint string
	Baseline ingest.Baseline
	Envelope biz.Envelope
}

// 每个阶段由独立进程开始，选定后的副本只读 JetStream，不能再借用原进程的产品与子设备配置。
func TestSplitPlanCrashRecovery(t *testing.T) {
	if cut := os.Getenv(splitWorkerFlag); cut != "" {
		runSplitWorker(t, cut)
		return
	}
	urls := mqtest.StartNATSCluster(t)
	ctx := t.Context()
	h := splitFixture(t, true)
	conn := clusterConn(t, urls[0], mq.DefaultAsyncMaxPending)
	first := readyCluster(t, conn, h, 3)
	second, err := conn.JetStream().CreateOrUpdateConsumer(ctx, h.baseline.Events[1].Name, jetstream.ConsumerConfig{
		Durable: "proof-event-reader", AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	h.produceUplink(t, conn)
	store := ingest.NewStore(conn)
	var plan ingest.Plan
	for i, cut := range []string{"before", "selected", "partial", "published", "replied", "confirmed"} {
		worker := splitCrash{Endpoint: urls[i%len(urls)], Baseline: h.baseline, Envelope: h.e}
		worker.interrupt(t, cut)
		p, ok, err := store.Lookup(ctx, h.baseline.Guards[0], 1, phaseIngress)
		require.NoError(t, err)
		require.Equal(t, i > 0, ok)
		if i == 1 {
			plan = p
		}
		require.Equal(t, plan.Digest, p.Digest)
		require.Equal(t, plan.Data, p.Data)
		for j, consumer := range []jetstream.Consumer{first, second} {
			var want uint64
			if i >= 2+j {
				want = 1 + uint64(j)
			}
			mqtest.WaitPending(t, consumer, want)
		}
		receipts, err := conn.JetStream().Stream(ctx, mq.StreamIngestReceipts)
		require.NoError(t, err)
		require.Equal(t, cut == "confirmed", receipts.CachedInfo().State.LastSeq > 0)
	}
	h.checkSplitRecovery(t, conn, urls[0])
}

func (h *ingestFixture) checkSplitRecovery(t *testing.T, conn *mq.Conn, url string) {
	t.Helper()
	ctx := t.Context()
	restarted := h.processorAt(t, conn, url, 5)
	recovered := reopen(t, restarted, h.e)
	require.Len(t, recovered.Subjects, 2)
	require.Len(t, recovered.Events, 3)
	require.Equal(t, 3*time.Minute, recovered.Subjects[1].LateThreshold)
	require.EqualValues(t, 7, recovered.Events[1].ModelVersion)
	require.False(t, recovered.Events[1].Points[0].RuleEligible)
	for i := range recovered.Events {
		e := &recovered.Events[i]
		require.True(t, e.Backfill)
		part := mq.Partition(e.DeviceID, h.cfg.Partitions)
		stream, err := conn.JetStream().Stream(ctx, h.baseline.Events[part].Name)
		require.NoError(t, err)
		saved, err := stream.GetLastMsgForSubject(ctx, e.Frozen.Subject)
		require.NoError(t, err)
		require.Equal(t, e.Frozen.Body, saved.Data)
		require.Equal(t, e.MID.String(), saved.Header.Get(mq.HeaderMsgID))
	}
	stream, err := conn.JetStream().Stream(ctx, mq.StreamIngestReceipts)
	require.NoError(t, err)
	msg, err := stream.GetLastMsgForSubject(ctx, mq.IngestReceiptSubject(0))
	require.NoError(t, err)
	b, err := h.cfg.Decode(&mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, b.SourceSequences)
	require.Equal(t, []int64{1, 2}, b.MaxEventSeq)
	h.checkMixedFormats(t, conn, restarted)
}

// 同一分区先选格式 2，再选格式 1。更换副本后交错读回，格式与各自的输出不能相互污染。
func (h *ingestFixture) checkMixedFormats(t *testing.T, conn *mq.Conn, i *Ingest) {
	t.Helper()
	ordinary := newPlanFixture(t)
	ordinary.e.Delivery.Epoch = h.cfg.Epoch
	ordinary.uplinkAt(t, conn, 2)
	s, d, err := i.Open(t.Context(), ordinary.e)
	require.NoError(t, err)
	require.Nil(t, d)
	want := ordinary.expandedDecision(time.Minute)
	want.Events = want.Events[:1]
	selected := selectCluster(t, i, s, ordinary.e, want)
	require.Empty(t, selected.Subjects)
	require.Len(t, reopen(t, i, h.e).Subjects, 2)
	again := reopen(t, i, ordinary.e)
	require.Empty(t, again.Subjects)
	compareFrozen(t, selected, again)
	store := ingest.NewStore(conn)
	for seq, version := range []int32{2, 1} {
		p, ok, err := store.Lookup(t.Context(), h.baseline.Guards[0], int64(seq+1), phaseIngress)
		require.NoError(t, err)
		require.True(t, ok)
		wire, err := decodePlan(p.Data)
		require.NoError(t, err)
		require.Equal(t, version, wire.FormatVersion)
	}
}

func (c *splitCrash) interrupt(t *testing.T, cut string) {
	t.Helper()
	bin, err := os.Executable()
	require.NoError(t, err)
	input, err := json.Marshal(c)
	require.NoError(t, err)
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	defer reader.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	child := exec.CommandContext(ctx, bin, "-test.run=^TestSplitPlanCrashRecovery$")
	child.Env = append(os.Environ(), splitWorkerFlag+"="+cut)
	child.Stdin = bytes.NewReader(input)
	child.ExtraFiles = []*os.File{writer}
	var log bytes.Buffer
	child.Stdout, child.Stderr = &log, &log
	startErr := child.Start()
	require.NoError(t, writer.Close())
	require.NoError(t, startErr)
	var pid int
	ready := json.UnmarshalRead(reader, &pid)
	killErr := child.Process.Kill()
	waitErr := child.Wait()
	require.NoError(t, ready, "%s: %s", cut, log.String())
	require.Equal(t, child.Process.Pid, pid)
	require.NoError(t, killErr)
	var exit *exec.ExitError
	require.ErrorAs(t, waitErr, &exit)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok && status.Signaled())
	require.Equal(t, syscall.SIGKILL, status.Signal())
	t.Logf("中断阶段 %s，PID %d", cut, pid)
}

func runSplitWorker(t *testing.T, cut string) {
	t.Helper()
	var c splitCrash
	require.NoError(t, json.UnmarshalRead(os.Stdin, &c))
	h := newPlanFixture(t)
	h.e, h.baseline, h.cfg.Epoch = c.Envelope, c.Baseline, c.Baseline.Epoch
	conn := clusterConn(t, c.Endpoint, mq.DefaultAsyncMaxPending)
	h.pub.pub = mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"})
	i := h.processorAt(t, conn, c.Endpoint, 1)
	switch cut {
	case "before", "selected":
		s, previous, err := i.Open(t.Context(), h.e)
		require.NoError(t, err)
		require.Nil(t, previous)
		d := h.splitDecision(true)
		d.Reply = biz.Reply{
			Identity: h.e.Identity, Node: h.e.Node, ConnectionID: h.e.ConnectionID,
			Topic: h.e.Topic + "_reply", Payload: []byte(`{"id":"h1","code":200}`),
		}
		if cut == "selected" {
			selectCluster(t, i, s, h.e, d)
		}
	default:
		h.resumeSplit(t, i, cut)
	}
	pipe := os.NewFile(3, "processor-ready")
	require.NotNil(t, pipe)
	require.NoError(t, json.MarshalWrite(pipe, os.Getpid()))
	require.NoError(t, pipe.Close())
	<-t.Context().Done()
}

func (h *ingestFixture) resumeSplit(t *testing.T, i *Ingest, cut string) {
	t.Helper()
	ctx := t.Context()
	d := reopen(t, i, h.e)
	if cut == "partial" {
		d.Events = d.Events[:1]
	}
	res := h.pub.PublishEvents(ctx, d.Events)
	require.Len(t, res, len(d.Events))
	maxima := make([]int64, h.cfg.Partitions)
	for _, r := range res {
		require.NoError(t, r.Err)
		maxima[r.Partition] = max(maxima[r.Partition], r.Sequence)
	}
	if cut == "partial" || cut == "published" {
		return
	}
	require.Equal(t, []int64{1, 2}, maxima)
	require.Equal(t, []byte(`{"id":"h1","code":200}`), d.Reply.Payload)
	h.pub.Reply(ctx, d.Reply)
	require.Len(t, h.probe.parents, 1)
	if cut == "confirmed" {
		item := biz.Completion{Position: *h.e.Delivery, MaxEventSeq: maxima}
		require.NoError(t, i.Confirm(ctx, []biz.Completion{item})[0])
	}
}
