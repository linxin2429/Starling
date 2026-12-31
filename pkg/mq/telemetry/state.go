package telemetry

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

var (
	// ErrStale 表示键已被其他写入者更新，本次写入没有生效。
	ErrStale = errors.New("telemetry: 键的版本已变化")
	// ErrEpoch 表示记录属于另一个来源代，须先完成换代流程。
	ErrEpoch = errors.New("telemetry: 来源代不符")
	// ErrUnregistered 表示来源代尚未登记遥测日志。
	ErrUnregistered = errors.New("telemetry: 尚未登记遥测日志")
)

// 三个读者的名称，同时是名单、位置、重试 subject 和死信中的标识。
const (
	ReaderTimeseries = "data-writer-tdengine"
	ReaderLatest     = "data-writer-latest"
	ReaderRule       = "rule-eval"
)

// RequiredReaders 返回打开开关前必须就绪的读者。
func RequiredReaders() []string { return []string{ReaderTimeseries, ReaderLatest, ReaderRule} }

const (
	keyRoster = "roster"
	keySwitch = "switch"
	keyOwners = "owners"
)

// State 读写 iot_telemetry。全部读取由 leader 应答，全部写入以读到的版本为条件，旧的写入者不能让取值倒退。
type State struct {
	js     jetstream.JetStream
	epoch  uuid.UUID
	mu     sync.Mutex
	stream jetstream.Stream // 由 mu 保护，首次使用时取得
	alive  time.Duration    // 位置副本与分区归属的有效期
}

// NewState 绑定来源代。epoch 为零值时只能读取开关。
func NewState(c *mq.Conn, epoch uuid.UUID) *State {
	return NewStateFromJS(c.JetStream(), epoch)
}

// NewStateFromJS 供 iotctl 复用管理连接，登记读者和切换开关。
func NewStateFromJS(js jetstream.JetStream, epoch uuid.UUID) *State {
	return &State{js: js, epoch: epoch, alive: aliveWithin}
}

// Epoch 返回绑定的来源代。
func (s *State) Epoch() uuid.UUID { return s.epoch }

func (s *State) handle(ctx context.Context) (jetstream.Stream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stream != nil {
		return s.stream, nil
	}
	st, err := s.js.Stream(ctx, mq.StreamTelemetryState)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil, ErrUnregistered
	}
	if err != nil {
		return nil, fmt.Errorf("telemetry: 打开状态存储: %w", err)
	}
	if cfg := st.CachedInfo().Config; cfg.AllowDirect || cfg.MaxMsgsPerSubject != 1 {
		return nil, fmt.Errorf("%w: 状态存储允许非 leader 读取或保留历史", mq.ErrStreamMismatch)
	}
	s.stream = st
	return st, nil
}

func subjectOf(key string) string { return "$KV." + mq.BucketTelemetry + "." + key }

// load 读取一个键。键不存在时 revision 为 0。
func (s *State) load(ctx context.Context, key string, into any) (revision uint64, err error) {
	revision, _, err = s.entry(ctx, key, into)
	return revision, err
}

// entry 读取一个键，并返回服务端记录的写入时间。
func (s *State) entry(ctx context.Context, key string, into any) (revision uint64, written time.Time, err error) {
	st, err := s.handle(ctx)
	if err != nil {
		return 0, time.Time{}, err
	}
	m, err := st.GetLastMsgForSubject(ctx, subjectOf(key))
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return 0, time.Time{}, nil
	}
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("telemetry: 读取 %s: %w", key, err)
	}
	if err := json.Unmarshal(m.Data, into, json.RejectUnknownMembers(false)); err != nil {
		return 0, time.Time{}, fmt.Errorf("%w: %s 无法解析", ErrCorrupt, key)
	}
	return m.Sequence, m.Time, nil
}

// save 以 revision 为条件写入，返回新版本。结果不明时返回错误，调用方须重新读取。
func (s *State) save(ctx context.Context, key string, value any, revision uint64) (uint64, error) {
	raw, err := json.Marshal(value, json.Deterministic(true))
	if err != nil {
		return 0, fmt.Errorf("telemetry: 编码 %s: %w", key, err)
	}
	ack, err := s.js.PublishMsg(ctx, &nats.Msg{Subject: subjectOf(key), Data: raw},
		jetstream.WithExpectLastSequencePerSubject(revision), jetstream.WithExpectStream(mq.StreamTelemetryState),
		jetstream.WithRetryAttempts(0))
	if err != nil {
		if conflict(err) {
			return 0, ErrStale
		}
		return 0, fmt.Errorf("telemetry: 写入 %s: %w", key, err)
	}
	return ack.Sequence, nil
}

// conflict 判断服务端是否因末尾序号不符而拒绝。10164 表示同一条件仍有写入在途。
func conflict(err error) bool {
	const wrongLastSequence, concurrentLastSequence = 10071, 10164
	api, ok := errors.AsType[*jetstream.APIError](err)
	return ok && (api.ErrorCode == wrongLastSequence || api.ErrorCode == concurrentLastSequence)
}

type sourceValue struct {
	Epoch    string `json:"source_epoch"`
	Sequence int64  `json:"sequence"`
	Index    int32  `json:"index"`
	Last     bool   `json:"last"`
}

// Marked 是处理器已完成提交后动作的来源位置及其键版本。
type Marked struct {
	Source
	Revision uint64
}

func sourceKey(p int) string { return "source." + strconv.Itoa(p) }

// SourcePosition 读取处理器的来源位置。它晚于标准化日志更新，只会偏小，因此可以用来裁剪和取截点，
// 不能用来恢复写入。
func (s *State) SourcePosition(ctx context.Context, p int) (Marked, error) {
	var v sourceValue
	rev, err := s.load(ctx, sourceKey(p), &v)
	if err != nil || rev == 0 {
		return Marked{}, err
	}
	if v.Epoch != s.epoch.String() {
		return Marked{}, ErrEpoch
	}
	out := Marked{Source: Source{Sequence: v.Sequence, Index: v.Index, Last: v.Last}, Revision: rev}
	if !out.valid() {
		return Marked{}, ErrCorrupt
	}
	return out, nil
}

// SaveSourcePosition 在提交后动作完成后推进来源位置。
func (s *State) SaveSourcePosition(ctx context.Context, p int, at Source, revision uint64) (Marked, error) {
	rev, err := s.save(ctx, sourceKey(p), sourceValue{
		Epoch: s.epoch.String(), Sequence: at.Sequence, Index: at.Index, Last: at.Last,
	}, revision)
	if err != nil {
		return Marked{}, err
	}
	return Marked{Source: at, Revision: rev}, nil
}

type roster struct {
	Epoch   string   `json:"source_epoch"`
	Readers []string `json:"readers"`
}

// Readers 返回名单中的读者。裁剪须覆盖全部读者，名单为空时不能裁剪。
func (s *State) Readers(ctx context.Context) ([]string, error) {
	r, _, err := s.roster(ctx)
	return r.Readers, err
}

func (s *State) roster(ctx context.Context) (roster, uint64, error) {
	var r roster
	rev, err := s.load(ctx, keyRoster, &r)
	if err != nil || rev == 0 {
		return roster{}, rev, err
	}
	if r.Epoch != s.epoch.String() {
		return roster{}, rev, ErrEpoch
	}
	return r, rev, nil
}

// AddReader 把读者加入名单并写入位置 0。新增读者必须先调用它，再读取日志末尾作为起点，
// 否则两步之间的裁剪可能越过起点。重复加入没有副作用。
func (s *State) AddReader(ctx context.Context, reader string, partitions int) error {
	for range 8 {
		r, rev, err := s.roster(ctx)
		if err != nil {
			return err
		}
		if slices.Contains(r.Readers, reader) {
			return s.initPositions(ctx, reader, partitions)
		}
		r.Epoch = s.epoch.String()
		r.Readers = append(r.Readers, reader)
		slices.Sort(r.Readers)
		if _, err := s.save(ctx, keyRoster, r, rev); err == nil {
			return s.initPositions(ctx, reader, partitions)
		} else if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return ErrStale
}

func (s *State) initPositions(ctx context.Context, reader string, partitions int) error {
	for p := range partitions {
		at, err := s.ReaderPosition(ctx, reader, p)
		if err != nil {
			return err
		}
		if at.Revision != 0 {
			continue
		}
		_, err = s.save(ctx, positionKey(reader, p), positionValue{Epoch: s.epoch.String()}, 0)
		if err != nil && !errors.Is(err, ErrStale) {
			return err
		}
	}
	return nil
}

// RemoveReader 把停用的读者移出名单。调用前必须停止它的全部副本，否则尚未读取的数据会被裁掉。
func (s *State) RemoveReader(ctx context.Context, reader string) error {
	r, rev, err := s.roster(ctx)
	if err != nil {
		return err
	}
	n := len(r.Readers)
	r.Readers = slices.DeleteFunc(r.Readers, func(v string) bool { return v == reader })
	if len(r.Readers) == n {
		return nil
	}
	if len(r.Readers) == 0 {
		return errors.New("telemetry: 不能移除最后一个读者，日志会失去裁剪依据")
	}
	_, err = s.save(ctx, keyRoster, r, rev)
	return err
}

type positionValue struct {
	Epoch    string `json:"source_epoch"`
	Sequence uint64 `json:"sequence"`
	Served   bool   `json:"served"`
}

// Position 是供裁剪使用的位置副本。Revision 为 0 表示缺少记录，此时不能裁剪。
// Served 表示读者已在自己的数据库中登记并开始处理，由 iotctl 加入名单时写入的初始值为假。
// Written 是服务端记录的写入时间，读者空闲时也会定期更新。
type Position struct {
	Sequence, Revision uint64
	Served             bool
	Written            time.Time
}

func positionKey(reader string, p int) string { return "position." + reader + "." + strconv.Itoa(p) }

// ReaderPosition 读取位置副本。
func (s *State) ReaderPosition(ctx context.Context, reader string, p int) (Position, error) {
	var v positionValue
	revision, written, err := s.entry(ctx, positionKey(reader, p), &v)
	if err != nil || revision == 0 {
		return Position{Revision: revision}, err
	}
	if v.Epoch != s.epoch.String() || v.Sequence > math.MaxInt64 {
		return Position{Revision: revision}, ErrEpoch
	}
	return Position{Sequence: v.Sequence, Revision: revision, Served: v.Served, Written: written}, nil
}

// SaveReaderPosition 在数据库提交之后写入位置副本，因此它只会偏小。
func (s *State) SaveReaderPosition(
	ctx context.Context, reader string, p int, seq, revision uint64,
) (uint64, error) {
	return s.save(ctx, positionKey(reader, p),
		positionValue{Epoch: s.epoch.String(), Sequence: seq, Served: true}, revision)
}

// Switch 是接入节点使用的开关。Partitions 列出写入遥测日志的分区，其余分区仍走 UPLINK。
type Switch struct {
	Epoch      string `json:"source_epoch"`
	Partitions []int  `json:"partitions"`
}

// Switch 读取开关。没有设置过时返回关闭。
func (s *State) Switch(ctx context.Context) (Switch, uint64, error) {
	var v Switch
	rev, err := s.load(ctx, keySwitch, &v)
	if err != nil {
		return Switch{}, 0, err
	}
	return v, rev, nil
}

// aliveWithin 是位置副本与分区归属的有效期。处理器每秒续约，读者至少每 refreshInterval 更新一次，
// 超过它没有更新说明副本已经停止。
const aliveWithin = 3 * LeaseTTL

// Ready 核对能否打开开关：三个读者都已在自己的数据库中登记并正在处理全部分区，每个分区都有处理器。
// 登记之前写入的数据不会计入窗口截点，会使窗口提前就绪。服务停止后留下的旧状态不能算就绪，否则打开后上报会积压。
func (s *State) Ready(ctx context.Context, partitions int) error {
	names, err := s.Readers(ctx)
	if err != nil {
		return err
	}
	st, err := s.handle(ctx)
	if err != nil {
		return err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return fmt.Errorf("telemetry: 读取服务端时间: %w", err)
	}
	// 写入时间和当前时间都取自 NATS，不受操作者与各服务主机时钟的影响。
	since := info.TimeStamp.Add(-s.alive)
	var missing []error
	for _, name := range RequiredReaders() {
		if !slices.Contains(names, name) {
			missing = append(missing, fmt.Errorf("%w: 名单中没有读者 %s", ErrUnregistered, name))
			continue
		}
		for p := range partitions {
			at, err := s.ReaderPosition(ctx, name, p)
			if err != nil {
				return err
			}
			switch {
			case !at.Served:
				missing = append(missing, fmt.Errorf("%w: 读者 %s 尚未处理分区 %d", ErrUnregistered, name, p))
			case at.Written.Before(since):
				missing = append(missing, fmt.Errorf("%w: 读者 %s 已停止处理分区 %d", ErrUnregistered, name, p))
			}
		}
	}
	unowned, err := s.unowned(ctx, partitions, since)
	if err != nil {
		return err
	}
	for _, p := range unowned {
		missing = append(missing, fmt.Errorf("%w: 分区 %d 没有处理器", ErrUnregistered, p))
	}
	return errors.Join(missing...)
}

// unowned 返回没有处理器的分区。归属在 since 之后没有续约时，全部分区都视为没有。
func (s *State) unowned(ctx context.Context, partitions int, since time.Time) ([]int, error) {
	var owned ownersValue
	_, renewed, err := s.entry(ctx, keyOwners, &owned)
	if err != nil {
		return nil, err
	}
	valid := owned.Epoch == s.epoch.String() && !renewed.Before(since)
	var list []int
	for p := range partitions {
		if !valid || p >= len(owned.Owner) || owned.Owner[p] == "" {
			list = append(list, p)
		}
	}
	return list, nil
}

// SetSwitch 更新开关，只由 iotctl 调用。partitions 为分区总数，enabled 为空时全部关闭。
// 关闭不需要任何条件，打开前必须通过 Ready。
func (s *State) SetSwitch(ctx context.Context, enabled []int, partitions int, revision uint64) error {
	list := slices.Compact(slices.Sorted(slices.Values(enabled)))
	if list == nil {
		list = []int{}
	}
	if len(list) > 0 {
		if list[0] < 0 || list[len(list)-1] >= partitions {
			return fmt.Errorf("telemetry: 开关中的分区须在 0～%d 之间", partitions-1)
		}
		if err := s.Ready(ctx, partitions); err != nil {
			return err
		}
	}
	_, err := s.save(ctx, keySwitch, Switch{Epoch: s.epoch.String(), Partitions: list}, revision)
	return err
}
