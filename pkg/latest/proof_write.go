package latest

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// BackfillEvidence 由写入端在查询普通历史的前后核对，不能来自外部请求。
type BackfillEvidence struct {
	FillID                           uuid.UUID
	HistoryComplete, CheckpointReady bool
}

// MarkProofBackfilled 核对冷填 ID 和代次后才提交标记。历史不全时只更新展示，保留待补证标识。
func (w *Writer) MarkProofBackfilled(ctx context.Context, tenantID, deviceID uuid.UUID,
	points []*eventv1.PropertyPoint, evidence BackfillEvidence,
) error {
	if w.epoch == "" || evidence.FillID == uuid.Nil {
		return errorx.InvalidArgument("LATEST_INVALID_FILL", "缺少证明代次或回填标识")
	}
	wait := 0
	if evidence.HistoryComplete {
		wait = 302000
		if evidence.CheckpointReady {
			wait = 2000
		}
	}
	u := Update{TenantID: tenantID, DeviceID: deviceID, Points: points, Backfill: true}
	cmd, err := w.proofCommand(u, evidence.FillID, wait)
	if err != nil {
		return err
	}
	return w.proofWriteError(w.merge.Run(ctx, w.client, cmd.keys, cmd.args...).Err())
}

func (w *Writer) proofWriteError(err error) error {
	if redis.HasErrorPrefix(err, "CLOCKSKEW") {
		w.clock.blocked.Store(true)
		return ErrUnavailable.WithCause(err)
	}
	return writeError(err)
}

func (w *Writer) mergeResult(reply *redis.Cmd) Result {
	if w.epoch == "" {
		complete, err := reply.Int()
		return Result{Complete: complete == 1, Err: writeError(err)}
	}
	data, err := reply.Text()
	if err != nil {
		return Result{Err: w.proofWriteError(err)}
	}
	if data == "complete" {
		return Result{Complete: true}
	}
	raw, ts, ok := strings.Cut(data, ":")
	id, parseErr := idgen.FromCompact(raw)
	at, tsErr := strconv.ParseInt(ts, 10, 64)
	if !ok || parseErr != nil || id.Version() != 7 || tsErr != nil {
		return Result{Err: errorx.Internal("LATEST_INVALID_FILL", "回填标识无效")}
	}
	return Result{FillID: id, FillTime: time.UnixMilli(at).UTC()}
}

// 每轮同设备只提交一条，防止前一项遇到 NOSCRIPT 而重试时写到后一项之后。
func (w *Writer) applyWithProof(ctx context.Context, updates []Update) []Result {
	results := make([]Result, len(updates))
	count := make(map[[2]uuid.UUID]int, len(updates))
	var rounds [][]command
	for i := range updates {
		u := updates[i]
		cmd, err := w.proofCommand(u, uuid.Nil, 0)
		if err != nil {
			results[i].Err = err
			continue
		}
		cmd.index = i
		k := [2]uuid.UUID{u.TenantID, u.DeviceID}
		n := count[k]
		if n == len(rounds) {
			rounds = append(rounds, nil)
		}
		rounds[n] = append(rounds[n], cmd)
		count[k] = n + 1
	}
	for _, round := range rounds {
		missing := w.submit(ctx, round, w.merge.EvalSha, results)
		w.submit(ctx, missing, w.merge.Eval, results)
	}
	return results
}

type pointGroup struct {
	index        int
	ms           int64
	value, proof []byte
}

func (g pointGroup) add(value, proof []byte, ms int64) pointGroup {
	if g.value == nil || ms > g.ms {
		return pointGroup{index: g.index, ms: ms, value: value, proof: proof}
	}
	if ms == g.ms {
		if !bytes.Equal(g.value, value) || !bytes.Equal(g.proof, proof) {
			// 资格已冲突，同一毫秒再次出现最初的值也不能取得证明。
			g.proof = nil
		}
		g.value = value
	}
	return g
}

func (w *Writer) proofCommand(u Update, fill uuid.UUID, wait int) (command, error) {
	if err := validateIDs(u.TenantID, u.DeviceID); err != nil {
		return command{}, err
	}
	if w.clock.blocked.Load() {
		return command{}, ErrUnavailable
	}
	mode := "fill"
	if fill == uuid.Nil {
		mode = "apply"
		fill = idgen.New()
	}
	key := Key(u.TenantID, u.DeviceID)
	args := make([]any, 0, 6+3*len(u.Points))
	args = append(args, mode, w.epoch, idgen.Compact(fill), int64(ttl/time.Second), wait, w.clock.Now().UnixMilli())
	groups := make(map[string]pointGroup, len(u.Points))
	for _, p := range u.Points {
		g, found := groups[p.GetPropertyId()]
		next, err := g.merge(w.epoch, key, u, p)
		if err != nil {
			return command{}, err
		}
		if !found {
			next.index = len(args)
			args = append(args, p.PropertyId, nil, nil)
		}
		groups[p.PropertyId] = next
		args[next.index+1], args[next.index+2] = next.value, next.proof
	}
	return command{keys: []string{key, ProofKey(u.TenantID, u.DeviceID)}, args: args}, nil
}

func (g pointGroup) merge(epoch, key string, u Update, p *eventv1.PropertyPoint) (pointGroup, error) {
	if p.GetPropertyId() == "" || strings.Contains(p.GetPropertyId(), "@") ||
		!p.GetSampleTime().IsValid() || p.GetValue().GetValue() == nil {
		return g, errorx.InvalidArgument("LATEST_INVALID_POINT", "属性标识、采样时间或取值无效")
	}
	sample := p.SampleTime.AsTime()
	ms := sample.UnixMilli()
	value, err := proto.MarshalOptions{}.MarshalAppend(append(strconv.AppendInt(nil, ms, 10), ':'), p.Value)
	if err != nil {
		return g, errorx.InvalidArgument("LATEST_INVALID_POINT", "属性取值编码失败").WithCause(err)
	}
	var proof []byte
	if !u.Backfill && p.GetRuleEligible() && len(value) <= maxFieldSize {
		body := RuleProof{
			ProductID: u.ProductID, MID: u.MID, ModelVersion: u.ModelVersion,
			ReceiveTime: u.ReceiveTime, SampleTime: sample,
		}
		proof = body.encode(epoch, key, p.PropertyId, value)
	}
	return g.add(value, proof, ms), nil
}

// 先读完现有字段再写。中途遇错的脚本不保证回滚，故先撤代次，续期后最后一次 HSET 才发布证明。
// 参数依次为操作、代次、一次性回填 ID、TTL、等待毫秒数、主机毫秒时间，随后为字段、原值和完整证明组成的三元组。
const proofMergeScript = `
local key, pk = KEYS[1], KEYS[2]
local filling, epoch, token, wait = ARGV[1]=="fill", ARGV[2], ARGV[3], tonumber(ARGV[5])
local function ms(v)
  if v then local s=string.match(v,"^(-?%d+):") return tonumber(s) end
end
local function digits(v)
  if v and string.match(v,"^%d+$") then return tonumber(v) end
end
local function decimal(n) return string.format("%.0f", n) end
local function now()
  local t = redis.call("TIME")
  return t[1]*1000+math.floor(t[2]/1000)
end
local state = redis.call("HMGET",key,"@newest","@backfilled","@proof_epoch","@proof_floor","@fill_id","@fill_time")
local prior = redis.call("HMGET",pk,"@proof_epoch")[1]
local newest,filled,floor = tonumber(state[1] or ""),digits(state[2]),digits(state[4])
local same = state[3]==epoch
local valid = same and prior==epoch
local warm = same and filled and floor and not state[5] and (floor-filled==2000 or floor-filled==302000)
local pending,created = state[5],digits(state[6])
local stamp=now()
if math.abs(stamp-tonumber(ARGV[6]))>2000 or (same and ((created and created>stamp) or (filled and filled>stamp))) then
  return redis.error_reply("CLOCKSKEW untrusted proof time")
end
if filling and (not same or pending~=token or not created) then
  return redis.error_reply("STALEFILL obsolete task")
end
if not newest then
  for _,raw in ipairs(redis.call("HVALS",key)) do
    local m = ms(raw)
    if m and (not newest or m>newest) then newest=m end
  end
end
local fields,values,proofs = {},{},{}
for i=7,#ARGV,3 do fields[#fields+1]=ARGV[i] end
if #fields>0 then
  values=redis.call("HMGET",key,unpack(fields))
  proofs=redis.call("HMGET",pk,unpack(fields))
end
for j=1,#fields do
  if (values[j] and not ms(values[j])) or (not values[j] and proofs[j]) then
    valid,warm=false,false
  end
end
if not warm and not filling and (not same or not pending or not created) then
  pending,created=token,stamp
end
if not valid or not warm then redis.call("DEL",pk) end
redis.call("HSET",pk,"@proof_epoch","pending")
local save,puts,drops = {},{"@proof_epoch",epoch},{}
for j,field in ipairs(fields) do
  local value,proof = ARGV[3*j+5],ARGV[3*j+6]
  local m,s=ms(value),ms(values[j])
  if not s or m>=s then
    if not newest or m>newest then newest=m end
    puts[#puts+1],puts[#puts+2]=field,value
    local keep=valid and warm and s==m and value==values[j] and (filling or proof==proofs[j])
    if not keep then drops[#drops+1]=field end
    if not filling and warm and (not s or m>s) and m>floor and #proof==97 then
      save[#save+1],save[#save+2]=field,proof
    end
  end
end
if #drops>0 then redis.call("HDEL",pk,unpack(drops)) end
if newest then puts[#puts+1],puts[#puts+2]="@newest",decimal(newest) end
if not warm then
  redis.call("HDEL",key,"@proof_floor")
  puts[#puts+1],puts[#puts+2]="@fill_id",pending
  puts[#puts+1],puts[#puts+2]="@fill_time",decimal(created)
end
redis.call("HSET",key,unpack(puts))
if filling then
  if wait==2000 or wait==302000 then
    redis.call("HSET",key,"@backfilled",decimal(stamp),"@proof_floor",decimal(stamp+wait))
    redis.call("HDEL",key,"@fill_id","@fill_time")
    warm=true
  else
    redis.call("HSET",key,"@backfilled",decimal(stamp))
  end
end
if #save>0 then redis.call("HSET",pk,unpack(save)) end
redis.call("EXPIRE",key,ARGV[4])
redis.call("EXPIRE",pk,ARGV[4])
redis.call("HSET",pk,"@proof_epoch",epoch)
if warm then return "complete" end
return pending..":"..decimal(created)
`

// StopSigning 在物理来源身份失效时永久封闭当前句柄的实时签发和冷回填。
// 此后只有经核验的新部署才能重新构建写入器。
func (w *Writer) StopSigning() {
	if w.clock != nil {
		w.clock.blocked.Store(true)
	}
}
