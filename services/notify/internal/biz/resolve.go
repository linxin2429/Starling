package biz

import (
	"bytes"
	"context"
	"crypto/hmac"
	"errors"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type person struct {
	Recipient
	matches []Selector
}

func mergePeople(out map[uuid.UUID]*person, people []Recipient, selectors []Selector, group *Selector) error {
	for _, u := range people {
		entry, found := out[u.UserID]
		if !found {
			entry = &person{Recipient: u}
			out[u.UserID] = entry
		} else if entry.Revision != u.Revision || entry.Address != u.Address || entry.Available != u.Available {
			return ErrUnavailable
		}
		if group != nil {
			entry.matches = append(entry.matches, *group)
			continue
		}
		if len(u.Selectors) == 0 {
			return ErrIntegrity
		}
		for _, i := range u.Selectors {
			if i < 0 || int(i) >= len(selectors) {
				return ErrIntegrity
			}
			entry.matches = append(entry.matches, selectors[i])
		}
	}
	if len(out) > 500 {
		return ErrSelector
	}
	return nil
}

func compareIDs(x, y uuid.UUID) int { return bytes.Compare(x[:], y[:]) }

// 同一份通知跨分支复用原值班快照。派发复核不传缓存，仍查询原时刻的当前排班。
func (s *System) onDuty(ctx context.Context, t, id uuid.UUID, at time.Time,
	duties map[uuid.UUID]DutyEvidence,
) (DutyEvidence, error) {
	if old, ok := duties[id]; ok {
		return old, nil
	}
	users, revision, err := s.auth.OnCall(ctx, t, id, at)
	if err != nil {
		return DutyEvidence{}, err
	}
	if len(users) > 500 {
		return DutyEvidence{}, ErrSelector
	}
	users = slices.Clone(users)
	slices.SortFunc(users, compareIDs)
	snapshot := DutyEvidence{At: at, Revision: revision, UserIDs: slices.Compact(users)}
	if duties != nil {
		duties[id] = snapshot
	}
	return snapshot, nil
}

func (s *System) group(ctx context.Context, t uuid.UUID, field string, sel Selector, at time.Time,
	only []uuid.UUID, out map[uuid.UUID]*person, duties map[uuid.UUID]DutyEvidence,
) error {
	duty, err := s.onDuty(ctx, t, sel.ID, at, duties)
	if err != nil {
		return err
	}
	sel.Version = duty.Revision
	for block := range slices.Chunk(duty.UserIDs, 64) {
		batch := make([]Selector, 0, len(block))
		for _, user := range block {
			if len(only) == 0 || slices.Contains(only, user) {
				batch = append(batch, Selector{Kind: User, ID: user})
			}
		}
		if len(batch) == 0 {
			continue
		}
		people, err := s.auth.Recipients(ctx, t, batch, field, only)
		if err != nil {
			return err
		}
		if err := mergePeople(out, people, batch, &sel); err != nil {
			return err
		}
	}
	return nil
}

func (s *System) people(ctx context.Context, t uuid.UUID, field string, selectors []Selector,
	at time.Time, only []uuid.UUID,
) (map[uuid.UUID]*person, error) {
	return s.selections(ctx, t, field, selectors, at, only, nil)
}

func (s *System) selections(ctx context.Context, t uuid.UUID, field string, selectors []Selector,
	at time.Time, only []uuid.UUID, duties map[uuid.UUID]DutyEvidence,
) (map[uuid.UUID]*person, error) {
	out := make(map[uuid.UUID]*person)
	candidates := make([]Selector, 0, len(selectors))
	for _, sel := range selectors {
		switch sel.Kind {
		case OnCall:
			if err := s.group(ctx, t, field, sel, at, only, out, duties); err != nil {
				return nil, err
			}
		case User, Role, Department:
			candidates = append(candidates, sel)
		default:
		}
	}
	if len(candidates) > 0 {
		users, err := s.auth.Recipients(ctx, t, candidates, field, only)
		if err != nil {
			return nil, err
		}
		if err := mergePeople(out, users, candidates, nil); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func targetFor(n *Notification, b Branch, idx int) *Target {
	return &Target{
		NotificationID: n.ID, Branch: idx, Channel: b.Channel.Reference,
		Protocol: b.Channel.Definition.ChannelType, ExpiresAt: n.ExpiresAt,
		DeliveryCapable: b.Channel.Approval.DeliveryCapable,
		State:           Processing, CreatedAt: n.CreatedAt, UpdatedAt: n.CreatedAt,
	}
}

// candidate 只活在本轮解析内。核验初次解析的地址后仅提交目标证据，写出时再回源取得明文。
type candidate struct {
	*Target
	address string
	local   *LocalRecipient
}

func (s *System) targets(ctx context.Context, t uuid.UUID, n *Notification, b Branch, idx int) ([]candidate, error) {
	ch := b.Channel.Definition.ChannelType
	if endpointOnly(ch) {
		item := targetFor(n, b, idx)
		item.Recipient.AddressHash = s.destination(t, "endpoint", b.Channel.Definition.Endpoint.Identity(ch))
		item.Recipient.Selectors = slices.Clone(b.Selectors)
		items := []candidate{{Target: item}}
		recordSelection(n, b, idx, items)
		return items, nil
	}
	out := make([]candidate, 0, len(b.Selectors))
	if n.Duties == nil {
		n.Duties = make(map[uuid.UUID]DutyEvidence)
	}
	people, err := s.selections(ctx, t, addressType(ch), b.Selectors, n.OccurredAt, nil, n.Duties)
	if err != nil {
		return nil, err
	}
	ids := slices.SortedFunc(maps.Keys(people), compareIDs)
	for _, id := range ids {
		person := people[id]
		item := candidate{Target: targetFor(n, b, idx)}
		x := &item.Recipient
		x.UserID = person.UserID
		x.UserRevision = person.Revision
		x.Selectors = person.matches
		x.AddressHash = s.destination(t, "user", x.UserID.String())
		if ch != Inbox {
			addr, err := dispatch.NormalizeAddress(ch, person.Address)
			if !person.Available || err != nil {
				item.State, item.Reason = Failed, "NO_ADDRESS"
			} else {
				x.AddressHash = s.destination(t, addressType(ch), addr)
				item.address = addr
			}
		}
		out = append(out, item)
	}
	for _, sel := range b.Selectors {
		if sel.Kind != External {
			continue
		}
		contact := b.Contacts[sel.ID]
		item := targetFor(n, b, idx)
		item.Recipient = RecipientEvidence{
			ContactID: sel.ID, ContactVersion: sel.Version,
			Selectors: []Selector{sel}, AddressHash: s.destination(t, addressType(ch),
				contact.Definition.Address),
		}
		out = append(out, candidate{Target: item})
	}
	if len(out) == 0 {
		item := targetFor(n, b, idx)
		item.State, item.Reason = Failed, "NO_RECIPIENT"
		if slices.ContainsFunc(b.Selectors, func(sel Selector) bool { return sel.Kind == OnCall }) {
			item.Reason = "NO_ON_CALL"
		}
		item.Recipient.AddressHash = s.destination(t, "empty", strconv.Itoa(idx))
		out = append(out, candidate{Target: item})
	}
	recordSelection(n, b, idx, out)
	return out, nil
}

type destinationKey struct {
	category string
	token    string
}

func combine(existing, next *Target, snap *Snapshot) {
	x, y := existing.Recipient, next.Recipient
	existing.Recipient.Matched = append(existing.Recipient.Matched, y.Matched...)
	if x.UserID != y.UserID || x.ContactID != y.ContactID || existing.Channel != next.Channel ||
		snap.Bindings[existing.Branch].Template.Reference != snap.Bindings[next.Branch].Template.Reference {
		existing.State, existing.Reason = Failed, "AMBIGUOUS_TARGET"
		return
	}
	existing.Recipient.Selectors = append(existing.Recipient.Selectors, y.Selectors...)
}

// 即使同一分支已有其他匹配者，也须保存空组原因，不能将它算成第二个逻辑失败目标。
func recordSelection(n *Notification, b Branch, idx int, items []candidate) {
	for ordinal, sel := range b.Selectors {
		hit := Selection{Branch: idx, Index: ordinal}
		if sel.Kind == OnCall {
			hit.ScheduleRevision = n.Duties[sel.ID].Revision
		}
		found := false
		for _, item := range items {
			if item.matches(sel) {
				found = true
				item.Recipient.Matched = append(item.Recipient.Matched, hit)
			}
		}
		if !found {
			hit.Reason = "NO_RECIPIENT"
			if sel.Kind == OnCall {
				hit.Reason = "NO_ON_CALL"
			}
			n.Unmatched = append(n.Unmatched, hit)
		}
	}
}

func (c candidate) matches(sel Selector) bool {
	return slices.ContainsFunc(c.Recipient.Selectors, func(hit Selector) bool {
		if hit.Kind == OnCall {
			hit.Version = 0
		}
		return hit == sel
	})
}

func (s *System) expand(ctx context.Context, t uuid.UUID, n *Notification, snap *Snapshot) ([]*Target, error) {
	unique := make(map[destinationKey]*Target)
	var ordered []candidate
	for i, b := range snap.Bindings {
		items, err := s.targets(ctx, t, n, b, i)
		if err != nil {
			return nil, err
		}

		for _, item := range items {
			key := destinationKey{channelGroup(item.Protocol), string(item.Recipient.AddressHash)}
			if prior := unique[key]; prior != nil {
				combine(prior, item.Target, snap)
				continue
			}
			unique[key] = item.Target
			ordered = append(ordered, item)
		}
		if len(unique) > 500 {
			return nil, ErrSelector
		}
	}
	return s.planTargets(ctx, t, n, snap, ordered)
}

type targetCheck struct {
	Due            time.Time
	Address        string
	Quiet, Contact Schedule
}

func (s *System) planTarget(ctx context.Context, t uuid.UUID, n *Notification, snap *Snapshot,
	item candidate,
) (targetCheck, error) {
	check, err := s.verifyRecipient(ctx, t, n, item, snap.Bindings[item.Branch], false)
	switch {
	case errors.Is(err, ErrUnverified), errors.Is(err, ErrDenied):
		item.State, item.Reason = Suppressed, "OPTED_OUT"
	case err != nil:
		return check, err
	default:
		plannedAt := s.now()
		check.Due, err = FirstAllowed(plannedAt, n.ExpiresAt, snap.Route.Definition.Availability,
			check.Contact, check.Quiet)
		if err != nil {
			return check, err
		}
		item.Deferred = check.Due.After(plannedAt)
		if check.Due.IsZero() {
			item.State, item.Reason = Suppressed, "QUIET_UNTIL_EXPIRED"
		}
	}
	return check, nil
}

func (s *System) verifyRecipient(ctx context.Context, t uuid.UUID, n *Notification, item candidate,
	b Branch, recheck bool,
) (targetCheck, error) {
	var x targetCheck
	rec := &item.Recipient
	switch {
	case rec.UserID != uuid.Nil:
		var err error
		x, err = s.checkUser(ctx, t, n, item, recheck)
		if err != nil {
			return x, err
		}
	case rec.ContactID != uuid.Nil:
		contact := b.Contacts[rec.ContactID]
		if contact == nil || contact.Version != rec.ContactVersion ||
			!contact.Definition.consents(n.Category, item.Protocol, s.now()) {
			return x, ErrUnverified
		}
		x.Contact = contact.Definition.Availability
		x.Address = contact.Definition.Address
		if !recheck {
			rec.Locale, rec.Zone = contact.Definition.Locale, x.Contact.Zone
		}
	default:
		if !endpointOnly(item.Protocol) {
			return x, ErrIntegrity
		}
	}
	if x.Address != "" {
		if err := s.checkDestination(ctx, t, item, x.Address); err != nil {
			return x, err
		}
	}
	return x, nil
}

func (s *System) checkDestination(ctx context.Context, t uuid.UUID, item candidate, address string) error {
	digest := item.Recipient.AddressHash
	if !hmac.Equal(digest, s.destination(t, addressType(item.Protocol), address)) {
		return ErrUnverified
	}
	if item.local != nil {
		if item.local.Denied {
			return ErrDenied
		}
		return nil
	}
	denied, err := s.repo.Denied(ctx, t, channelGroup(item.Protocol), digest)
	if err != nil {
		return err
	}
	if denied {
		return ErrDenied
	}
	return nil
}

func (s *System) revalidateUser(ctx context.Context, a Actor, n *Notification, item *Target) (string, error) {
	field := addressType(item.Protocol)
	current, err := s.people(ctx, a.TenantID, field, item.Recipient.Selectors, n.OccurredAt, []uuid.UUID{a.UserID})
	if err != nil {
		return "", err
	}
	person := current[a.UserID]
	if person == nil || person.Revision != item.Recipient.UserRevision {
		return "", ErrUnverified
	}
	if item.Protocol == Inbox {
		return "", nil
	}
	if !person.Available {
		return "", ErrUnverified
	}
	addr, err := dispatch.NormalizeAddress(item.Protocol, person.Address)
	if err != nil {
		return "", ErrUnverified
	}
	person.Address = addr
	if err := s.verifiedAddress(ctx, a, field, person.Recipient); err != nil {
		return "", err
	}
	return addr, nil
}

func (s *System) bucket(t uuid.UUID, n *Notification, item *Target, snap *Snapshot) BatchKey {
	width := snap.Route.Definition.MergeWindow
	due := item.DueAt
	useSingle := func() BatchKey { return BatchKey{Digest: s.sign(t, "single", item.ID[:]), Start: due, Due: due} }
	if width == 0 || n.Storm || n.EventType == "" || n.MergeScope == "" {
		return useSingle()
	}
	start := time.Unix((due.Unix()/int64(width/time.Second))*int64(width/time.Second), 0).UTC()
	if !start.Add(width).Before(item.ExpiresAt) {
		return useSingle()
	}
	event, severity := "", int64(0)
	for _, v := range n.Variables {
		switch v.Key {
		case "event", "event_type":
			event = v.Text
		case "level", "severity":
			severity = v.Integer
		}
	}
	// 合并范围只取可信来源与审批定义。模板变量仅能细分，不能改变来源事件归属。
	recipient, err := s.fingerprint(t, "merge/recipient", item.Recipient)
	if err != nil {
		return useSingle()
	}
	key := s.sign(t, "merge", []byte(n.Source), n.Route.ID[:], []byte(strconv.FormatInt(n.Route.Version, 10)),
		[]byte(strconv.Itoa(item.Branch)), item.Channel.ID[:], recipient,
		[]byte(n.EventType), []byte(n.MergeScope), []byte(strconv.FormatBool(n.ExternalDenied)),
		[]byte(n.Category), []byte(strconv.FormatInt(severity, 10)), []byte(event))
	return BatchKey{Digest: key, Start: start, Due: start.Add(width)}
}

func (s *System) checkUser(ctx context.Context, t uuid.UUID, n *Notification, item candidate,
	recheck bool,
) (targetCheck, error) {
	var x targetCheck
	rec := &item.Recipient
	user := Actor{TenantID: t, UserID: rec.UserID}
	var p *Preference
	var err error
	if item.local != nil {
		p = item.local.Preference
		if p == nil || p.UserID != user.UserID {
			return x, ErrIntegrity
		}
	} else {
		p, err = s.repo.Preference(ctx, user)
		if err != nil {
			return x, err
		}
	}
	if !p.allows(n.Category, item.Protocol) {
		return x, ErrDenied
	}
	if !recheck {
		rec.Locale, rec.Zone, rec.PreferenceRevision = p.Locale, p.Quiet.Zone, p.Revision
	}
	x.Quiet = p.Quiet
	if recheck && p.Withdrawals[n.Category+"/"+channelGroup(item.Protocol)] > rec.PreferenceRevision {
		return x, ErrDenied
	}
	if recheck {
		x.Address, err = s.revalidateUser(ctx, user, n, item.Target)
	} else if item.Protocol != Inbox {
		x.Address = item.address
		person := Recipient{Address: item.address, Revision: rec.UserRevision}
		field := addressType(item.Protocol)
		if item.local != nil {
			err = s.matchAddress(ctx, user, field, person, item.local.Proof)
		} else {
			err = s.verifiedAddress(ctx, user, field, person)
		}
	}
	return x, err
}
