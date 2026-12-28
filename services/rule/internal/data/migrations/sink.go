package migrations

import (
	"maps"
	"slices"
	"strings"

	"github.com/pressly/goose/v3"
)

// 每次访问必须登录到分组角色且命中权威租户路由。SET ROLE 或伪造 app.tenant_id 均不能改组。
func sinkGrants(r Roles) *goose.Migration {
	permissions := sinkPermissions()
	revoke := "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM " + r.Sink
	up := make([]string, 1, 2*len(permissions)+8)
	down := make([]string, 1, len(permissions)+6)
	up[0], down[0] = revoke, revoke
	for _, table := range slices.Sorted(maps.Keys(permissions)) {
		grants := permissions[table]
		allowed := `session_user::text = 'rule_sink_' || replace(group_name,'-','_')`
		if table != "rule_sink_route" {
			allowed += ` AND EXISTS(SELECT 1 FROM rule_sink_route r WHERE r.tenant_id=` + table +
				`.tenant_id AND r.group_name=` + table + `.group_name)`
		}
		up = append(up, "GRANT "+grants+" ON "+table+" TO "+r.Sink,
			"CREATE POLICY sink_group ON "+table+" AS RESTRICTIVE TO "+r.Sink+
				" USING ("+allowed+") WITH CHECK ("+allowed+")")
		down = append(down, "DROP POLICY sink_group ON "+table)
	}
	// 只能看到本组有真实指针的补偿身份和摘要，不能读取原始消息、审批人或其他类型的补偿。
	up = append(up, `GRANT SELECT (tenant_id,original_mid,replay_no,wire_digest,policy_revision,status,subject)
        ON rule_replay TO `+r.Sink,
		"CREATE POLICY sink_group ON rule_replay AS RESTRICTIVE FOR SELECT TO "+r.Sink+`
        USING (EXISTS(SELECT 1 FROM rule_sink_dispatch d WHERE d.tenant_id=rule_replay.tenant_id
        AND d.action_id=rule_replay.original_mid AND d.replay_count>=rule_replay.replay_no))`)
	down = append(down, "DROP POLICY sink_group ON rule_replay")
	guard := `EXISTS(SELECT 1 FROM rule_sink_dispatch d
    WHERE d.action_id=mq_inbox.mid AND d.tenant_id=current_setting('app.tenant_id')::uuid
     AND (mq_inbox.consumer='rule-sink-'||d.group_name
       OR (mq_inbox.consumer='rule-sink-confirmed' AND EXISTS(
         SELECT 1 FROM rule_delivery w JOIN rule_delivery_attempt a
           ON a.tenant_id=w.tenant_id AND a.id=w.attempt_id AND a.created_at=w.attempt_at
          WHERE w.tenant_id=d.tenant_id AND w.action_id=d.action_id AND w.state='SENDING'
          AND a.started_at IS NOT NULL AND a.authorized_at IS NOT NULL AND a.finished_at IS NULL))))`
	up = append(up,
		"ALTER TABLE mq_inbox ENABLE ROW LEVEL SECURITY",
		"ALTER TABLE mq_inbox FORCE ROW LEVEL SECURITY",
		"CREATE POLICY eval_inbox ON mq_inbox TO "+r.App+" USING (true) WITH CHECK (true)",
		"GRANT SELECT (consumer,mid),INSERT (consumer,mid) ON mq_inbox TO "+r.Sink,
		"CREATE POLICY sink_inbox ON mq_inbox TO "+r.Sink+" USING ("+guard+") WITH CHECK ("+guard+")")
	down = append(down, "DROP POLICY sink_inbox ON mq_inbox", "DROP POLICY eval_inbox ON mq_inbox",
		"ALTER TABLE mq_inbox NO FORCE ROW LEVEL SECURITY", "ALTER TABLE mq_inbox DISABLE ROW LEVEL SECURITY")
	return goose.NewGoMigration(20261227050900, exec(strings.Join(up, ";\n")), exec(strings.Join(down, ";\n")))
}

func sinkPermissions() map[string]string {
	return map[string]string{
		"rule_sink_route": "SELECT (tenant_id,group_name,route_revision)",
		"rule_sink_dispatch": `SELECT (id,tenant_id,group_name,route_revision,policy_revision,target_id,target_revision,
            send_epoch,action_id,sequence_no,wire_digest,event_time,deadline,state,publish_seq,published_at,handoff_at,
            is_queryable,is_deduplicated,released_at,replay_count,transport_revision,created_at)`,
		"rule_sink_budget": "SELECT,UPDATE (available_at,updated_at,updated_by)",
		"rule_sink_runtime": `
            SELECT,UPDATE (circuit,failures,trips,probe_at,probe_until,probe_id,recovered_at,polled_at,
            updated_at,updated_by)`,
		"rule_sink_test": `
            SELECT (id,tenant_id,group_name,target_id,target_revision,policy_revision,route_revision,state,
            deadline,lease_generation,lease_until,attempt_id,request_id,authorized_at,permit_until,
            started_at,created_at,updated_at),
            UPDATE (state,lease_generation,lease_until,attempt_id,request_id,started_at,phases,
            reason,updated_at,updated_by)`,
		"rule_delivery": `SELECT,INSERT,UPDATE (state,reason,result_revision,write_count,query_count,delay_count,
            has_unresolved,first_write_at,last_write_at,next_attempt_at,retry_not_before,
            lease_generation,lease_until,attempt_id,request_id,attempt_at,purpose,work_deadline,updated_at,updated_by)`,
		"rule_delivery_attempt": `SELECT,INSERT (id,tenant_id,group_name,target_id,action_id,delivery_id,
            lease_generation,purpose,request_id,outcome,reason,created_at,updated_at,created_by,updated_by),
            UPDATE (late_at,late_outcome,late_digest,started_at,finished_at,outcome,reason,
            evidence_digest,updated_at,updated_by)`,
	}
}
