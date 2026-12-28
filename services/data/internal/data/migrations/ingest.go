package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"
)

// 只在迁移器验证标识符后代入角色，不把权限委托给默认表级授权。
// 写者需要锁住可更新列才能执行 SELECT ... FOR UPDATE，永久证据表不授 DELETE。
func ingestPermissions(r Roles) *goose.Migration {
	return goose.NewGoMigration(20261227100002, exec(fmt.Sprintf(ingestPrivileges, r.App, r.Platform, r.Writer)),
		exec(fmt.Sprintf(dropIngestPrivileges, r.Writer)))
}

const ingestPrivileges = `
REVOKE ALL ON ingest_health,ingest_progress,ingest_bitmap,ingest_checkpoint,ingest_plan_gc,
    rule_aggregate_read,status_prefix,data_coverage,coverage_gap FROM PUBLIC,%[1]s,%[2]s,%[3]s;
GRANT SELECT (source_partition,partition_count,source_epoch,source_from,db_timeline,revision,checked_at,
    blocked,frozen,incident_id,unavailable_since,hard_loss,tail_seq,contiguous_seq)
    ON ingest_health TO %[1]s;
GRANT SELECT (id,source_epoch,cut_at,uplink,state,observed_at,settled_at)
    ON ingest_checkpoint TO %[1]s;
GRANT SELECT, INSERT, UPDATE, DELETE ON rule_aggregate_read TO %[1]s;
GRANT SELECT, INSERT, UPDATE ON status_prefix,data_coverage,coverage_gap TO %[1]s;

GRANT SELECT (id,source_partition,partition_count,source_epoch,source_from,db_timeline,baseline_digest,revision,
    checked_at,blocked,frozen,incident_id,unavailable_since,hard_loss,resumed_at,recovery_id,
    recovery_tenant,tail_seq,contiguous_seq,lease_owner,
    lease_until,lease_version,created_at,updated_at),
    INSERT (id,source_partition,partition_count,source_epoch,source_from,baseline_digest,
    blocked,frozen,checked_at,tail_seq,contiguous_seq),
    UPDATE (revision,checked_at,blocked,frozen,incident_id,unavailable_since,hard_loss,resumed_at,
    recovery_id,recovery_tenant,tail_seq,
    contiguous_seq,lease_owner,lease_until,lease_version,updated_at,updated_by)
    ON ingest_health TO %[3]s;
GRANT SELECT (id,source_epoch,stream,stream_created_at,topology_digest,consumers,base_seq,
    tail_seq,contiguous_seq,max_retry_seq,max_event_seq,frozen_reason,created_at,updated_at),
    INSERT (id,source_epoch,stream,stream_created_at,topology_digest,consumers,base_seq,
    tail_seq,contiguous_seq,max_retry_seq,max_event_seq),
    UPDATE (tail_seq,contiguous_seq,max_retry_seq,max_event_seq,topology_digest,consumers,
    frozen_reason,updated_at,updated_by)
    ON ingest_progress TO %[3]s;
GRANT SELECT (id,progress_id,block_no,bits,created_at), INSERT (id,progress_id,block_no,bits),
    UPDATE (bits,updated_at,updated_by), DELETE ON ingest_bitmap TO %[3]s;
GRANT SELECT (id,source_epoch,cut_at,topology_digest,uplink,max_retry_seq,retry_seq,max_event_seq,
    events,state,lease_version,observed_at,settled_at,created_at),
    INSERT (id,source_epoch,cut_at,topology_digest,uplink,state,lease_version,observed_at),
    UPDATE (state,max_retry_seq,retry_seq,max_event_seq,events,lease_version,settled_at,
    updated_at,updated_by), DELETE ON ingest_checkpoint TO %[3]s;
GRANT SELECT (id,source_epoch,source_partition,block_size,guard_seq,retired_through,intent,
    target_seq,purged_through,purge_until,sweep_through,checkpoint_id,uplink_seq,retry_seq,lease_version,checked_at,
    pending_since,purged_count,created_at,updated_at),
    INSERT (id,source_epoch,source_partition,block_size,guard_seq,retired_through,
    target_seq,purged_through,checked_at),
    UPDATE (guard_seq,retired_through,intent,target_seq,purged_through,purge_until,sweep_through,checkpoint_id,
    uplink_seq,retry_seq,lease_version,checked_at,pending_since,purged_count,updated_at,updated_by)
    ON ingest_plan_gc TO %[3]s;
GRANT SELECT (id,storage_tier,periods,aggregate_version,route_revision,raw_pruned_through,
    mirror_pruned_through,created_at),
    INSERT (id,storage_tier,periods,aggregate_version),
    UPDATE (storage_tier,periods,aggregate_version,route_revision,raw_pruned_through,mirror_pruned_through,updated_at)
    ON tenant_storage TO %[3]s;
GRANT SELECT (id,database_name,stable_name,product_tenant_id,product_id,columns,created_at,updated_at),
    INSERT (id,database_name,stable_name,product_tenant_id,product_id,columns),
    UPDATE (columns,updated_at) ON super_table TO %[3]s;
GRANT SELECT (id,database_name,stable_name,product_tenant_id,product_id,request_seq,handled_seq,
    state,error_code,error_message,attempts,next_attempt_at,requested_at,finished_at,updated_at),
    INSERT (id,database_name,stable_name,product_tenant_id,product_id,request_seq,handled_seq,
    state,attempts,next_attempt_at,requested_at),
    UPDATE (request_seq,handled_seq,state,error_code,error_message,attempts,next_attempt_at,
    requested_at,finished_at,updated_at) ON schema_request TO %[3]s;
GRANT SELECT (id,tenant_id,subject,ce_type,headers,payload,attempts,last_error,next_attempt_at,
    dead_at,created_at,published_at),
    INSERT (id,tenant_id,subject,ce_type,headers,payload,created_at),
    UPDATE (attempts,last_error,next_attempt_at,dead_at,published_at), DELETE ON mq_outbox TO %[3]s;
GRANT SELECT (consumer,mid,processed_at), DELETE ON mq_inbox TO %[3]s;
GRANT SELECT (id,tenant_id,device_id,product_id,source_epoch,cut_at,epoch,rank,effective_at,
    empty_prefix,source,coverage_revision,route_revision,status_revision,fold_cursor),
    INSERT (id,tenant_id,device_id,product_id,source_epoch,cut_at,epoch,rank,effective_at,
    empty_prefix,source,coverage_revision,route_revision,status_revision),
    UPDATE (cut_at,epoch,rank,effective_at,empty_prefix,source,coverage_revision,route_revision,
    status_revision,fold_cursor,updated_at,updated_by) ON status_prefix TO %[3]s;
GRANT SELECT (id,tenant_id,source,product_id,property_path,source_epoch,source_from,model_from,
    loss_through,complete_from,revision,model_version,compatible_since,semantic_digest,value_type,unit,
    scale,frozen,checked_at,next_repair_seq),
    INSERT (id,tenant_id,source,product_id,property_path,source_epoch,source_from,model_from,
    loss_through,complete_from,revision,model_version,compatible_since,semantic_digest,value_type,unit,
    scale,frozen,checked_at,next_repair_seq),
    UPDATE (source_from,model_from,loss_through,complete_from,revision,model_version,compatible_since,
    semantic_digest,value_type,unit,scale,frozen,checked_at,next_repair_seq,updated_at,updated_by)
    ON data_coverage TO %[3]s;
GRANT SELECT (id,tenant_id,incident_id,sources,product_id,property_path,range_start,range_end,
    watermarks,cause,state,verified_at,recovery_id,repair_seq,repair_cursor,expanded_at,created_at,updated_at),
    INSERT (id,tenant_id,incident_id,sources,product_id,property_path,range_start,range_end,
    watermarks,cause,state),
    UPDATE (sources,product_id,property_path,range_start,range_end,watermarks,cause,state,verified_at,
    recovery_id,repair_seq,repair_cursor,expanded_at,updated_at,updated_by) ON coverage_gap TO %[3]s;
`

const dropIngestPrivileges = `
REVOKE ALL ON tenant_storage,super_table,schema_request,mq_outbox,mq_inbox FROM %s;
`
