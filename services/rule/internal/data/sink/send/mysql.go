package send

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"strings"
	"time"

	mysql "github.com/go-sql-driver/mysql"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

func (a *attempt) mysqlConfig(ctx context.Context) (*mysql.Config, error) {
	d := &a.m.Config
	cfg := mysql.NewConfig()
	cfg.Net, cfg.Addr = "tcp", net.JoinHostPort(d.Host, "3306")
	cfg.User, cfg.Passwd, cfg.DBName = a.m.Credential.Login, string(a.m.Credential.Secret), d.Database
	cfg.DialFunc = a.dbDial(ctx)
	cfg.Logger = &mysql.NopLogger{}
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = 2*time.Second, d.RequestTimeout, d.RequestTimeout
	cfg.MaxAllowedPacket = maxFrame
	cfg.AllowAllFiles, cfg.AllowCleartextPasswords, cfg.AllowFallbackToPlaintext = false, false, false
	cfg.MultiStatements, cfg.InterpolateParams = false, false
	cfg.RejectReadOnly = true
	cfg.Loc = time.UTC
	var err error
	cfg.TLS, err = a.tlsConfig(d.Host)
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

func (a *attempt) mysql(ctx context.Context) biz.Outcome {
	cfg, err := a.mysqlConfig(ctx)
	if err != nil {
		return outcome(biz.PolicyBlocked, "MYSQL_POLICY")
	}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return outcome(biz.PolicyBlocked, "MYSQL_CONFIG")
	}
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)
	conn, err := db.Conn(ctx)
	if err != nil {
		if e, ok := errors.AsType[*mysql.MySQLError](err); ok && (e.Number == 1045 || e.Number == 1044) {
			return outcome(biz.PolicyBlocked, "MYSQL_AUTH")
		}
		return a.failure(err)
	}
	defer func() { _ = conn.Close() }()
	a.pass(auth)
	if a.m.Purpose == biz.ProbeOnly {
		if err := a.begin(ctx); err != nil {
			return a.failure(err)
		}
		return mysqlProbe(ctx, conn, a.m.Config.Table)
	}
	return a.mysqlTransaction(ctx, conn)
}

func (a *attempt) mysqlTransaction(ctx context.Context, conn *sql.Conn) biz.Outcome {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return a.failure(err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := a.begin(ctx); err != nil {
		return a.failure(err)
	}
	o, err := mysqlRow(ctx, tx, a.m)
	if err != nil {
		if rollback := tx.Rollback(); rollback == nil {
			return outcome(biz.Rejected, "MYSQL_ROLLED_BACK")
		}
		return a.failure(err)
	}
	if err := tx.Commit(); err != nil {
		return a.failure(err)
	}
	return o
}

func mysqlRow(ctx context.Context, tx *sql.Tx, m *biz.Material) (biz.Outcome, error) {
	if err := m.Config.Validate(); err != nil {
		return biz.Outcome{}, err
	}
	table := "`" + m.Config.Table + "`"
	if m.Purpose == biz.Send {
		const insert = "INSERT INTO {table} (target_id,message_id,payload_digest,payload,signature,event_time) " +
			"VALUES (?,?,?,?,?,?)"
		query := strings.Replace(insert, "{table}", table, 1)
		_, err := tx.ExecContext(ctx, query, m.TargetID, m.ActionID, digest(m),
			m.Payload, m.Signature, m.EventTime.UTC())
		if err == nil {
			return outcome(biz.Confirmed, "MYSQL_INSERTED"), nil
		}
		if e, ok := errors.AsType[*mysql.MySQLError](err); !ok || e.Number != 1062 {
			return biz.Outcome{}, err
		}
	}
	var hash string
	const selectKey = "SELECT payload_digest FROM {table} WHERE target_id=? AND message_id=?"
	query := strings.Replace(selectKey, "{table}", table, 1)
	err := tx.QueryRowContext(ctx, query, m.TargetID, m.ActionID).Scan(&hash)
	if errors.Is(err, sql.ErrNoRows) {
		if m.Purpose == biz.Query {
			return outcome(biz.Absent, "ROW_MISSING"), nil
		}
		return outcome(biz.Rejected, "KEY_CONFLICT"), nil
	}
	if err != nil {
		return biz.Outcome{}, err
	}
	return compare(m, hash), nil
}

func mysqlProbe(ctx context.Context, conn *sql.Conn, table string) biz.Outcome {
	const query = `SELECT
        (@@sql_mode REGEXP '(^|,)(STRICT_TRANS_TABLES|STRICT_ALL_TABLES)(,|$)') AND NOT @@read_only
        AND EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE()
            AND table_name=? AND engine='InnoDB')
        AND (SELECT count(*)=6 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=?
            AND ((column_name IN ('target_id','message_id') AND data_type='char' AND character_maximum_length=36)
                OR (column_name='payload_digest' AND data_type='char' AND character_maximum_length=64)
                OR (column_name='signature' AND data_type='varchar' AND character_maximum_length>=128)
                OR (column_name='payload' AND data_type='blob')
                OR (column_name='event_time' AND data_type='datetime' AND datetime_precision=6)))
        AND EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE()
            AND table_name=? AND non_unique=0
            GROUP BY index_name HAVING count(*)=2 AND count(sub_part)=0
                AND GROUP_CONCAT(column_name ORDER BY seq_in_index)='target_id,message_id')`
	var ok bool
	if conn.QueryRowContext(ctx, query, table, table, table).Scan(&ok) != nil || !ok {
		return outcome(biz.Rejected, "MYSQL_SCHEMA")
	}
	return outcome(biz.Confirmed, "MYSQL_VERIFIED")
}
