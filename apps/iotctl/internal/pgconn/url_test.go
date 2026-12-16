package pgconn

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseURL(t *testing.T) {
	t.Parallel()
	const host = "postgresql://iam_app@[::1]:5432/iot_iam"
	const dsn = host + "?sslmode=verify-full&sslrootcert=/ca.crt&sslcert=/client.crt&sslkey=/client.key"
	u, err := ParseURL(dsn, "iot_iam", true)
	require.NoError(t, err)
	assert.Equal(t, "::1", u.Hostname())
	assert.Equal(t, dsn, u.String())
	for _, bad := range []string{
		"postgres://@pg/iot_iam?sslmode=verify-full",
		"postgres://iam_app@pg/iot_%69am?sslmode=verify-full",
		"postgres://iam_app:@pg/iot_iam?sslmode=verify-full", host,
		dsn + "&sslmode=disable", dsn + "&sslrootcert=/other", dsn + "&sslcert=/other", dsn + "&sslkey=/other",
		dsn + "&user=iam_migrator", dsn + "&database=iot_pki", dsn + "&options=-csearch_path=other", dsn + "&invalid=%zz",
	} {
		_, err := ParseURL(bad, "iot_iam", true)
		assert.Error(t, err, bad)
	}
	_, err = ParseURL(host+"?sslmode=disable", "iot_iam", false)
	require.NoError(t, err)
}
