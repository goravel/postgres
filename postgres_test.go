package postgres

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/goravel/postgres/contracts"
)

func TestDsnEscapesCredentials(t *testing.T) {
	for _, password := range []string{"secret", "a@b#c", "pa#ss", "p/a?s:s", "100%", "with space", ""} {
		t.Run(password, func(t *testing.T) {
			config, err := pgx.ParseConfig(dsn(contracts.FullConfig{
				Config:   contracts.Config{Host: "127.0.0.1", Port: 5432, Database: "forge", Username: "us@r", Password: password, Schema: "public"},
				Sslmode:  "disable",
				Timezone: "UTC",
			}))
			require.NoError(t, err)

			assert.Equal(t, "127.0.0.1", config.Host)
			assert.Equal(t, "us@r", config.User)
			assert.Equal(t, password, config.Password)
			assert.Equal(t, "forge", config.Database)
		})
	}
}
