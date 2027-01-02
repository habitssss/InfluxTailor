package main

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"influxtailor/config"
)

type pgCopy struct {
	cfg  *pgx.ConnConfig
	conn *pgx.Conn
}

func (p *pgCopy) configure(d config.Destination) error {
	cfg, err := pgx.ParseConfig(os.Getenv(d.DSNEnv))
	if err != nil {
		return errors.New("invalid PostgreSQL connection configuration; check dsn_env")
	}
	p.cfg = cfg
	return nil
}

func (p *pgCopy) close() {
	if p.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		p.conn.Close(ctx)
	}
}
func (p *pgCopy) copy(ctx context.Context, d config.Destination, data []byte, dry bool) error {
	var rows []fieldRow
	size := 0
	err := fieldRows(data, func(r fieldRow) error {
		size += r.size()
		if size > maxExpanded {
			return errors.New("expanded COPY batch exceeds 32 MiB; reduce batch_size")
		}
		if !dry {
			rows = append(rows, r)
		}
		return nil
	})
	if err != nil || dry {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if p.conn == nil {
		var e error
		p.conn, e = pgx.ConnectConfig(ctx, p.cfg)
		if e != nil {
			return errors.New("PostgreSQL connection failed; verify dsn_env, TLS and permissions")
		}
	}
	fields := []string{"time_ns", "measurement", "tags_json", "field_key", "field_type", "float_value", "int_value", "uint_value", "bool_value", "string_value"}
	n, err := p.conn.CopyFrom(ctx, pgx.Identifier{"public", d.Table}, fields, pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
		r := rows[i]
		var u any
		if r.Uint != nil {
			u = pgtype.Numeric{Int: new(big.Int).SetUint64(*r.Uint), Valid: true}
		}
		return []any{r.Time, r.Measurement, r.Tags, r.Key, r.Type, r.Float, r.Int, u, r.Bool, r.String}, nil
	}))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if db, ok := errors.AsType[*pgconn.PgError](err); ok {
			return fmt.Errorf("COPY failed (SQLSTATE %s)", db.Code)
		}
		return errors.New("COPY failed; check table schema and connection")
	}
	if n != int64(len(rows)) {
		return fmt.Errorf("COPY returned %d of %d field rows", n, len(rows))
	}
	return nil
}
