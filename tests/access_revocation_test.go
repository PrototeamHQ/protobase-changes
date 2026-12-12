//go:build integration

package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/relay"
)

// TestRelayRevokedAccess ends every registration granted under an access
// once the app revokes it, a person's and a visitor's alike, and keeps the
// others.
func TestRelayRevokedAccess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, table, _, conn := relayApp(t, ctx, 100)
	access := "rules-" + table
	conn.send(ctx, registerMsg("person", table, map[string]any{"snapshot": snapshot(t, ctx, db), "access": access}))
	conn.send(ctx, registerMsg("visitor", table, map[string]any{"snapshot": snapshot(t, ctx, db),
		"sid": "", "anonymous": true, "access": access}))
	conn.send(ctx, registerMsg("other", table, map[string]any{"snapshot": snapshot(t, ctx, db), "access": access + "-next"}))
	exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'before')", table))
	expectBodies(t, conn.receive(ctx), "other:before", "person:before", "visitor:before")
	exec(t, ctx, db, revocation(t, db, relay.AccessPrefix+access))
	expectNotice(t, conn.receive(ctx), "revoked", "person")
	expectNotice(t, conn.receive(ctx), "revoked", "visitor")
	exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (2, 'after')", table))
	expectBodies(t, conn.receive(ctx), "other:after")
	conn.save("revoked-access")
}

// TestRelayAccessRevokedBeforeTheStreamStarted revokes an access before the
// app's stream starts, so the WAL it reads holds no revocation: the stream
// reads it from the revocations table, and a register granted under it ends
// at once.
func TestRelayAccessRevokedBeforeTheStreamStarted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	before := connect(t, ctx, databaseURL(t))
	migrateApp(t, ctx, before)
	access := fmt.Sprintf("rules-%d", time.Now().UnixNano())
	exec(t, ctx, before, revocation(t, before, relay.AccessPrefix+access))

	db, table, _, conn := relayApp(t, ctx, 100)
	conn.send(ctx, registerMsg("visitor", table, map[string]any{"snapshot": snapshot(t, ctx, db),
		"sid": "", "anonymous": true, "access": access}))
	expectNotice(t, conn.receive(ctx), "revoked", "visitor")
	conn.send(ctx, registerMsg("fresh", table, map[string]any{"snapshot": snapshot(t, ctx, db),
		"sid": "", "anonymous": true, "access": access + "-next"}))
	exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'fresh')", table))
	expectBodies(t, conn.receive(ctx), "fresh:fresh")
}
