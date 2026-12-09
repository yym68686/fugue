package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	pc "fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/routeartifact"
	"fugue/internal/schemamigrate"
	"fugue/internal/testkit"
)

// Uses distinct, committed PostgreSQL connections, not a simulated cursor.
// Leaving A's transaction open must not prevent selecting B on another one.
func TestHostedChoicesFenceOnlyOneHostAndCanWithdrawPartialForward(t *testing.T) {
	dsn := os.Getenv("FUGUE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable local PostgreSQL")
	}
	u, e := url.Parse(dsn)
	testkit.Require(t, !(e != nil || u.Hostname() != "127.0.0.1" || !strings.HasPrefix(u.Path, "/fugue_test")), "disposable local PostgreSQL required")
	base, e := sql.Open("pgx", dsn)
	testkit.Require(t, e == nil, e)
	defer base.Close()
	schema := fmt.Sprintf("scoped_choice_%d", time.Now().UnixNano())
	if _, e = base.Exec("CREATE SCHEMA " + schema); e != nil {
		t.Fatal(e)
	}
	defer base.Exec("DROP SCHEMA " + schema + " CASCADE")
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, e := sql.Open("pgx", u.String())
	testkit.Require(t, e == nil, e)
	defer db.Close()
	for _, ddl := range []string{`CREATE TABLE fugue_platform_artifacts (id text,content_hash text,artifact_kind text,scope_key text,status text,updated_at timestamptz)`, schemamigrate.HostedPrepareOffersSQL, schemamigrate.HostedProgramImagesSQL, schemamigrate.HostedSelectionsSQL, schemamigrate.HostedSelectionReceiptsSQL, schemamigrate.HostedMemberDirectorySQL, schemamigrate.HostedExecutorPresenceSQL, schemamigrate.WorkerReporterHeadsSQL, schemamigrate.HostedMembershipRebindSQL, schemamigrate.HostedMemberDirectoryHostIndexSQL} {
		if _, e = db.Exec(ddl); e != nil {
			t.Fatal(e)
		}
	}
	d := func(v string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(v))) }
	now := time.Now().UTC().Truncate(time.Microsecond)
	txcall := func(f func(*sql.Tx) error) error {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		defer tx.Rollback()
		if e = f(tx); e != nil {
			return e
		}
		return tx.Commit()
	}
	init := func(host string) hostedSelectionCommand {
		c := HostedSuccessorClaim{Scope: "host:" + host, Host: host, Project: "project", Owner: d(host + "owner"), Paths: d(host + "paths"), Draft: "draft-" + host, DraftDigest: d(host + "draft"), Prepared: d(host + "stage"), Forward: d(host + "forward"), Business: d(host + "business"), Phase: "prepare", Sequence: 1}
		cmd := hostedSelectionCommand{Claim: c, Program: d(host + "-program"), Authority: d("authority"), BaselinePaths: d("baseline-" + host), ValidUntil: now.Add(time.Hour), Parts: map[string]string{d("edge-member"): d("edge-content"), d("dns-zone-one"): d("zone-one"), d("dns-zone-two"): d("zone-two")}}
		if e := txcall(func(tx *sql.Tx) error {
			if _, e := tx.Exec("INSERT INTO fugue_platform_artifacts VALUES($1,$2,'hosted_path_proposal',$3,'draft',clock_timestamp())", c.Draft, c.DraftDigest, c.Scope); e != nil {
				return e
			}
			var sequence int64
			if e := tx.QueryRow(hostedPrepareOfferCAS, c.Scope, c.Draft, c.DraftDigest, c.Project, c.Owner, c.Paths, c.Prepared, c.Forward, cmd.ValidUntil).Scan(&sequence); e != nil {
				return e
			}
			_, e := tx.Exec(putHostedProgramSQL, c.Scope, sequence, c.Draft, c.DraftDigest, cmd.Program, []byte(host+"-program"), c.Prepared, c.Forward)
			return e
		}); e != nil {
			t.Fatal(e)
		}
		return cmd
	}
	selectPhase := func(c hostedSelectionCommand) (h hostedSelectionHead, err error) {
		err = txcall(func(tx *sql.Tx) error { var e error; h, e = pgSelectHostedPhase(t.Context(), tx, c); return e })
		return
	}
	mustSelect := func(c hostedSelectionCommand) hostedSelectionHead {
		t.Helper()
		h, e := selectPhase(c)
		testkit.Requiref(t, !(e != nil || h.Fence != c.Fence+1 || h.Phase != c.Claim.Phase), "select %s: %v %+v", c.Claim.Phase, e, h)
		return h
	}
	reject := func(c hostedSelectionCommand) {
		t.Helper()
		if _, e := selectPhase(c); !errors.Is(e, ErrConflict) {
			t.Fatal("invalid transition not rejected", c.Claim.Phase, e)
		}
	}
	receipt := func(c hostedSelectionCommand, h hostedSelectionHead, part string, pass bool) hostedPartReceipt {
		t.Helper()
		at := time.Now().UTC().Truncate(time.Microsecond)
		return hostedPartReceipt{Host: c.Claim.Host, Fence: h.Fence, Decision: h.Decision, Part: part, Content: c.Parts[part], Evidence: d(part + h.Decision + at.String() + fmt.Sprint(pass)), Passing: pass, ObservedAt: at, ValidUntil: c.ValidUntil.Add(-time.Second)}
	}
	record := func(r hostedPartReceipt) error {
		return txcall(func(tx *sql.Tx) error { return pgRecordHostedPart(t.Context(), tx, r) })
	}
	mustRecord := func(r hostedPartReceipt) {
		t.Helper()
		if e := record(r); e != nil {
			t.Fatal(e)
		}
	}
	next := func(c hostedSelectionCommand, h hostedSelectionHead, name string) hostedSelectionCommand {
		c.Fence, c.Previous, c.Claim.Phase = h.Fence, h.Decision, name
		return c
	}
	a, b := init("a.example.test"), init("b.example.test")
	status := func(c hostedSelectionCommand, h hostedSelectionHead, count int) {
		t.Helper()
		err := txcall(func(tx *sql.Tx) error {
			s, e := pgHostedSelectionStatus(t.Context(), tx, c.Claim)
			if e != nil {
				return e
			}
			if s.hostedSelectionHead != h || s.Passing != count || s.Required != len(c.Parts) || s.EvidenceUntil.After(time.Now()) != (count == len(c.Parts)) {
				return fmt.Errorf("unexpected scoped status: %+v", s)
			}
			view := hostedRouteEvidence(s, time.Now())
			published := h.Phase != "prepare" && count == len(c.Parts)
			if (view.State == "published") != published || view.ReleaseID != "" || view.HostSelection == nil || view.HostSelection.Decision != h.Decision || view.HostSelection.Passing != count || view.HostSelection.Fence != h.Fence || (view.HostSelection.EvidenceUntil != nil) != (count == len(c.Parts)) {
				return fmt.Errorf("wrong public status for %s: %+v", c.Claim.Host, view)
			}
			if published && hostedRouteEvidence(s, s.EvidenceUntil).State != "pending" {
				return fmt.Errorf("expired receipts still published for %s", c.Claim.Host)
			}
			return nil
		})
		mustNoErr(t, err)
	}
	held, e := db.BeginTx(t.Context(), nil)
	testkit.Require(t, e == nil, e)
	defer held.Rollback()
	ah, e := pgSelectHostedPhase(t.Context(), held, a)
	testkit.Require(t, e == nil, e)
	bh := mustSelect(b)
	if e = held.Commit(); e != nil {
		t.Fatal(e)
	}
	if same := mustSelect(a); same != ah {
		t.Fatal("retry moved selection")
	}
	af, bf := next(a, ah, "forward"), next(b, bh, "forward")
	af.Parts, bf.Parts = maps.Clone(a.Parts), maps.Clone(b.Parts)
	af.Parts[d("edge-member")], bf.Parts[d("edge-member")] = d("four path input"), d("independent peer release")
	reject(af)
	for key := range b.Parts {
		mustRecord(receipt(b, bh, key, true))
	}
	bh = mustSelect(bf)
	for key := range bf.Parts {
		mustRecord(receipt(bf, bh, key, true))
	}
	status(bf, bh, 3)
	cross := receipt(a, ah, d("dns-zone-one"), true)
	cross.Host = b.Claim.Host
	if e := record(cross); !errors.Is(e, ErrConflict) {
		t.Fatal("foreign host proof counted", e)
	}
	edge := receipt(a, ah, d("edge-member"), true)
	mustRecord(edge)
	mustRecord(edge)
	renewed := edge
	renewed.ObservedAt = time.Now().UTC()
	if e := record(renewed); !errors.Is(e, ErrConflict) {
		t.Fatal("renewed identical evidence", e)
	}
	mustRecord(receipt(a, ah, d("dns-zone-one"), true))
	status(a, ah, 2)
	reject(af)
	mustRecord(receipt(a, ah, d("dns-zone-two"), true))
	negative := receipt(a, ah, d("dns-zone-one"), false)
	mustRecord(negative)
	// The last zone refuses an out-of-order observation. The successful
	// first zone write in the same receiver transaction must disappear.
	rejected := negative
	rejected.ObservedAt = rejected.ObservedAt.Add(-time.Microsecond)
	rejected.Passing = true
	if e := txcall(func(tx *sql.Tx) error {
		if e := pgLockPromotionScope(t.Context(), tx, "hosted-selection:"+a.Claim.Host, true); e != nil {
			return e
		}
		if e := pgRecordHostedPartLocked(t.Context(), tx, receipt(a, ah, d("dns-zone-two"), false)); e != nil {
			return e
		}
		return pgRecordHostedPartLocked(t.Context(), tx, rejected)
	}); !errors.Is(e, ErrConflict) {
		t.Fatal("late batch did not roll back", e)
	}
	status(a, ah, 2)
	reject(af)
	mustRecord(receipt(a, ah, d("dns-zone-one"), true))
	status(a, ah, 3)
	dropZone := af
	dropZone.Parts = maps.Clone(af.Parts)
	delete(dropZone.Parts, d("dns-zone-two"))
	reject(dropZone)
	ah = mustSelect(af)
	if e := record(edge); !errors.Is(e, ErrConflict) {
		t.Fatal("old global/host receipt credited to new choice", e)
	}
	mustRecord(receipt(af, ah, d("edge-member"), true)) // DNS has not applied forward.
	status(af, ah, 1)
	// A mixed-version newer writer supersedes the staged image. Withdrawing
	// the chosen older image must neither select the new draft nor write B.
	if _, e := db.Exec("UPDATE fugue_hosted_path_prepare_offers SET sequence=sequence+1 WHERE scope_key=$1", a.Claim.Scope); e != nil {
		t.Fatal(e)
	}
	if _, e := db.Exec("UPDATE fugue_hosted_program_images SET sequence=sequence+1,program_digest=$2,body=$3 WHERE scope_key=$1", a.Claim.Scope, d("new image"), []byte("new image")); e != nil {
		t.Fatal(e)
	}
	aw := next(a, ah, "withdraw")
	aw.Claim.Business = d("restored project intent")
	wrongImage := aw
	wrongImage.Parts = af.Parts
	reject(wrongImage)
	awh := mustSelect(aw)
	status(aw, awh, 0)
	for key := range aw.Parts {
		mustRecord(receipt(aw, awh, key, true))
	}
	status(aw, awh, 3)
	status(bf, bh, 3)
	testkit.Require(t, !(awh.Fence != 3 || awh.Decision == ah.Decision), "withdraw lacked own fence")
	var skipped, prior, priorEdge, nowEdge string
	if e := db.QueryRow("SELECT skipped_forward_from,previous_decision,previous_members->>$2,members->>$2 FROM fugue_hosted_selections WHERE hostname=$1", a.Claim.Host, d("edge-member")).Scan(&skipped, &prior, &priorEdge, &nowEdge); e != nil || skipped != af.Previous || prior != ah.Decision || priorEdge != af.Parts[d("edge-member")] || nowEdge != a.Parts[d("edge-member")] {
		t.Fatal("did not retain both authorized withdrawal sources", e)
	}
	old := next(a, ah, "withdraw")
	old.Claim.Business = d("stale intent")
	reject(old)
	var program, phase string
	var fence int64
	if e := db.QueryRow("SELECT convert_from(program,'UTF8'),phase,fence FROM fugue_hosted_selections WHERE hostname=$1", a.Claim.Host).Scan(&program, &phase, &fence); e != nil || program != "a.example.test-program" || phase != "withdraw" || fence != 3 {
		t.Fatal("did not retain selected image", e, phase, fence)
	}
	if e := db.QueryRow("SELECT convert_from(program,'UTF8'),phase,fence FROM fugue_hosted_selections WHERE hostname=$1", b.Claim.Host).Scan(&program, &phase, &fence); e != nil || program != "b.example.test-program" || phase != "forward" || fence != bh.Fence {
		t.Fatal("B rolled back with A", e, phase, fence)
	}
	a1 := model.PlatformConsumerAssignment{ArtifactKind: "route", ExpectedConsumerSetID: "set", ArtifactID: "child"}
	directory, _ := json.Marshal([]hostedMemberDirectoryEntry{{"member", a1.ArtifactKind, a1.ExpectedConsumerSetID, a1.ArtifactID}})
	list := func(host string) {
		t.Helper()
		if _, e := db.Exec(hostedDirectoryInsertSQL, host, string(directory)); e != nil {
			t.Fatal(e)
		}
	}
	list(a.Claim.Host)
	list(b.Claim.Host)
	for i := 0; i < 31; i++ {
		c := init(fmt.Sprintf("p%02d.example.test", i))
		mustSelect(c)
		list(c.Claim.Host)
	}
	first, e := pgHostedHintPage(t.Context(), db, "member", a1, "")
	testkit.Require(t, !(e != nil || len(first.Selections) != 32 || first.Next != "p29.example.test" || first.Selections[0].Decision != awh.Decision || first.Selections[1].Decision != bh.Decision), "wrong recipient page or stale hint", e, first.Next)
	tail, e := pgHostedHintPage(t.Context(), db, "member", a1, first.Next)
	testkit.Require(t, !(e != nil || tail.Next != "" || len(tail.Selections) != 1 || tail.Selections[0].Host != "p30.example.test"), "keyset lost terminal host", e)
	for _, key := range []struct{ member, kind, set, child string }{{"other", "route", "set", "child"}, {"member", "tls", "set", "child"}, {"member", "route", "new-set", "child"}, {"member", "route", "set", "new-child"}} {
		q, e := pgHostedHintPage(t.Context(), db, key.member, model.PlatformConsumerAssignment{ArtifactKind: key.kind, ExpectedConsumerSetID: key.set, ArtifactID: key.child}, "")
		testkit.Require(t, !(e != nil || len(q.Selections) != 0), "foreign membership disclosed", e)
	}
	if _, err := db.Exec(`CREATE TABLE fugue_meta (key text PRIMARY KEY,value text NOT NULL,updated_at timestamptz NOT NULL DEFAULT clock_timestamp())`); err != nil {
		t.Fatal(err)
	}
	t.Run("real producer admission with legacy and enrolled members", func(t *testing.T) { qualifyHostedProducerAdmission(t, db) })
	t.Run("rebind changes only one host and its receipts and withdraws exactly", func(t *testing.T) {
		c := init("carry.example.test")
		h := mustSelect(c)
		for key := range c.Parts {
			mustRecord(receipt(c, h, key, true))
		}
		f := next(c, h, "forward")
		f.Parts = maps.Clone(c.Parts)
		f.Parts[d("edge-member")] = d("four paths")
		fh := mustSelect(f)
		oldDir := []hostedMemberDirectoryEntry{{"edge", "route", "old-r", "routes"}, {"dns", "dns", "old-d", "zones"}}
		newDir := []hostedMemberDirectoryEntry{{"edge", "route", "new-r", "newroutes"}, {"dns", "dns", "new-d", "newzones"}}
		dir, _ := json.Marshal(oldDir)
		if _, e := db.Exec(hostedDirectoryInsertSQL, c.Claim.Host, string(dir)); e != nil {
			t.Fatal(e)
		}
		n := next(f, fh, "forward")
		n.Claim.Sequence++
		n.Claim.Draft += ":new"
		n.Claim.DraftDigest = d(n.Claim.Draft)
		n.Program = d("second program")
		n.Authority = d("new authority")
		n.Parts = map[string]string{}
		if e := txcall(func(tx *sql.Tx) error {
			k := n.Claim
			if _, e := tx.Exec("INSERT INTO fugue_platform_artifacts VALUES($1,$2,'hosted_path_proposal',$3,'draft',clock_timestamp())", k.Draft, k.DraftDigest, k.Scope); e != nil {
				return e
			}
			var seq int64
			if e := tx.QueryRow(hostedPrepareOfferCAS, k.Scope, k.Draft, k.DraftDigest, k.Project, k.Owner, k.Paths, k.Prepared, k.Forward, n.ValidUntil).Scan(&seq); e != nil {
				return e
			}
			_, e := tx.Exec(putHostedProgramSQL, k.Scope, seq, k.Draft, k.DraftDigest, n.Program, []byte("second program"), k.Prepared, k.Forward)
			return e
		}); e != nil {
			t.Fatal(e)
		}
		w := hostedRebindWrite{OldDraft: c.Claim.Draft, OldProgram: c.Program, OldAuthority: c.Authority, OldDirectory: oldDir, Directory: newDir}
		v := routeartifact.HostedDelivery{Schema: "fugue.hosted-recipient-input/v1", Host: c.Claim.Host, Member: "edge", MembershipSet: "new-r", MembershipRevision: 1, MembershipRelease: "newrelease", MembershipFence: 7, Phase: "forward"}
		part := routeartifact.HostedDeliveryPart{Recipient: routeartifact.HostedRecipient{Kind: "route", Node: "node", Group: "group"}, ContentDigest: f.Parts[d("edge-member")]}
		v.Parts = []routeartifact.HostedDeliveryPart{part}
		memberKey, e := v.PartKey(part)
		testkit.Require(t, e == nil, e)
		prepared := map[string]string{}
		for key, value := range f.Parts {
			k := d("new-key-" + key)
			if key == d("edge-member") {
				k = memberKey
			}
			n.Parts[k] = value
			prepared[k] = c.Parts[key]
			w.Slots = append(w.Slots, hostedRebindSlot{key, k, value, c.Parts[key], d("packet-" + key)})
		}
		w.Next = n
		move := func(w hostedRebindWrite) (h hostedSelectionHead, e error) {
			e = txcall(func(tx *sql.Tx) error { h, e = pgRebindHostedPhase(t.Context(), tx, w); return e })
			return
		}
		// The producer may not race past a checkpoint that one member never saw.
		if _, e := move(w); !errors.Is(e, ErrConflict) {
			t.Fatal("missing predecessor receipt", e)
		}
		for key := range f.Parts {
			mustRecord(receipt(f, fh, key, true))
		}
		bad := w
		bad.OldDirectory = append([]hostedMemberDirectoryEntry(nil), oldDir...)
		bad.OldDirectory[0].Set = "unknown-old-set"
		if _, e := move(bad); !errors.Is(e, ErrConflict) {
			t.Fatal("incorrect old membership", e)
		}
		status(f, fh, 3)
		status(bf, bh, 3)
		h2, e := move(w)
		testkit.Require(t, e == nil, e)
		status(n, h2, 0)
		status(bf, bh, 3)
		if _, e = move(w); !errors.Is(e, ErrConflict) {
			t.Fatal("stale rebind", e)
		}
		var journal hostedRebindJournal
		if e := txcall(func(tx *sql.Tx) error {
			var e error
			journal, e = pgHostedRebindJournal(t.Context(), tx, c.Claim.Host, true)
			return e
		}); e != nil {
			t.Fatal(e)
		}
		p := routeartifact.HostedSelectedPacket{Fence: h2.Fence, Decision: h2.Decision, Previous: fh.Decision, MemberBaseline: d("base"), Delivery: v}
		p, e = hostedWirePredecessor(p, n.Parts, prepared, journal)
		testkit.Require(t, !(e != nil || p.MembershipRebind == nil || p.MembershipRebind.Predecessor != d("packet-"+d("edge-member")) || p.PriorParts[memberKey] != part.ContentDigest), "did not encode exact forward predecessor", e)
		if e := record(receipt(f, fh, d("edge-member"), true)); !errors.Is(e, ErrConflict) {
			t.Fatal("old evidence accepted", e)
		}
		wc := next(n, h2, "withdraw")
		wc.Parts = prepared
		wc.Claim.Business = d("restore business")
		wh := mustSelect(wc)
		status(wc, wh, 0)
		status(bf, bh, 3)
		p.Delivery.Phase = "withdraw"
		p.Delivery.Parts[0].ContentDigest = prepared[memberKey]
		wpacket := routeartifact.HostedSelectedPacket{Fence: wh.Fence, Decision: wh.Decision, Previous: h2.Decision, MemberBaseline: p.MemberBaseline, SkippedForwardFrom: fh.Decision, Delivery: p.Delivery}
		wpacket, e = hostedWirePredecessor(wpacket, prepared, n.Parts, journal)
		testkit.Require(t, !(e != nil || !wpacket.ExactWithdrawal || wpacket.SkippedForwardFrom != "" || wpacket.MembershipRebind != nil || wpacket.PriorParts[memberKey] != part.ContentDigest), "withdraw may skip across membership", e)
		for key := range wc.Parts {
			mustRecord(receipt(wc, wh, key, true))
		}
		status(wc, wh, 3)
		status(bf, bh, 3)
	})
	t.Run("current physical holds", func(t *testing.T) {
		exec := func(q string, args ...any) {
			t.Helper()
			if _, e := db.Exec(q, args...); e != nil {
				t.Fatal(e)
			}
		}
		exec("CREATE TABLE fugue_edge_nodes (id text PRIMARY KEY, edge_group_id text,public_ipv4 text,public_ipv6 text)")
		exec("CREATE TABLE fugue_platform_consumer_retirements (consumer_id text,artifact_kind text,scope_key text)")
		ip4 := pc.HostedAddressHold{EdgeID: "edge-a", EdgeGroupID: "edge-group-a", Address: "192.0.2.1"}
		ip6 := ip4
		ip6.Address = "2001:db8::1"
		exec("INSERT INTO fugue_edge_nodes VALUES ($1,$2,$3,$4)", ip4.EdgeID, ip4.EdgeGroupID, ip4.Address, ip6.Address)
		p := pc.HostedScopeProposal{Physical: []pc.HostedAddressHold{ip4, ip6}, Eligible: []pc.HostedAddressHold{ip6}}
		h := platformproducer.OfflineEdge{EdgeID: ip4.EdgeID, EdgeGroupID: ip4.EdgeGroupID, PublicIPv4: ip4.Address, Reason: "maintenance", Recovery: &platformproducer.OfflineEdgeRecoveryPolicy{Hostname: "recovery.example.test", Path: "/", ProbeIntervalSeconds: 300, ProbeTimeoutSeconds: 5, SuccessThreshold: 3, FailureThreshold: 1, FreshnessSeconds: 1800}}
		other := h
		other.EdgeID = "unrelated"
		other.PublicIPv4 = "192.0.2.2"
		check := func(allow bool) {
			t.Helper()
			e := txcall(func(tx *sql.Tx) error {
				return pgCheckHostedPhysical(t.Context(), tx, p, []platformproducer.OfflineEdge{h, other}, now)
			})
			testkit.Requiref(t, !(allow && e != nil || !allow && !errors.Is(e, ErrConflict)), "unexpected physical decision allowed=%v error=%v", allow, e)
		}
		check(true)
		o := platformproducer.OfflineRecoveryObservation{EdgeID: h.EdgeID, DeclarationDigest: platformproducer.OfflineRecoveryDigest(h), LastSuccess: now, LastAttempt: now, ProofValidUntil: now.Add(time.Hour), Successes: 3, Admitted: true}
		body, _ := json.Marshal(o)
		exec("INSERT INTO fugue_meta(key,value) VALUES($1,$2)", observationCheckpointKey(platformproducer.OfflineRecoveryKey(h)), string(body))
		check(false) // ready now; a program assuming this endpoint is held is obsolete
		p.Eligible = p.Physical
		check(true)
		exec("INSERT INTO fugue_platform_consumer_retirements VALUES($1,$2,'global')", model.PlatformConsumerComponentEdgeWorker+":"+ip4.EdgeID, model.PlatformArtifactKindCaddyRouteConfig)
		check(false)
		p.Eligible = []pc.HostedAddressHold{ip6}
		check(true)
		exec("UPDATE fugue_edge_nodes SET public_ipv6='2001:db8::2'")
		check(false)
	})
}
