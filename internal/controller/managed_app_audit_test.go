package controller

import (
	"context"
	"errors"
	"fmt"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagedAppAuditPacesAndPrioritizesHints(t *testing.T) {
	const appCount = 276
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	keys := make([]managedAppKey, appCount)
	for i := range keys {
		keys[i] = managedAppKey{"sandbox", fmt.Sprint(i)}
	}
	queue := newManagedAppQueue()
	urgent := managedAppKey{"sandbox", "deploy"}
	first, resume := make(chan struct{}), make(chan struct{})
	type call struct {
		key   managedAppKey
		audit bool
	}
	calls := make(chan call, appCount+5)
	var pages atomic.Int32
	dbFirst := managedAppKey{"sandbox", "db-first"}
	dbSecond := managedAppKey{"sandbox", "db-second"}
	audit := managedAppAudit{
		list: func(_ context.Context, cursor string) ([]managedAppKey, string, error) {
			pages.Add(1)
			from, _ := strconv.Atoi(cursor)
			to := min(from+managedAppAuditPageSize, len(keys))
			next := ""
			if to < len(keys) {
				next = strconv.Itoa(to)
			}
			return keys[from:to], next, nil
		},
		reconcile: func(ctx context.Context, key managedAppKey, audit bool) error {
			select {
			case calls <- call{key, audit}:
			case <-ctx.Done():
				return ctx.Err()
			}
			if key == keys[0] {
				close(first)
				select {
				case <-resume:
				case <-ctx.Done():
					return ctx.Err()
				}
				return errors.New("one bad application does not stop the cursor")
			}
			return nil
		},
		maintenance: []func(context.Context) ([]managedAppAuditTask, error){
			func(context.Context) ([]managedAppAuditTask, error) {
				return []managedAppAuditTask{
					func(context.Context) error { calls <- call{dbFirst, true}; return nil },
					func(context.Context) error { calls <- call{dbSecond, true}; return nil },
				}, nil
			},
		},
		log: func(string, ...any) {}, spacing: time.Millisecond, interval: time.Hour,
	}
	done := make(chan struct{})
	go func() { defer close(done); audit.run(ctx, queue) }()
	defer func() { cancel(); <-done }()
	select {
	case <-first:
	case <-ctx.Done():
		t.Fatal("first audit item did not start")
	}
	for range 30 {
		queue.add(urgent)
	}
	close(resume)
	want := []call{{dbFirst, true}, {dbSecond, true}, {keys[0], true}, {urgent, false}}
	for _, key := range keys[1:] {
		want = append(want, call{key, true})
	}
	for i, expected := range want {
		select {
		case got := <-calls:
			testkit.Requiref(t, got == expected, "call %d: got %+v, want %+v", i, got, expected)
		case <-ctx.Done():
			t.Fatalf("only received %d calls", i)
		}
	}
	testkit.Equal(t, int(pages.Load()), (len(keys)+managedAppAuditPageSize-1)/managedAppAuditPageSize)
}

func TestManagedAppAuditRestartsExpiredCursorAndStopsAtLeadershipLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	first, live := managedAppKey{"sandbox", "stale"}, managedAppKey{"sandbox", "live"}
	var cursors []string
	reconciling, done := make(chan managedAppKey), make(chan struct{})
	audit := managedAppAudit{
		list: func(_ context.Context, cursor string) ([]managedAppKey, string, error) {
			cursors = append(cursors, cursor)
			switch len(cursors) {
			case 1:
				return []managedAppKey{first}, "expired", nil
			case 2:
				return nil, "", errManagedAppAuditExpired
			default:
				return []managedAppKey{live}, "", nil
			}
		},
		reconcile: func(ctx context.Context, key managedAppKey, _ bool) error {
			select {
			case reconciling <- key:
			case <-ctx.Done():
			}
			<-ctx.Done()
			return ctx.Err()
		},
		log: func(string, ...any) {}, spacing: time.Millisecond, interval: 10 * time.Millisecond,
	}
	go func() { defer close(done); audit.run(ctx, newManagedAppQueue()) }()
	defer func() { cancel(); <-done }()
	select {
	case got := <-reconciling:
		testkit.Requiref(t, got == live, "reconciled expired inventory key: %+v", got)
	case <-ctx.Done():
		t.Fatal("did not recover cursor")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("previous leader did not join the audit")
	}
	testkit.Requiref(t, reflect.DeepEqual(cursors, []string{"", "expired", ""}), "cursor sequence: %v", cursors)
}

func TestManagedAppQueueBoundsAndAllowsRequeueWhileInFlight(t *testing.T) {
	q := newManagedAppQueue()
	key := managedAppKey{"sandbox", "first"}
	q.add(key)
	q.add(key)
	if got, ok := q.pop(); !ok || got != key {
		t.Fatalf("unexpected key: %+v, %v", got, ok)
	}
	if _, ok := q.pop(); ok {
		t.Fatal("duplicate key was not coalesced")
	}
	q.add(key)
	for i := range managedAppQueueLimit * 2 {
		q.add(managedAppKey{"sandbox", fmt.Sprint(i)})
	}
	if got, ok := q.pop(); !ok || got != key || len(q.pending) != managedAppQueueLimit-1 {
		t.Fatalf("in-flight requeue or bound lost: %+v, %v, %d", got, ok, len(q.pending))
	}
}

func TestManagedAppAuditListRequestsBoundedMetadata(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Checkf(t, !(r.Method != http.MethodGet || r.URL.Path != "/apis/fugue.pro/v1alpha1/managedapps" || r.URL.Query().Get("limit") != "64" || r.URL.Query().Get("continue") != "token:1" || r.Header.Get("Accept") != metadataListAccept), "unexpected list request: %s %s %s", r.Method, r.URL, r.Header.Get("Accept"))
		fmt.Fprint(w, `{"metadata":{"continue":"token:2"},"items":[{"metadata":{"namespace":"sandbox","name":"one"}}]}`)
	}))
	defer server.Close()
	c := &kubeClient{baseURL: server.URL, client: server.Client()}
	keys, next, err := c.listManagedAppAuditKeys(context.Background(), "token:1")
	testkit.Requiref(t, !(err != nil || next != "token:2" || !reflect.DeepEqual(keys, []managedAppKey{{"sandbox", "one"}})), "keys=%+v next=%q err=%v", keys, next, err)
}

func TestPostgresHandoffDuringAuditPause(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ticks := make(chan time.Time, 1)
	visited := make(chan struct{}, 1)
	paused := make(chan struct{}, 1)
	done := make(chan struct{})
	var lists atomic.Int32
	audit := managedAppAudit{spacing: time.Millisecond, interval: 30 * time.Minute,
		list: func(context.Context, string) ([]managedAppKey, string, error) { lists.Add(1); return nil, "", nil },
		log:  func(string, ...any) { paused <- struct{}{} }, handoffTick: ticks, handoffs: func(context.Context) error { visited <- struct{}{}; return nil }}
	go func() { defer close(done); audit.run(ctx, newManagedAppQueue()) }()
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal("audit never entered pause")
	}
	ticks <- time.Now()
	select {
	case <-visited:
	case <-ctx.Done():
		t.Fatal("handoff waited for full audit")
	}
	cancel()
	<-done
	if lists.Load() != 1 {
		t.Fatal("handoff scheduled an extra full scan")
	}
}
