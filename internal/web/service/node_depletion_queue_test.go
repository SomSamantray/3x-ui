package service

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mhsanaei/3x-ui/v3/internal/database"
	"github.com/mhsanaei/3x-ui/v3/internal/database/model"
	"github.com/mhsanaei/3x-ui/v3/internal/util/wirecodec"

	"gorm.io/gorm"
)

func TestRemoteDepletionRetainsUnacknowledgedCutoff(t *testing.T) {
	for _, scenario := range []string{"pre-admission", "lost acknowledgement", "renewal", "recreated email", "metadata edit", "token rotation", "rebound node", "legacy"} {
		t.Run(scenario, func(t *testing.T) {
			setupConflictDB(t)
			useTestRuntimeManager(t)
			db := database.GetDB()
			const email = "depleted@example.test"
			var requests, cutoffs atomic.Int32
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if scenario != "legacy" {
					w.Header().Set(wirecodec.CapsHeader, wirecodec.CapDepletionCutoff)
				}
				if r.URL.Path == "/panel/api/inbounds/catalog" {
					fmt.Fprint(w, `{"success":true,"obj":[]}`)
					return
				}
				hit := requests.Add(1)
				if scenario == "legacy" {
					if r.URL.Path != "/panel/api/server/restartXrayService" {
						t.Errorf("legacy cutoff used %s", r.URL.Path)
					}
					http.Error(w, "legacy reply lost", http.StatusServiceUnavailable)
					return
				}
				if r.URL.Path != "/panel/api/server/dropDepletedSessions" {
					t.Errorf("cutoff used %s", r.URL.Path)
				}
				var body struct {
					Guid   string
					Emails []string
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil ||
					body.Guid != "original" || len(body.Emails) != 1 || body.Emails[0] != email {
					t.Errorf("unexpected cutoff: %+v, %v", body, err)
				}
				if hit == 1 && scenario != "lost acknowledgement" {
					http.Error(w, "request did not reach receiver", http.StatusServiceUnavailable)
					return
				}
				cutoffs.CompareAndSwap(0, 1)
				if hit == 1 {
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					_ = conn.Close()
					return
				}
				fmt.Fprint(w, `{"success":true}`)
			}))
			t.Cleanup(receiver.Close)
			port := receiver.Listener.Addr().(*net.TCPAddr).Port
			node := model.Node{Name: "depletion-peer", Scheme: "http", Address: "127.0.0.1", Port: port,
				Enable: true, AllowPrivateAddress: true, Guid: "original", ApiToken: "test"}
			if err := db.Create(&node).Error; err != nil {
				t.Fatal(err)
			}
			client := model.Client{Email: email, ID: "00000000-0000-4000-8000-000000000011"}
			inbound := nodeInbound(t, node.Id, freeLoopbackPort(t), []model.Client{client})
			if err := db.Transaction(func(tx *gorm.DB) error {
				return queueRemoteDepletion(tx, map[int][]string{node.Id: {email}})
			}); err != nil {
				t.Fatal(err)
			}

			deliver := func() error {
				return deliverRemoteDepletion(t.Context(), db, node.Id, time.Now().Add(time.Second).UnixMilli())
			}
			assertPending := func(want int64) {
				t.Helper()
				var count int64
				if err := db.Model(&model.NodePendingDepletion{}).Count(&count).Error; err != nil || count != want {
					t.Fatalf("pending=%d want=%d: %v", count, want, err)
				}
			}
			if err := deliver(); err == nil {
				t.Fatal("first delivery acknowledged an injected failure")
			}
			assertPending(1)
			switch scenario {
			case "renewal":
				if err := db.Model(&model.ClientRecord{}).Where("email = ?", email).Update("enable", true).Error; err != nil {
					t.Fatal(err)
				}
			case "recreated email":
				if err := db.Where("email = ?", email).Delete(&model.ClientRecord{}).Error; err != nil {
					t.Fatal(err)
				}
				if err := (&ClientService{}).SyncInbound(nil, inbound.Id, []model.Client{client}); err != nil {
					t.Fatal(err)
				}
			case "metadata edit":
				if err := db.Model(&model.ClientRecord{}).Where("email = ?", email).Update("comment", "edited while disabled").Error; err != nil {
					t.Fatal(err)
				}
			case "token rotation":
				if err := db.Model(&node).Update("api_token", "rotated").Error; err != nil {
					t.Fatal(err)
				}
			case "rebound node":
				if err := db.Model(&node).Update("guid", "replacement").Error; err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "legacy" {
				// The outcome is ambiguous, so the cutoff is held and never replayed.
				if err := deliver(); err == nil {
					t.Fatal("held legacy cutoff reported success")
				}
				assertPending(1)
				if requests.Load() != 1 {
					t.Fatalf("legacy restart replayed: requests=%d", requests.Load())
				}
				return
			}
			if err := deliver(); err != nil {
				t.Fatal(err)
			}
			assertPending(0)
			switch scenario {
			case "pre-admission", "lost acknowledgement", "metadata edit", "token rotation":
				if requests.Load() != 2 || cutoffs.Load() != 1 {
					t.Fatalf("requests=%d cutoffs=%d", requests.Load(), cutoffs.Load())
				}
			default:
				if requests.Load() != 1 || cutoffs.Load() != 0 {
					t.Fatalf("stale or legacy cutoff replayed: requests=%d cutoffs=%d", requests.Load(), cutoffs.Load())
				}
			}
		})
	}
}

func TestLegacyDepletionRetriesOnlyWhenNeverDispatched(t *testing.T) {
	for _, scenario := range []string{"refused", "accepted"} {
		t.Run(scenario, func(t *testing.T) {
			setupConflictDB(t)
			useTestRuntimeManager(t)
			db := database.GetDB()
			const email = "legacy@example.test"
			var requests atomic.Int32
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/panel/api/inbounds/catalog" {
					fmt.Fprint(w, `{"success":true,"obj":[]}`)
					return
				}
				requests.Add(1)
				fmt.Fprint(w, `{"success":true}`)
			}))
			port := receiver.Listener.Addr().(*net.TCPAddr).Port
			if scenario == "refused" {
				receiver.Close()
			} else {
				t.Cleanup(receiver.Close)
			}
			node := model.Node{Name: "legacy-peer", Scheme: "http", Address: "127.0.0.1", Port: port,
				Enable: true, AllowPrivateAddress: true, Guid: "original", ApiToken: "test"}
			if err := db.Create(&node).Error; err != nil {
				t.Fatal(err)
			}
			client := model.Client{Email: email, ID: "00000000-0000-4000-8000-000000000012"}
			nodeInbound(t, node.Id, freeLoopbackPort(t), []model.Client{client})
			if err := db.Transaction(func(tx *gorm.DB) error {
				return queueRemoteDepletion(tx, map[int][]string{node.Id: {email}})
			}); err != nil {
				t.Fatal(err)
			}
			due := time.Now().Add(time.Second).UnixMilli()
			pending := func() (n int64) {
				db.Model(&model.NodePendingDepletion{}).Count(&n)
				return n
			}
			held := func() (n int64) {
				db.Model(&model.NodePendingDepletion{}).Where("legacy_dispatched_at <> 0").Count(&n)
				return n
			}
			err := deliverRemoteDepletion(t.Context(), db, node.Id, due)
			if scenario == "refused" {
				// Capability probing fails before any restart is sent.
				if err == nil || pending() != 1 || held() != 0 {
					t.Fatalf("refused: err=%v pending=%d held=%d", err, pending(), held())
				}
				return
			}
			if err != nil || pending() != 0 || requests.Load() != 1 {
				t.Fatalf("accepted: err=%v pending=%d requests=%d", err, pending(), requests.Load())
			}
		})
	}
}
