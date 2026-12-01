package audit_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"servicefederator/internal/audit"
	"servicefederator/internal/store"
)

func TestAuditReportsMaintenanceDriftWithoutErrors(t *testing.T) {
	ctx := context.Background()
	database, err := store.Open(ctx, filepath.Join(t.TempDir(), "consumer.db"), "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	key := store.ServiceKey{Namespace: "default", Name: "catalog"}
	_, err = database.PutPeer(ctx, store.Cluster{ID: "east", BaseURL: "http://east:8080"})
	if err != nil {
		t.Fatal(err)
	}
	record := store.ExportRecord{ID: "east:catalog:e1", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 1, Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: store.ProtocolHTTP, Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "fixture", InstanceGeneration: 1}}}
	record.Digest, _ = record.CalculateDigest()
	if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: record}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 1); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if _, err := database.StartMaintenance(ctx, key, store.MaintenanceStart{
		EndpointUID: "ep-1", InstanceGeneration: 1, Until: now.Add(time.Hour)}, now); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Healthy() {
		t.Fatalf("audit errors for a valid hold: %+v", report.Findings)
	}
	if len(report.Findings) != 0 {
		t.Fatalf("unexpected findings for a valid hold: %+v", report.Findings)
	}

	// Address reuse leaves the old hold behind; audit must warn but not error.
	next := store.ExportRecord{ID: "east:catalog:e2", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 2, Generation: 2,
		Ports:     []store.PortContract{{Name: "http", Protocol: store.ProtocolHTTP, Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "fixture", InstanceGeneration: 2}}}
	next.Digest, _ = next.CalculateDigest()
	if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: next}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	report, err = audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Healthy() {
		t.Fatalf("address reuse produced an audit error: %+v", report.Findings)
	}
	if len(report.Findings) != 1 || report.Findings[0].Code != "MAINTENANCE_GENERATION_MISMATCH" {
		t.Fatalf("address reuse not reported: %+v", report.Findings)
	}
	// The new incarnation is not held.
	if _, err := database.MaintenanceFor(ctx, key, "ep-1", 2, now); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("new generation inherited the hold: %v", err)
	}

	// An active hold whose instance has left the projection must be reported
	// without scanning a NULL generation as an integer.
	withdraw := store.ExportRecord{ID: "east:catalog:e3", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 3, Generation: 2, Withdrawn: true,
		Ports: []store.PortContract{{Name: "http", Protocol: store.ProtocolHTTP, Port: 80, TargetPort: 18081}}}
	withdraw.Digest, _ = withdraw.CalculateDigest()
	if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 3, Record: withdraw}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 3); err != nil {
		t.Fatal(err)
	}
	report, err = audit.New(database).Run(ctx)
	if err != nil {
		t.Fatalf("audit failed on a hold without projection: %v", err)
	}
	if !report.Healthy() {
		t.Fatalf("unprojected hold produced an audit error: %+v", report.Findings)
	}
	if len(report.Findings) != 1 || report.Findings[0].Code != "MAINTENANCE_NOT_PROJECTED" {
		t.Fatalf("unprojected active hold not reported: %+v", report.Findings)
	}
}
