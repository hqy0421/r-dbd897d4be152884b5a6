package store_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"servicefederator/internal/store"
)

const maintenancePort = 18081

func seedProjectionHost(t *testing.T, consumer *store.Store, source, serviceUID, name, endpointUID, host string, endpointGeneration int64, port int) store.ServiceKey {
	t.Helper()
	ctx := context.Background()
	if _, err := consumer.PutPeer(ctx, store.Cluster{ID: source, BaseURL: "http://" + source + ":8080", Priority: 100}); err != nil {
		t.Fatalf("put peer %s: %v", source, err)
	}
	record := store.ExportRecord{ID: source + ":" + serviceUID + ":1", SourceCluster: source, ServiceUID: serviceUID,
		Namespace: "default", Name: name, Epoch: 1, Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: store.ProtocolHTTP, Port: 80, TargetPort: port}},
		Endpoints: []store.Endpoint{{UID: endpointUID, ServiceUID: serviceUID, Host: host, InstanceGeneration: endpointGeneration}}}
	record.Digest, _ = record.CalculateDigest()
	if _, err := consumer.Receive(ctx, source, []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: record}}); err != nil {
		t.Fatalf("receive: %v", err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, source, 1); err != nil {
		t.Fatalf("apply: %v", err)
	}
	return store.ServiceKey{Namespace: "default", Name: name}
}

func saveHealthyProbe(t *testing.T, consumer *store.Store, source, serviceUID, endpointUID string, endpointGeneration int64, leaseUntil time.Time) {
	t.Helper()
	now := time.Now().UTC()
	if err := consumer.SaveProbe(context.Background(), store.ProbeResult{
		Key: store.ProbeKey{SourceCluster: source, ServiceUID: serviceUID, ExportEpoch: 1, EndpointUID: endpointUID,
			InstanceGeneration: endpointGeneration, PortName: "http"},
		Healthy: true, CheckedAt: now, LeaseUntil: leaseUntil,
	}); err != nil {
		t.Fatalf("save probe: %v", err)
	}
}

func TestMaintenanceDetachesOneInstanceAndIsBoundToGeneration(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	saveHealthyProbe(t, consumer, "east", "catalog-east", "ep-1", 1, time.Now().Add(time.Minute))

	now := time.Now().UTC()
	hold, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: now.Add(time.Minute), Reason: "rolling restart"},
		now)
	if err != nil {
		t.Fatal(err)
	}
	if !hold.Active || hold.Phase != store.MaintenanceActive {
		t.Fatalf("hold not active: %+v", hold)
	}
	imported, err := consumer.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 {
		t.Fatalf("detach must keep the instance projected: %+v", imported.Endpoints)
	}
	endpoint := imported.Endpoints[0]
	if endpoint.Usable {
		t.Fatal("held instance was usable despite healthy probe")
	}
	if endpoint.Maintenance == nil || !endpoint.Maintenance.Active {
		t.Fatalf("import does not expose the hold: %+v", endpoint)
	}

	// Address reuse: the same endpoint UID arrives with a new instance
	// generation and the same host. It must not inherit the hold.
	record := store.ExportRecord{ID: "east:catalog-east:2", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 2, Generation: 2,
		Ports:     []store.PortContract{{Name: "http", Protocol: store.ProtocolHTTP, Port: 80, TargetPort: maintenancePort}},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "fixture", InstanceGeneration: 2}}}
	record.Digest, _ = record.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: record}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	imported, err = consumer.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	replacement := imported.Endpoints[0]
	if replacement.InstanceGeneration != 2 {
		t.Fatalf("expected replacement instance generation: %+v", replacement)
	}
	if replacement.Maintenance != nil {
		t.Fatalf("new instance inherited the old hold: %+v", replacement.Maintenance)
	}
}

func TestMaintenanceProbeCannotRestoreEarly(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	now := time.Now().UTC()
	if _, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: now.Add(time.Minute)}, now); err != nil {
		t.Fatal(err)
	}
	// Continuous healthy probing during the window must not lift the hold.
	saveHealthyProbe(t, consumer, "east", "catalog-east", "ep-1", 1, now.Add(2*time.Minute))
	imported, err := consumer.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if imported.Endpoints[0].Usable {
		t.Fatal("healthy probe restored a held instance before the window ended")
	}
	if imported.Endpoints[0].Health == nil || !imported.Endpoints[0].Health.Healthy {
		t.Fatal("held instance must still be probed and expose its health")
	}
}

func TestMaintenanceExpiryRequiresProjectionAndLiveHealth(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	// Start the window in the past and end it just before this read, so the
	// import read observes an expired hold without sleeping.
	now := time.Now().UTC()
	started := now.Add(-2 * time.Minute)
	until := now.Add(-time.Minute)
	if _, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: until}, started); err != nil {
		t.Fatal(err)
	}

	// No probe: expiry alone must not make the instance usable.
	maintenance, err := consumer.MaintenanceFor(ctx, key, "ep-1", 1, now)
	if err != nil {
		t.Fatal(err)
	}
	if maintenance.Active || maintenance.Phase != store.MaintenanceExpired {
		t.Fatalf("hold should be expired by the later clock: %+v", maintenance)
	}
	imported, err := consumer.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if imported.Endpoints[0].Usable {
		t.Fatal("expired hold without a live healthy lease was made usable")
	}

	// A healthy probe with a live lease after expiry makes it usable.
	saveHealthyProbe(t, consumer, "east", "catalog-east", "ep-1", 1, time.Now().Add(time.Minute))
	imported, err = consumer.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if !imported.Endpoints[0].Usable {
		t.Fatal("projected and healthy instance was not restored after expiry")
	}
}

func TestMaintenanceExpiryWithoutProjectionDoesNotRestore(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	now := time.Now().UTC()
	if _, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: now.Add(time.Minute)}, now); err != nil {
		t.Fatal(err)
	}
	withdraw := store.ExportRecord{ID: "east:catalog-east:2", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 2, Generation: 1, Withdrawn: true,
		Ports: []store.PortContract{{Name: "http", Protocol: store.ProtocolHTTP, Port: 80, TargetPort: maintenancePort}}}
	withdraw.Digest, _ = withdraw.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: withdraw}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Import(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("withdrawn instance stayed projected: %v", err)
	}
	maintenance, err := consumer.MaintenanceFor(ctx, key, "ep-1", 1, now.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if maintenance.Active {
		t.Fatal("hold unexpectedly active")
	}
}

func TestMaintenanceSurvivesRestartAndCannotShorten(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "consumer.db")
	consumer, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	now := time.Now().UTC()
	until := now.Add(2 * time.Hour)
	if _, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: until}, now); err != nil {
		t.Fatal(err)
	}
	consumer.Close()

	reopened, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	maintenance, err := reopened.MaintenanceFor(ctx, key, "ep-1", 1, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if !maintenance.Active || !maintenance.Until.Equal(until) {
		t.Fatalf("restart ended or shortened maintenance: %+v", maintenance)
	}

	// A second request may extend but never shorten the deadline.
	if _, err := reopened.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: until.Add(-time.Hour)}, time.Now().UTC()); !errors.Is(err, store.ErrMaintenanceActive) {
		t.Fatalf("shortening an active hold was accepted: %v", err)
	}
	if _, err := reopened.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: until.Add(time.Hour)}, time.Now().UTC()); err != nil {
		t.Fatalf("extending hold failed: %v", err)
	}
}

func TestMaintenanceRevokeRestoresOnlyWhenProjectedAndHealthy(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	now := time.Now().UTC()
	if _, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: now.Add(time.Hour)}, now); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.RevokeMaintenance(ctx, key, "ep-1", 1, now); err != nil {
		t.Fatal(err)
	}
	imported, err := consumer.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if imported.Endpoints[0].Usable {
		t.Fatal("revoked instance without a healthy lease became usable")
	}
	if imported.Endpoints[0].Maintenance == nil || imported.Endpoints[0].Maintenance.Phase != store.MaintenanceRevoked {
		t.Fatalf("revoked hold not exposed: %+v", imported.Endpoints[0].Maintenance)
	}
	saveHealthyProbe(t, consumer, "east", "catalog-east", "ep-1", 1, now.Add(time.Minute))
	imported, err = consumer.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if !imported.Endpoints[0].Usable {
		t.Fatal("revoked, projected, healthy instance was not restored")
	}
}

func TestMaintenanceCannotBindUnprojectedInstance(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	now := time.Now().UTC()
	if _, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 2, Until: now.Add(time.Minute)}, now); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("bound a hold to a generation that is not projected: %v", err)
	}
}

func TestMaintenanceDoesNotStopProbing(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	key := seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
	now := time.Now().UTC()
	if _, err := consumer.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: now.Add(time.Hour)}, now); err != nil {
		t.Fatal(err)
	}
	targets, err := consumer.ProbeTargets(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0].ProbeKey.EndpointUID != "ep-1" || targets[0].ProbeKey.InstanceGeneration != 1 {
		t.Fatalf("held instance is no longer probed: %+v", targets)
	}
}

func TestMaintenanceIsLocalToConsumerCluster(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	east := openStore(t, "consumer-east")
	west := openStore(t, "consumer-west")
	for _, consumer := range []*store.Store{east, west} {
		seedProjectionHost(t, consumer, "east", "catalog-east", "catalog", "ep-1", "fixture", 1, maintenancePort)
		saveHealthyProbe(t, consumer, "east", "catalog-east", "ep-1", 1, time.Now().Add(time.Minute))
	}
	key := store.ServiceKey{Namespace: "default", Name: "catalog"}
	now := time.Now().UTC()
	if _, err := east.StartMaintenance(ctx, key,
		store.MaintenanceStart{EndpointUID: "ep-1", InstanceGeneration: 1, Until: now.Add(time.Minute)}, now); err != nil {
		t.Fatal(err)
	}
	eastImport, err := east.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	westImport, err := west.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if eastImport.Endpoints[0].Usable {
		t.Fatal("maintenance did not detach the instance on the held consumer")
	}
	if !westImport.Endpoints[0].Usable {
		t.Fatal("maintenance leaked to another consumer cluster")
	}
	if _, err := producer.ListMaintenance(ctx, now); err != nil {
		t.Fatal(err)
	}
}
