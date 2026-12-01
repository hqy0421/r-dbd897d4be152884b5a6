package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// StartMaintenance places a durable, local hold on one projected endpoint
// instance. The instance must exist in the current projection at the time of
// selection, so the operator can only bind a hold to an instance that is
// actually being served. Only the caller's own cluster database is changed;
// source exports and other consumer clusters are untouched.
//
// An active hold may be extended, never shortened: a second request for the
// same instance must name a later deadline, so a restart or a repeated
// operator command can never end the window early.
func (s *Store) StartMaintenance(ctx context.Context, key ServiceKey, request MaintenanceStart, now time.Time) (Maintenance, error) {
	if err := s.ensureOpen(); err != nil {
		return Maintenance{}, err
	}
	if err := key.Validate(); err != nil {
		return Maintenance{}, err
	}
	if err := validateID("endpoint uid", request.EndpointUID); err != nil {
		return Maintenance{}, err
	}
	if request.InstanceGeneration < 1 {
		return Maintenance{}, fmt.Errorf("instance_generation must be positive")
	}
	if request.Until.IsZero() {
		return Maintenance{}, fmt.Errorf("maintenance deadline is required")
	}
	request.Until = request.Until.UTC()
	if !request.Until.After(now) {
		return Maintenance{}, fmt.Errorf("maintenance deadline must be in the future")
	}
	if len(request.Reason) > 512 {
		return Maintenance{}, fmt.Errorf("maintenance reason exceeds 512 characters")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Maintenance{}, fmt.Errorf("begin maintenance transaction: %w", err)
	}
	defer tx.Rollback()
	importID := "import:" + key.String()
	var projected int64
	err = tx.QueryRowContext(ctx, `SELECT instance_generation FROM import_endpoints
		WHERE import_id=? AND uid=? AND instance_generation=?`, importID, request.EndpointUID, request.InstanceGeneration).
		Scan(&projected)
	if errors.Is(err, sql.ErrNoRows) {
		return Maintenance{}, fmt.Errorf("%w: endpoint %q generation %d is not part of the current projection",
			ErrNotFound, request.EndpointUID, request.InstanceGeneration)
	}
	if err != nil {
		return Maintenance{}, fmt.Errorf("read projected endpoint: %w", err)
	}
	var existingStartedText, existingUntilText, existingRevoked sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT started_at,until_at,revoked_at FROM maintenance
		WHERE namespace=? AND name=? AND endpoint_uid=? AND instance_generation=?`,
		key.Namespace, key.Name, request.EndpointUID, request.InstanceGeneration).
		Scan(&existingStartedText, &existingUntilText, &existingRevoked)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Maintenance{}, fmt.Errorf("read existing maintenance: %w", err)
	}
	startedAt := now.UTC()
	if err == nil && !existingRevoked.Valid {
		existingUntil, parseErr := parseDBTime(existingUntilText.String)
		if parseErr != nil {
			return Maintenance{}, parseErr
		}
		if now.Before(existingUntil) {
			if request.Until.Before(existingUntil) {
				return Maintenance{}, fmt.Errorf("%w: instance is held until %s; a new deadline cannot shorten it",
					ErrMaintenanceActive, existingUntil.Format(time.RFC3339))
			}
			// Extending an active window keeps its original start; the window
			// never restarts from the extension request.
			if existingStartedText.Valid {
				startedAt, parseErr = parseDBTime(existingStartedText.String)
				if parseErr != nil {
					return Maintenance{}, parseErr
				}
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO maintenance(
		namespace,name,endpoint_uid,instance_generation,reason,started_at,until_at,revoked_at,updated_at
	) VALUES(?,?,?,?,?,?,?,NULL,?)
	ON CONFLICT(namespace,name,endpoint_uid,instance_generation) DO UPDATE SET reason=excluded.reason,
		started_at=excluded.started_at,until_at=excluded.until_at,revoked_at=NULL,updated_at=excluded.updated_at`,
		key.Namespace, key.Name, request.EndpointUID, request.InstanceGeneration, request.Reason,
		dbTime(startedAt), dbTime(request.Until), dbTime(now)); err != nil {
		return Maintenance{}, fmt.Errorf("write maintenance: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Maintenance{}, fmt.Errorf("commit maintenance: %w", err)
	}
	return Maintenance{Key: key, EndpointUID: request.EndpointUID, InstanceGeneration: request.InstanceGeneration,
		Reason: request.Reason, StartedAt: startedAt, Until: request.Until, Active: true, Phase: MaintenanceActive}, nil
}

// RevokeMaintenance ends a hold immediately. Revocation does not itself make
// the instance usable: the current projection and a live healthy lease are
// still required at read time.
func (s *Store) RevokeMaintenance(ctx context.Context, key ServiceKey, endpointUID string, generation int64, now time.Time) (Maintenance, error) {
	if err := s.ensureOpen(); err != nil {
		return Maintenance{}, err
	}
	if err := key.Validate(); err != nil {
		return Maintenance{}, err
	}
	if err := validateID("endpoint uid", endpointUID); err != nil {
		return Maintenance{}, err
	}
	if generation < 1 {
		return Maintenance{}, fmt.Errorf("instance_generation must be positive")
	}
	now = now.UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Maintenance{}, fmt.Errorf("begin maintenance revocation: %w", err)
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE maintenance SET revoked_at=COALESCE(revoked_at,?),updated_at=?
		WHERE namespace=? AND name=? AND endpoint_uid=? AND instance_generation=?`,
		dbTime(now), dbTime(now), key.Namespace, key.Name, endpointUID, generation)
	if err != nil {
		return Maintenance{}, fmt.Errorf("revoke maintenance: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return Maintenance{}, fmt.Errorf("count maintenance revocation: %w", err)
	}
	if count == 0 {
		return Maintenance{}, ErrNotFound
	}
	maintenance, err := maintenanceTx(ctx, tx, key, endpointUID, generation, now)
	if err != nil {
		return Maintenance{}, err
	}
	if err := tx.Commit(); err != nil {
		return Maintenance{}, fmt.Errorf("commit maintenance revocation: %w", err)
	}
	return maintenance, nil
}

func (s *Store) MaintenanceFor(ctx context.Context, key ServiceKey, endpointUID string, generation int64, now time.Time) (Maintenance, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Maintenance{}, fmt.Errorf("begin maintenance read: %w", err)
	}
	defer tx.Rollback()
	maintenance, err := maintenanceTx(ctx, tx, key, endpointUID, generation, now)
	if err != nil {
		return Maintenance{}, err
	}
	if err := tx.Commit(); err != nil {
		return Maintenance{}, fmt.Errorf("commit maintenance read: %w", err)
	}
	return maintenance, nil
}

func (s *Store) ListMaintenance(ctx context.Context, now time.Time) ([]Maintenance, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT namespace,name,endpoint_uid,instance_generation,reason,started_at,until_at,revoked_at
		FROM maintenance ORDER BY namespace,name,endpoint_uid,instance_generation`)
	if err != nil {
		return nil, fmt.Errorf("list maintenance: %w", err)
	}
	defer rows.Close()
	var values []Maintenance
	for rows.Next() {
		maintenance, err := scanMaintenance(rows, now)
		if err != nil {
			return nil, err
		}
		values = append(values, maintenance)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate maintenance: %w", err)
	}
	return values, nil
}

func maintenanceTx(ctx context.Context, tx *sql.Tx, key ServiceKey, endpointUID string, generation int64, now time.Time) (Maintenance, error) {
	row := tx.QueryRowContext(ctx, `SELECT namespace,name,endpoint_uid,instance_generation,reason,started_at,until_at,revoked_at
		FROM maintenance WHERE namespace=? AND name=? AND endpoint_uid=? AND instance_generation=?`,
		key.Namespace, key.Name, endpointUID, generation)
	maintenance, err := scanMaintenance(row, now)
	if errors.Is(err, sql.ErrNoRows) {
		return Maintenance{}, ErrNotFound
	}
	if err != nil {
		return Maintenance{}, err
	}
	return maintenance, nil
}

func maintenanceQuery(ctx context.Context, db *sql.DB, key ServiceKey, endpointUID string, generation int64, now time.Time) (Maintenance, error) {
	row := db.QueryRowContext(ctx, `SELECT namespace,name,endpoint_uid,instance_generation,reason,started_at,until_at,revoked_at
		FROM maintenance WHERE namespace=? AND name=? AND endpoint_uid=? AND instance_generation=?`,
		key.Namespace, key.Name, endpointUID, generation)
	maintenance, err := scanMaintenance(row, now)
	if errors.Is(err, sql.ErrNoRows) {
		return Maintenance{}, ErrNotFound
	}
	if err != nil {
		return Maintenance{}, err
	}
	return maintenance, nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanMaintenance(row scanner, now time.Time) (Maintenance, error) {
	var maintenance Maintenance
	var startedText, untilText string
	var revokedText sql.NullString
	if err := row.Scan(&maintenance.Key.Namespace, &maintenance.Key.Name, &maintenance.EndpointUID,
		&maintenance.InstanceGeneration, &maintenance.Reason, &startedText, &untilText, &revokedText); err != nil {
		return Maintenance{}, err
	}
	var err error
	maintenance.StartedAt, err = parseDBTime(startedText)
	if err != nil {
		return Maintenance{}, err
	}
	maintenance.Until, err = parseDBTime(untilText)
	if err != nil {
		return Maintenance{}, err
	}
	if revokedText.Valid {
		revokedAt, err := parseDBTime(revokedText.String)
		if err != nil {
			return Maintenance{}, err
		}
		maintenance.RevokedAt = &revokedAt
	}
	maintenance.Phase, maintenance.Active = maintenance.phaseAt(now.UTC())
	return maintenance, nil
}

func maintenanceStatus(maintenance Maintenance) MaintenanceStatus {
	status := MaintenanceStatus{Phase: maintenance.Phase, Active: maintenance.Active, Reason: maintenance.Reason,
		StartedAt: maintenance.StartedAt, Until: maintenance.Until, RevokedAt: maintenance.RevokedAt}
	return status
}

// endpointUsable decides local use for one projected endpoint instance. It
// requires a live healthy lease for this exact incarnation. An active hold
// always wins, even when the probe says healthy, so a restart or a healthy
// check can never restore an instance before its maintenance ends. An expired
// or revoked hold grants nothing by itself: the instance must still be
// projected (it is, by being read here) and still be healthy now.
func (s *Store) endpointUsable(ctx context.Context, importID, endpointUID string, generation int64, hold *Maintenance, now time.Time) (bool, error) {
	if hold != nil && hold.Active {
		return false, nil
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return false, fmt.Errorf("begin endpoint usability read: %w", err)
	}
	defer tx.Rollback()
	healthy, _, err := endpointHealth(ctx, tx, importID, endpointUID, generation, now)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit endpoint usability read: %w", err)
	}
	return healthy, nil
}

// endpointHealth answers whether the endpoint instance currently has a live
// healthy lease from a source that still owns it in this projection. It is the
// same source/epoch/generation binding the prober writes, so a hold left in the
// database can never restore health an old address-reused process earned.
func endpointHealth(ctx context.Context, tx *sql.Tx, importID, endpointUID string, generation int64, now time.Time) (liveHealthy bool, found bool, err error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.healthy,p.lease_until,p.instance_generation FROM probes p
		JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid
			AND es.export_epoch=p.export_epoch
		WHERE es.import_id=? AND es.endpoint_uid=? AND p.endpoint_uid=?
		ORDER BY p.checked_at DESC`, importID, endpointUID, endpointUID)
	if err != nil {
		return false, false, fmt.Errorf("read endpoint health: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var healthy int
		var leaseText string
		var probeGeneration int64
		if err := rows.Scan(&healthy, &leaseText, &probeGeneration); err != nil {
			return false, false, fmt.Errorf("scan endpoint health: %w", err)
		}
		// The probe generation must match the instance being considered; a
		// probe for another incarnation that reused this endpoint UID is ignored.
		if probeGeneration != generation {
			continue
		}
		found = true
		lease, err := parseDBTime(leaseText)
		if err != nil {
			return false, false, err
		}
		if healthy == 1 && now.Before(lease) {
			return true, true, nil
		}
	}
	return false, found, rows.Err()
}
