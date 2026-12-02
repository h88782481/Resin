package state

import "github.com/Resinat/Resin/internal/model"

const manualAssignmentsDDL = `CREATE TABLE IF NOT EXISTS manual_assignments (
	platform_id   TEXT NOT NULL REFERENCES platforms(id) ON DELETE CASCADE,
	account       TEXT NOT NULL,
	hops_json     TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL,
	expiry_ns     INTEGER NOT NULL,
	PRIMARY KEY (platform_id, account)
);
CREATE TRIGGER IF NOT EXISTS manual_assignments_drop_on_policy_change
AFTER UPDATE OF allocation_policy ON platforms
WHEN NEW.allocation_policy != 'MANUAL'
BEGIN
	DELETE FROM manual_assignments WHERE platform_id = NEW.id;
END;`

func (r *StateRepo) SaveManualAssignment(a model.ManualAssignment) (bool, error) {
	hops, err := encodeStringSliceJSON(a.Hops)
	if err != nil {
		return false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	res, err := r.db.Exec(`INSERT INTO manual_assignments (platform_id, account, hops_json, created_at_ns, expiry_ns)
		SELECT ?, ?, ?, ?, ? WHERE EXISTS (
			SELECT 1 FROM platforms WHERE id = ? AND allocation_policy = 'MANUAL'
		)
		ON CONFLICT(platform_id, account) DO UPDATE SET
		hops_json = excluded.hops_json, created_at_ns = excluded.created_at_ns, expiry_ns = excluded.expiry_ns`,
		a.PlatformID, a.Account, hops, a.CreatedAtNs, a.ExpiryNs, a.PlatformID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (r *StateRepo) DeleteManualAssignment(platformID, account string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.db.Exec(`DELETE FROM manual_assignments WHERE platform_id = ? AND account = ?`, platformID, account)
	return err
}

func (r *StateRepo) DeleteExpiredManualAssignment(platformID, account string, nowNs int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.db.Exec(`DELETE FROM manual_assignments WHERE platform_id = ? AND account = ? AND expiry_ns > 0 AND expiry_ns <= ?`,
		platformID, account, nowNs)
	return err
}

func (r *StateRepo) ClearManualAssignments(platformID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, err := r.db.Exec(`DELETE FROM manual_assignments WHERE platform_id = ?`, platformID)
	return err
}

func (r *StateRepo) ListManualAssignments() ([]model.ManualAssignment, error) {
	rows, err := r.db.Query(`SELECT platform_id, account, hops_json, created_at_ns, expiry_ns FROM manual_assignments`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []model.ManualAssignment
	for rows.Next() {
		var a model.ManualAssignment
		var hops string
		if err := rows.Scan(&a.PlatformID, &a.Account, &hops, &a.CreatedAtNs, &a.ExpiryNs); err != nil {
			return nil, err
		}
		if a.Hops, err = decodeStringSliceJSON(hops); err != nil {
			return nil, err
		}
		result = append(result, a)
	}
	return result, rows.Err()
}
