package audit

import (
	"fmt"

	"github.com/sankrantisrikar/workflow-engine/store"
)

// Database checks every history in the file and the lookup tables. It returns the number
// of runs.
func Database(s *store.Store) (runs int, err error) {
	_, broken := s.Update(func(tx *store.Tx) { runs, err = database(tx) })
	if broken != nil {
		return runs, broken
	}
	return runs, err
}

func database(tx *store.Tx) (int, error) {
	if err := tx.CheckIndex(); err != nil {
		return 0, err
	}
	rows, err := tx.Runs(-1)
	if err != nil {
		return 0, err
	}
	for _, row := range rows {
		history, err := tx.History(row.ID)
		if err != nil {
			return 0, err
		}
		d, err := tx.Definition(row.Workflow, row.Version)
		if err != nil {
			return 0, err
		}
		if err := History(d, history); err != nil {
			return 0, fmt.Errorf("run %s: %w", row.ID, err)
		}
	}
	return len(rows), nil
}
