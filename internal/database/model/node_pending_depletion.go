package model

// NodePendingDepletion retains a committed cutoff until the receiver verifies it.
type NodePendingDepletion struct {
	NodeID       int    `gorm:"primaryKey;autoIncrement:false;index:idx_depletion_due,priority:2"`
	Email        string `gorm:"primaryKey"`
	ClientID     int
	Binding      string
	ReceiverGUID string
	Generation   string
	// LegacyDispatchedAt is set before a non-idempotent forced restart is sent to
	// a receiver without the cutoff capability. A set value means the outcome is
	// unknown, so the row is held rather than replayed or dropped.
	LegacyDispatchedAt int64
	LastAttemptAt      int64 `gorm:"not null;index:idx_depletion_due,priority:1"`
}
