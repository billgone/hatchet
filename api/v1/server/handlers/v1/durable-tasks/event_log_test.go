package durabletasks

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/hatchet/pkg/repository/sqlcv1"
)

func TestToDurableEventLogEntriesRegisteredAt(t *testing.T) {
	registeredAt := time.Date(2026, 12, 10, 2, 10, 15, 123000000, time.UTC)
	insertedAt := registeredAt.Add(-time.Second)

	entries := toDurableEventLogEntries([]*sqlcv1.ListDurableEventLogForTaskRow{
		{
			Kind:                   sqlcv1.V1DurableEventLogKindWAITFOR,
			NodeID:                 3,
			BranchID:               0,
			InsertedAt:             pgtype.Timestamptz{Time: insertedAt, Valid: true},
			TriggeredAt:            pgtype.Timestamptz{Time: registeredAt, Valid: true},
			DurableTaskExternalID:  uuid.New(),
			DurableTaskDisplayName: "or-step",
		},
		{
			Kind:                   sqlcv1.V1DurableEventLogKindWAITFOR,
			NodeID:                 4,
			BranchID:               0,
			InsertedAt:             pgtype.Timestamptz{Time: insertedAt, Valid: true},
			TriggeredAt:            pgtype.Timestamptz{},
			DurableTaskExternalID:  uuid.New(),
			DurableTaskDisplayName: "or-step",
		},
		{
			Kind:                   sqlcv1.V1DurableEventLogKindMEMO,
			NodeID:                 5,
			BranchID:               0,
			InsertedAt:             pgtype.Timestamptz{Time: insertedAt, Valid: true},
			TriggeredAt:            pgtype.Timestamptz{Time: registeredAt, Valid: true},
			DurableTaskExternalID:  uuid.New(),
			DurableTaskDisplayName: "memo-step",
		},
	})

	require.Len(t, entries, 3)
	require.NotNil(t, entries[0].RegisteredAt)
	require.True(t, entries[0].RegisteredAt.Equal(registeredAt))
	require.Nil(t, entries[1].RegisteredAt, "unregistered WAIT_FOR must stay not-ready")
	require.Nil(t, entries[2].RegisteredAt, "registeredAt is only for WAIT_FOR")
}
