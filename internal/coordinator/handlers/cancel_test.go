package handlers

import (
	"context"
	"testing"
	"time"

	"github.com/runabol/tork"
	"github.com/runabol/tork/broker"
	"github.com/runabol/tork/datastore/postgres"
	"github.com/runabol/tork/internal/uuid"
	"github.com/runabol/tork/middleware/job"
	"github.com/stretchr/testify/assert"
)

func Test_cancelActiveTasks(t *testing.T) {
	ctx := context.Background()

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	b := broker.NewInMemoryBroker()

	j1 := &tork.Job{
		ID:    uuid.NewUUID(),
		State: tork.JobStatePending,
		Tasks: []*tork.Task{
			{
				Name: "task-1",
			},
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	now := time.Now().UTC()

	err = ds.CreateTask(ctx, &tork.Task{
		ID:        uuid.NewUUID(),
		JobID:     j1.ID,
		State:     tork.TaskStateRunning,
		Position:  1,
		CreatedAt: &now,
	})
	assert.NoError(t, err)

	actives, err := ds.GetActiveTasks(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Len(t, actives, 1)

	err = cancelActiveTasks(ctx, ds, b, j1.ID)
	assert.NoError(t, err)

	actives, err = ds.GetActiveTasks(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Len(t, actives, 0)
	assert.NoError(t, ds.Close())
}

func Test_handleCancelJobWithAutoDelete(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewCancelHandler(ds, b)

	now := time.Now().UTC()
	j1 := &tork.Job{
		ID:        uuid.NewUUID(),
		State:     tork.JobStateRunning,
		CreatedAt: now,
		Tasks: []*tork.Task{
			{
				Name: "task-1",
			},
		},
		AutoDelete: &tork.AutoDelete{
			After: "1m",
		},
	}
	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	j1.State = tork.JobStateCancelled
	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateCancelled, j2.State)
	assert.NotNil(t, j1.DeleteAt)
	assert.NotNil(t, j2.DeleteAt)

	assert.NoError(t, ds.Close())
}
