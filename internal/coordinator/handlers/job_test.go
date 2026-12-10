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

func Test_handleJobs(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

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

	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateScheduled, j2.State)
	assert.NoError(t, ds.Close())
}

func Test_handleCancelJob(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	now := time.Now().UTC()

	pj := &tork.Job{
		ID:        uuid.NewUUID(),
		State:     tork.JobStateRunning,
		CreatedAt: now,
		Tasks: []*tork.Task{
			{
				Name: "task-1",
			},
		},
	}
	err = ds.CreateJob(ctx, pj)
	assert.NoError(t, err)

	err = b.SubscribeForJobs(func(j *tork.Job) error {
		// the cancellation for the parent job
		assert.Equal(t, pj.ID, j.ID)
		return nil
	})
	assert.NoError(t, err)

	pt := &tork.Task{
		ID:        uuid.NewUUID(),
		JobID:     pj.ID,
		State:     tork.TaskStateRunning,
		CreatedAt: &now,
	}

	err = ds.CreateTask(ctx, pt)
	assert.NoError(t, err)

	j1 := &tork.Job{
		ID:        uuid.NewUUID(),
		State:     tork.JobStatePending,
		CreatedAt: now,
		ParentID:  pt.ID,
		Tasks: []*tork.Task{
			{
				Name: "task-1",
			},
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	// start the job
	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateScheduled, j2.State)

	j1.State = tork.JobStateCancelled
	// cancel the job
	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	// wait for the cancellation
	// to propagate to the parent job
	time.Sleep(time.Millisecond * 100)
	assert.NoError(t, ds.Close())
}

func Test_handleRestartJob(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	now := time.Now().UTC()

	j1 := &tork.Job{
		ID:        uuid.NewUUID(),
		State:     tork.JobStatePending,
		CreatedAt: now,
		Position:  1,
		Tasks: []*tork.Task{
			{
				Name: "task-1",
			},
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	// start the job
	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateScheduled, j2.State)

	// cancel the job
	j1.State = tork.JobStateCancelled
	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err = ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateCancelled, j2.State)

	// restart the job
	j1.State = tork.JobStateRestart
	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err = ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateRunning, j2.State)

	// try to restart again
	j1.State = tork.JobStateRestart
	err = handler(ctx, job.StateChange, j1)
	assert.Error(t, err)
	assert.NoError(t, ds.Close())
}

func Test_handleJobWithTaskEvalFailure(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	j1 := &tork.Job{
		ID:    uuid.NewUUID(),
		State: tork.JobStatePending,
		Tasks: []*tork.Task{
			{
				Name: "task-1",
				Env: map[string]string{
					"SOMEVAR": "{{ bad_expression }}",
				},
			},
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateFailed, j2.State)
	assert.NoError(t, ds.Close())
}

func Test_handleCompleteJob(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	events := 0
	err := b.SubscribeForEvents(ctx, broker.TOPIC_JOB_COMPLETED, func(event any) {
		j, ok := event.(*tork.Job)
		assert.True(t, ok)
		assert.Equal(t, tork.JobStateCompleted, j.State)
		events = events + 1
	})
	assert.NoError(t, err)

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	j1 := &tork.Job{
		ID:     uuid.NewUUID(),
		State:  tork.JobStateRunning,
		Output: "some output",
		Tasks: []*tork.Task{
			{
				Name: "task-1",
				Env: map[string]string{
					"SOMEVAR": "{{ bad_expression }}",
				},
			},
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	j1.State = tork.JobStateCompleted

	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateCompleted, j2.State)
	assert.Equal(t, "some output", j1.Result)
	assert.Nil(t, j1.DeleteAt)

	assert.NoError(t, err)
	assert.NoError(t, ds.Close())
}

func Test_handleCompleteJobWithAutoDelete(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	events := 0
	err := b.SubscribeForEvents(ctx, broker.TOPIC_JOB_COMPLETED, func(event any) {
		j, ok := event.(*tork.Job)
		assert.True(t, ok)
		assert.Equal(t, tork.JobStateCompleted, j.State)
		events = events + 1
	})
	assert.NoError(t, err)

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	j1 := &tork.Job{
		ID:     uuid.NewUUID(),
		State:  tork.JobStateRunning,
		Output: "some output",
		Tasks: []*tork.Task{
			{
				Name: "task-1",
				Env: map[string]string{
					"SOMEVAR": "{{ bad_expression }}",
				},
			},
		},
		AutoDelete: &tork.AutoDelete{
			After: "1m",
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	j1.State = tork.JobStateCompleted

	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateCompleted, j2.State)
	assert.Equal(t, "some output", j1.Result)
	assert.NotNil(t, j1.DeleteAt)
	assert.NotNil(t, j2.DeleteAt)

	assert.NoError(t, err)
	assert.NoError(t, ds.Close())
}

func Test_handleCompleteJobWithBadOutput(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	events := 0
	err := b.SubscribeForEvents(ctx, broker.TOPIC_JOB_COMPLETED, func(event any) {
		j, ok := event.(*tork.Job)
		assert.True(t, ok)
		assert.Equal(t, tork.JobStateCompleted, j.State)
		events = events + 1
	})
	assert.NoError(t, err)

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	j1 := &tork.Job{
		ID:     uuid.NewUUID(),
		State:  tork.JobStateRunning,
		Output: "{{ bad_function() }}",
		Tasks: []*tork.Task{
			{
				Name: "task-1",
				Env: map[string]string{
					"SOMEVAR": "{{ bad_expression }}",
				},
			},
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	j1.State = tork.JobStateCompleted

	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateFailed, j2.State)
	assert.Contains(t, j1.Error, "unknown name bad_function")
	assert.Nil(t, j2.DeleteAt)

	assert.NoError(t, err)
	assert.NoError(t, ds.Close())
}

func Test_handleCompleteJobWithBadOutputAndAutoDelete(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	err := b.SubscribeForEvents(ctx, broker.TOPIC_JOB_FAILED, func(event any) {
		j, ok := event.(*tork.Job)
		assert.True(t, ok)
		assert.Equal(t, tork.JobStateFailed, j.State)
		assert.NotNil(t, j.DeleteAt)
	})
	assert.NoError(t, err)

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	j1 := &tork.Job{
		ID:     uuid.NewUUID(),
		State:  tork.JobStateRunning,
		Output: "{{ bad_function() }}",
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

	j1.State = tork.JobStateCompleted

	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateFailed, j2.State)
	assert.NotNil(t, j1.DeleteAt)
	assert.NotNil(t, j2.DeleteAt)

	assert.NoError(t, ds.Close())
}

func Test_handleFailJobWithAutoDelete(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()

	err := b.SubscribeForEvents(ctx, broker.TOPIC_JOB_FAILED, func(event any) {
		j, ok := event.(*tork.Job)
		assert.True(t, ok)
		assert.NotNil(t, j.DeleteAt)
	})
	assert.NoError(t, err)

	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	now := time.Now().UTC()
	j1 := &tork.Job{
		ID:        uuid.NewUUID(),
		State:     tork.JobStateRunning,
		CreatedAt: now,
		FailedAt:  &now,
		Error:     "task failed",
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

	j1.State = tork.JobStateFailed

	err = handler(ctx, job.StateChange, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateFailed, j2.State)
	assert.NotNil(t, j1.DeleteAt)
	assert.NotNil(t, j2.DeleteAt)

	assert.NoError(t, ds.Close())
}

func Test_handleJobProgress(t *testing.T) {
	ctx := context.Background()
	b := broker.NewInMemoryBroker()
	ds, err := postgres.NewTestDatastore()
	assert.NoError(t, err)
	handler := NewJobHandler(ds, b)
	assert.NotNil(t, handler)

	j1 := &tork.Job{
		ID:     uuid.NewUUID(),
		State:  tork.JobStateRunning,
		Output: "some output",
		Tasks: []*tork.Task{
			{
				Name: "task-1",
				Env: map[string]string{
					"SOMEVAR": "{{ bad_expression }}",
				},
			},
		},
	}

	err = ds.CreateJob(ctx, j1)
	assert.NoError(t, err)

	err = handler(ctx, job.Progress, j1)
	assert.NoError(t, err)

	j2, err := ds.GetJobByID(ctx, j1.ID)
	assert.NoError(t, err)
	assert.Equal(t, tork.JobStateRunning, j2.State)
	assert.Empty(t, j1.Result)
	assert.Nil(t, j1.DeleteAt)
	assert.NoError(t, ds.Close())
}
