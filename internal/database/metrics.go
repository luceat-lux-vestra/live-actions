package database

import (
	"context"
	"fmt"
	"time"

	"github.com/gateixeira/live-actions/models"
)

// InsertMetricsSnapshot records current running/queued job counts.
func (d *DBWrapper) InsertMetricsSnapshot(ctx context.Context, running, queued int) error {
	_, err := d.writeDB.ExecContext(ctx,
		"INSERT INTO metrics_snapshots (running_jobs, queued_jobs) VALUES (?, ?)",
		running, queued,
	)
	return err
}

// GetMetricsHistory returns time-series snapshots within the given duration.
func (d *DBWrapper) GetMetricsHistory(ctx context.Context, since time.Duration) ([]models.MetricsSnapshot, error) {
	cutoff := time.Now().UTC().Add(-since).Format("2006-01-02 15:04:05")
	rows, err := d.readDB.QueryContext(ctx,
		`SELECT timestamp, running_jobs, queued_jobs
		 FROM metrics_snapshots
		 WHERE timestamp >= ?
		 ORDER BY timestamp ASC`, cutoff,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to query metrics history: %w", err)
	}
	defer rows.Close()

	var snapshots []models.MetricsSnapshot
	for rows.Next() {
		var s models.MetricsSnapshot
		var ts string
		if err := rows.Scan(&ts, &s.Running, &s.Queued); err != nil {
			return nil, fmt.Errorf("failed to scan metrics snapshot: %w", err)
		}
		t, _ := time.Parse("2006-01-02 15:04:05", ts)
		if t.IsZero() {
			t, _ = time.Parse(time.RFC3339, ts)
		}
		s.Timestamp = t.Unix()
		snapshots = append(snapshots, s)
	}
	return snapshots, rows.Err()
}

// Native workflow timestamps preserve provider RFC3339 offsets. Use
// an indexed, deliberately early text bound only as a scan prefilter;
// the exact predicate compares instants with julianday. A 26-hour guard
// covers any valid ±23:59 offset, permissive Go parser boundary values,
// and legacy UTC timestamps. No accepted instant is excluded by the prefilter.
func nativeJobTimeCutoffs(since time.Duration) (coarse, exact string) {
	cutoff := time.Now().UTC().Add(-since)
	return cutoff.Add(-26 * time.Hour).Format(time.RFC3339), cutoff.Format(time.RFC3339)
}

// GetMetricsSummary computes running_jobs, queued_jobs, avg_queue_time, and peak_demand
// from the database for the given time window.
func (d *DBWrapper) GetMetricsSummary(ctx context.Context, since time.Duration) (map[string]float64, models.MetricsUpdateEvent, error) {
	result := map[string]float64{
		"running_jobs":   0,
		"queued_jobs":    0,
		"avg_queue_time": 0,
		"avg_run_time":   0,
		"peak_demand":    0,
	}

	// Use the same ordered observation as the periodic SSE publisher.
	counts, err := d.ObserveJobCounts(ctx)
	if err != nil {
		return result, models.MetricsUpdateEvent{}, fmt.Errorf("failed to get current job counts: %w", err)
	}
	result["running_jobs"] = float64(counts.RunningJobs)
	result["queued_jobs"] = float64(counts.QueuedJobs)
	result["running_runs"] = float64(counts.RunningRuns)
	result["queued_runs"] = float64(counts.QueuedRuns)

	// workflow_jobs stores timestamps as RFC3339
	jobsCoarseCutoff, jobsCutoff := nativeJobTimeCutoffs(since)

	// Average queue time: average seconds between created_at and started_at for
	// jobs that actually started within the period, excluding skipped and invalid timing.
	// Go's zero creation sentinel represents absent evidence, not year-one queue time.
	var avgQueue float64
	err = d.readDB.QueryRowContext(ctx, `SELECT COALESCE(AVG(
		(julianday(started_at) - julianday(created_at)) * 86400
	), 0) FROM workflow_jobs
	WHERE started_at IS NOT NULL AND started_at >= ? AND julianday(started_at) >= julianday(?) AND COALESCE(conclusion, '') <> 'skipped'
		AND julianday(created_at) <> julianday('0001-01-01T00:00:00Z')
		AND julianday(started_at) >= julianday(created_at)`, jobsCoarseCutoff, jobsCutoff).Scan(&avgQueue)
	if err != nil {
		return result, models.MetricsUpdateEvent{}, fmt.Errorf("failed to get avg queue time: %w", err)
	}
	result["avg_queue_time"] = avgQueue

	// Average run time: average seconds between started_at and completed_at for
	// jobs that actually completed within the period, excluding inferred stale, skipped and invalid timing.
	var avgRun float64
	err = d.readDB.QueryRowContext(ctx, `SELECT COALESCE(AVG(
		(julianday(completed_at) - julianday(started_at)) * 86400
	), 0) FROM workflow_jobs
	WHERE status = 'completed' AND completed_at IS NOT NULL AND started_at IS NOT NULL AND completed_at >= ? AND julianday(completed_at) >= julianday(?)
		AND COALESCE(conclusion, '') <> 'skipped'
		AND julianday(completed_at) >= julianday(started_at)`, jobsCoarseCutoff, jobsCutoff).Scan(&avgRun)
	if err != nil {
		return result, models.MetricsUpdateEvent{}, fmt.Errorf("failed to get avg run time: %w", err)
	}
	result["avg_run_time"] = avgRun

	// metrics_snapshots stores timestamps as datetime (no T, no Z)
	snapshotsCutoff := time.Now().UTC().Add(-since).Format("2006-01-02 15:04:05")

	// Peak demand from snapshots (max of running + queued in the period)
	var peak float64
	err = d.readDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(running_jobs + queued_jobs), 0)
		FROM metrics_snapshots WHERE timestamp >= ?`, snapshotsCutoff).Scan(&peak)
	if err != nil {
		return result, models.MetricsUpdateEvent{}, fmt.Errorf("failed to get peak demand: %w", err)
	}
	result["peak_demand"] = peak

	return result, counts, nil
}

// LabelJobCount holds running/queued counts for a single runner label.
type LabelJobCount struct {
	Label   string
	Running int
	Queued  int
}

// GetCurrentJobCountsByLabel returns current running and queued counts grouped by the first label.
func (d *DBWrapper) GetCurrentJobCountsByLabel(ctx context.Context) ([]LabelJobCount, error) {
	rows, err := d.readDB.QueryContext(ctx, `
		SELECT
			json_extract(labels, '$[0]') AS label,
			SUM(CASE WHEN status = 'in_progress' THEN 1 ELSE 0 END) AS running,
			SUM(CASE WHEN status = 'queued' THEN 1 ELSE 0 END) AS queued
		FROM workflow_jobs
		WHERE status IN ('in_progress', 'queued') AND json_extract(labels, '$[0]') IS NOT NULL
		GROUP BY label`)
	if err != nil {
		return nil, fmt.Errorf("failed to get job counts by label: %w", err)
	}
	defer rows.Close()

	var counts []LabelJobCount
	for rows.Next() {
		var c LabelJobCount
		if err := rows.Scan(&c.Label, &c.Running, &c.Queued); err != nil {
			return nil, fmt.Errorf("failed to scan label job count: %w", err)
		}
		counts = append(counts, c)
	}
	return counts, rows.Err()
}
