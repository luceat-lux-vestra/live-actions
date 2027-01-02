package models

import (
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
	"time"
)

func TestExternalCheckPRScopeUsesOnlyCurrentExactHead(t *testing.T) {
	sha := strings.Repeat("1", 40)
	other := strings.Repeat("2", 40)
	p := ExternalCheckPullRequest{Number: 1, RepositoryID: 9, State: "open", HeadSHA: sha}
	scope, err := AssessExternalCheckPRScope(9, sha, []ExternalCheckPullRequest{p}, true)
	require.NoError(t, err)
	require.Equal(t, "current_open_head", scope)
	p.HeadSHA = other
	scope, err = AssessExternalCheckPRScope(9, sha, []ExternalCheckPullRequest{p}, true)
	require.NoError(t, err)
	require.Equal(t, "obsolete", scope)
	p.HeadSHA = sha
	p.State = "closed"
	p.MergeStateKnown = true
	scope, err = AssessExternalCheckPRScope(9, sha, []ExternalCheckPullRequest{p}, true)
	require.NoError(t, err)
	require.Equal(t, "obsolete", scope)
	scope, err = AssessExternalCheckPRScope(9, sha, []ExternalCheckPullRequest{p}, false)
	require.NoError(t, err)
	require.Equal(t, "unknown", scope)
	scope, err = AssessExternalCheckPRScope(9, sha, nil, true)
	require.NoError(t, err)
	require.Equal(t, "unassociated", scope)
	p.State = "open"
	p.RepositoryID = 10
	_, err = AssessExternalCheckPRScope(9, sha, []ExternalCheckPullRequest{p}, true)
	require.Error(t, err)
	p.RepositoryID = 9
	_, err = AssessExternalCheckPRScope(9, sha, []ExternalCheckPullRequest{p, p}, true)
	require.Error(t, err)
	prs := make([]ExternalCheckPullRequest, MaxExternalCheckPullRequests)
	p.HeadSHA = other
	for i := range prs {
		p.Number = int64(i + 1)
		prs[i] = p
	}
	scope, err = AssessExternalCheckPRScope(9, sha, prs, false)
	require.NoError(t, err)
	require.Equal(t, "unknown", scope)
	prs[0].HeadSHA = sha
	scope, err = AssessExternalCheckPRScope(9, sha, prs, false)
	require.NoError(t, err)
	require.Equal(t, "current_open_head", scope)
}

func TestMergedPRAssociationDoesNotProveObsoletePRWork(t *testing.T) {
	sha := strings.Repeat("1", 40)
	mergedAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	merged := ExternalCheckPullRequest{Number: 1, RepositoryID: 9, State: "closed", HeadSHA: sha, MergedAt: &mergedAt, MergeStateKnown: true}
	closed := ExternalCheckPullRequest{Number: 2, RepositoryID: 9, State: "closed", HeadSHA: sha, MergeStateKnown: true}
	missing := ExternalCheckPullRequest{Number: 4, RepositoryID: 9, State: "closed", HeadSHA: sha}
	current := ExternalCheckPullRequest{Number: 3, RepositoryID: 9, State: "open", HeadSHA: sha}
	for _, tc := range []struct {
		list     []ExternalCheckPullRequest
		complete bool
		want     string
	}{
		{[]ExternalCheckPullRequest{merged}, true, "unassociated"},
		{[]ExternalCheckPullRequest{missing}, true, "unknown"},
		{[]ExternalCheckPullRequest{missing, closed}, true, "unknown"},
		{[]ExternalCheckPullRequest{missing, current}, true, "current_open_head"},
		{[]ExternalCheckPullRequest{closed}, true, "obsolete"},
		{[]ExternalCheckPullRequest{merged, closed}, true, "unknown"},
		{[]ExternalCheckPullRequest{merged, current}, false, "current_open_head"},
		{[]ExternalCheckPullRequest{merged}, false, "unknown"},
	} {
		scope, err := AssessExternalCheckPRScope(9, sha, tc.list, tc.complete)
		require.NoError(t, err)
		require.Equal(t, tc.want, scope)
	}
	merged.State = "open"
	_, err := AssessExternalCheckPRScope(9, sha, []ExternalCheckPullRequest{merged}, true)
	require.Error(t, err)
}
