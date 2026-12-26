package models

import (
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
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
