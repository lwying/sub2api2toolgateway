//go:build unit

package service

import (
	"context"
	"net/http"
	"testing"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestAdminService_CreateGroup_AllowedClientOS(t *testing.T) {
	t.Run("normalizes and dedupes valid OS values across any platform", func(t *testing.T) {
		for _, platform := range []string{PlatformAnthropic, PlatformOpenAI, PlatformGemini, PlatformComposite} {
			repo := &groupRepoStubForAdmin{createID: 42}
			svc := &adminServiceImpl{groupRepo: repo}

			created, err := svc.CreateGroup(context.Background(), &CreateGroupInput{
				Name:            "os-group-" + platform,
				Platform:        platform,
				RateMultiplier:  1.0,
				AllowedClientOS: []string{"Windows", "windows", "MacOS"},
			})
			require.NoError(t, err, "platform=%s", platform)
			require.NotNil(t, created)
			require.Equal(t, []string{ClientOSMacOS, ClientOSWindows}, created.AllowedClientOS)
			require.Equal(t, []string{ClientOSMacOS, ClientOSWindows}, repo.created.AllowedClientOS)
		}
	})

	t.Run("omitted allowed_client_os defaults to empty slice (unrestricted)", func(t *testing.T) {
		repo := &groupRepoStubForAdmin{createID: 43}
		svc := &adminServiceImpl{groupRepo: repo}

		created, err := svc.CreateGroup(context.Background(), &CreateGroupInput{
			Name:           "unrestricted",
			Platform:       PlatformAnthropic,
			RateMultiplier: 1.0,
		})
		require.NoError(t, err)
		require.NotNil(t, created.AllowedClientOS)
		require.Empty(t, created.AllowedClientOS)
	})

	t.Run("rejects invalid OS value with 400 error", func(t *testing.T) {
		repo := &groupRepoStubForAdmin{}
		svc := &adminServiceImpl{groupRepo: repo}

		created, err := svc.CreateGroup(context.Background(), &CreateGroupInput{
			Name:            "bad-os",
			Platform:        PlatformOpenAI,
			RateMultiplier:  1.0,
			AllowedClientOS: []string{"windows", "android"},
		})
		require.Error(t, err)
		require.Nil(t, created)
		require.Nil(t, repo.created, "must not persist invalid group")
		require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
	})
}

func TestAdminService_UpdateGroup_AllowedClientOS(t *testing.T) {
	t.Run("updates, normalizes, preserves when omitted, and clears back to empty", func(t *testing.T) {
		existing := &Group{
			ID:              7,
			Name:            "existing",
			Platform:        PlatformAnthropic,
			Status:          StatusActive,
			RateMultiplier:  1.0,
			AllowedClientOS: []string{ClientOSWindows},
		}
		repo := &groupRepoStubForAdmin{getByID: existing}
		svc := &adminServiceImpl{groupRepo: repo}

		// Omitting AllowedClientOS preserves existing value.
		updated, err := svc.UpdateGroup(context.Background(), 7, &UpdateGroupInput{Name: "existing-renamed"})
		require.NoError(t, err)
		require.Equal(t, []string{ClientOSWindows}, updated.AllowedClientOS)

		// Updating with mixed-case duplicates normalizes and dedupes.
		next := []string{"Windows", "windows", "LINUX"}
		updated, err = svc.UpdateGroup(context.Background(), 7, &UpdateGroupInput{AllowedClientOS: &next})
		require.NoError(t, err)
		require.Equal(t, []string{ClientOSLinux, ClientOSWindows}, updated.AllowedClientOS)

		// Updating with empty slice clears back to [].
		empty := []string{}
		updated, err = svc.UpdateGroup(context.Background(), 7, &UpdateGroupInput{AllowedClientOS: &empty})
		require.NoError(t, err)
		require.NotNil(t, updated.AllowedClientOS)
		require.Empty(t, updated.AllowedClientOS)
	})

	t.Run("rejects invalid OS on update with 400", func(t *testing.T) {
		existing := &Group{
			ID:              8,
			Name:            "existing",
			Platform:        PlatformOpenAI,
			Status:          StatusActive,
			RateMultiplier:  1.0,
			AllowedClientOS: []string{ClientOSMacOS},
		}
		repo := &groupRepoStubForAdmin{getByID: existing}
		svc := &adminServiceImpl{groupRepo: repo}

		bad := []string{"freebsd"}
		updated, err := svc.UpdateGroup(context.Background(), 8, &UpdateGroupInput{AllowedClientOS: &bad})
		require.Error(t, err)
		require.Nil(t, updated)
		require.Nil(t, repo.updated)
		require.Equal(t, http.StatusBadRequest, infraerrors.Code(err))
	})
}
