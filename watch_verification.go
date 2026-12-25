package main

import (
	"context"
	"errors"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/anilist"
	"github.com/crowquillx/silo-anilist-sync/silostate"
	"google.golang.org/protobuf/types/known/durationpb"
)

const siloVerifiedCapability = "anilist-silo"

func (s *server) exchangeVerifiedCredential(ctx context.Context, req *pluginv1.WatchSyncExchangeAPIKeyRequest, token string) (*pluginv1.WatchSyncCredentialResponse, error) {
	config := req.GetProviderConfig()
	silo := silostate.Config{
		BaseURL:   strings.TrimSpace(config.GetValues()["silo.base_url"]),
		APIKey:    strings.TrimSpace(config.GetSecretValues()["silo.api_key"]),
		ProfileID: strings.TrimSpace(config.GetValues()["silo.profile_id"]),
	}
	if err := silostate.NewClient(silo).ValidateProfile(ctx); err != nil {
		return &pluginv1.WatchSyncCredentialResponse{Fault: siloVerificationFault(err)}, nil
	}
	response, err := credentialResponse(ctx, token, "Bearer", anilist.TokenExpiresAt(token))
	if err != nil || response.GetFault() != nil {
		return response, err
	}
	// The host forwards connection config only during API-key exchange. Keep
	// the verified scope with the encrypted credential, never in global config.
	attrs := response.Credentials.SecretAttributes
	attrs["silo.base_url"] = silo.BaseURL
	attrs["silo.api_key"] = silo.APIKey
	attrs["silo.profile_id"] = silo.ProfileID
	return response, nil
}

// isZeroStop reports whether Silo has to say if a stop's item was watched.
func isZeroStop(auth *pluginv1.WatchSyncAuthenticatedContext, event *pluginv1.WatchSyncEvent) bool {
	return auth.GetCapabilityId() == siloVerifiedCapability &&
		event.GetOperation() == pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP &&
		event.GetPositionSeconds() == 0 && event.GetCompletionPercent() == 0 &&
		event.GetDurationSeconds() > 0 && event.GetMedia().GetMediaItemId() != ""
}

func verifyZeroStop(ctx context.Context, auth *pluginv1.WatchSyncAuthenticatedContext, event *pluginv1.WatchSyncEvent) (bool, error) {
	attrs := auth.GetCredentials().GetSecretAttributes()
	client := silostate.NewClient(silostate.Config{BaseURL: attrs["silo.base_url"], APIKey: attrs["silo.api_key"], ProfileID: attrs["silo.profile_id"]})
	return client.Played(ctx, event.GetMedia().GetMediaItemId())
}

// waitOutRefusals makes a read again while Silo refuses it for its request
// limit, after the wait Silo asks for, unless that wait ends past until.
func waitOutRefusals[T any](ctx context.Context, until time.Time, read func() (T, error)) (T, error) {
	for {
		value, err := read()
		var refused *silostate.RefusedError
		if !errors.As(err, &refused) || time.Now().Add(refused.RetryAfter).After(until) {
			return value, err
		}
		timer := time.NewTimer(refused.RetryAfter)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return value, err
		}
	}
}

func siloVerificationFault(err error) *pluginv1.WatchSyncFault {
	fault := &pluginv1.WatchSyncFault{Code: pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY, SafeMessage: "Silo watched verification failed; try again"}
	var siloErr *silostate.Error
	if !errors.As(err, &siloErr) {
		return fault
	}
	fault.SafeMessage = siloErr.Error()
	switch siloErr.Kind {
	case silostate.InvalidConfig:
		fault.Code = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST
	case silostate.InvalidCredential:
		fault.Code = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL
	case silostate.PermissionDenied:
		fault.Code = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMISSION_DENIED
	case silostate.RateLimited:
		fault.Code = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_RATE_LIMITED
		// Without a time, Silo leaves every connection of the account alone
		// for an hour. Its own limit is free again within a minute.
		fault.RetryAfter = durationpb.New(deferredRetryAfter)
	case silostate.Permanent:
		fault.Code = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT
	}
	return fault
}

func siloVerificationErrorResult(eventID string, err error) *pluginv1.WatchSyncApplyResult {
	fault := siloVerificationFault(err)
	result := &pluginv1.WatchSyncApplyResult{EventId: eventID, Fault: fault, Status: pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY}
	if fault.Code == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST || fault.Code == pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT {
		result.Status = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED
	}
	return result
}
