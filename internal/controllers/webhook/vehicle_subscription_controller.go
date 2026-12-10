package webhook

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/access"
	"github.com/DIMO-Network/vt/internal/auth"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/did"
	"github.com/DIMO-Network/vt/internal/services/configaudit"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/signals"
	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
)

var defaultPermissions = signals.DefaultPermissions

// AccessChecker says whether owner may be sent vehicle's data timestamped at,
// which takes every one of abilities. An error means there was no answer and
// is never a denial.
type AccessChecker interface {
	Check(ctx context.Context, owner, vehicleDID string, abilities []string, at time.Time) (access.Decision, error)
}

// VehicleSubscriptionController is a controller for creating, and managing vehicle subscriptions.
type VehicleSubscriptionController struct {
	access AccessChecker
	cache  WebhookCache
	repo   Repository
	audit  ConfigAudit
}

// NewVehicleSubscriptionController creates a new VehicleSubscriptionController.
func NewVehicleSubscriptionController(repo Repository, access AccessChecker, cache WebhookCache) *VehicleSubscriptionController {
	return &VehicleSubscriptionController{
		access: access,
		cache:  cache,
		repo:   repo,
		audit:  configaudit.Noop{},
	}
}

// WithAudit wires the controller to publish subscription change events.
func (v *VehicleSubscriptionController) WithAudit(a ConfigAudit) *VehicleSubscriptionController {
	if a == nil {
		a = configaudit.Noop{}
	}
	v.audit = a
	return v
}

// publishSubscriptionAudit emits a subscription change event. Best-effort.
func (v *VehicleSubscriptionController) publishSubscriptionAudit(ctx context.Context, op configaudit.Op, webhookID, assetDID, owner string) {
	if v.audit == nil {
		return
	}
	_ = v.audit.Publish(ctx, configaudit.Event{
		Op:        op,
		WebhookID: webhookID,
		AssetDID:  assetDID,
		Owner:     owner,
	})
}

// AssignVehicleToWebhook godoc
// @Summary      Assign a vehicle to a webhook
// @Description  Associates a vehicle with a specific event webhook.
// @Tags         Webhooks
// @Accept       json
// @Produce      json
// @Param        webhookId       path      string  true  "Webhook ID"
// @Param        assetDID        path      string  true  "Asset DID"
// @Success      201             {object}  GenericResponse  "Vehicle assigned"
// @Failure      400             {object}  map[string]string  "Bad request"
// @Failure      401             {object}  map[string]string  "Unauthorized"
// @Failure      500             {object}  map[string]string  "Internal server error"
// @Security     DPoPAuth
// @Router       /v1/webhooks/{webhookId}/subscribe/{assetDID} [post]
func (v *VehicleSubscriptionController) AssignVehicleToWebhook(c *fiber.Ctx) error {
	webhookID, err := getWebhookID(c)
	if err != nil {
		return err
	}
	assetDid, err := getAssetDID(c)
	if err != nil {
		return err
	}

	owner, err := getOwner(c)
	if err != nil {
		return err
	}
	trigger, err := ownerCheck(c.Context(), v.repo, webhookID, owner)
	if err != nil {
		return err
	}
	permissions := defaultPermissions
	if triggersrepo.IsSignalService(trigger.Service) {
		permissions = signals.GetSignalDefinitionOrDefault(signals.BareSignalName(trigger.MetricName), signals.NumberType).Permissions
	}

	if err := v.mayReceive(c.Context(), owner, assetDid, permissions); err != nil {
		return err
	}

	_, err = v.repo.CreateVehicleSubscription(c.Context(), assetDid, webhookID)
	if err != nil {
		return fmt.Errorf("failed to assign vehicle: %w", err)
	}

	v.cache.ScheduleRefresh(c.Context())
	v.publishSubscriptionAudit(c.Context(), configaudit.OpSubscribeVehicle, webhookID, assetDid, owner)
	return c.Status(http.StatusCreated).JSON(GenericResponse{Message: "Vehicle assigned successfully"})
}

// SubscribeVehiclesFromList godoc
// @Summary      Assign multiple vehicles to a webhook from a list
// @Description  Subscribes each assetDID to the webhook.
// @Tags         Webhooks
// @Accept       json
// @Produce      json
// @Param        webhookId  path  string  true  "Webhook ID"
// @Success      201        {object}  GenericResponse  "Count of subscribed vehicles"
// @Failure      400        {object}  map[string]string  "Bad request"
// @Failure      401        {object}  map[string]string  "Unauthorized"
// @Failure      500        {object}  map[string]string  "Internal server error"
// @Security     DPoPAuth
// @Router       /v1/webhooks/{webhookId}/subscribe/list [post]
func (v *VehicleSubscriptionController) SubscribeVehiclesFromList(c *fiber.Ctx) error {
	webhookID, err := getWebhookID(c)
	if err != nil {
		return err
	}
	owner, err := getOwner(c)
	if err != nil {
		return err
	}

	var req VehicleListRequest
	if err := c.BodyParser(&req); err != nil {
		return richerrors.Error{
			ExternalMsg: "Invalid request body",
			Err:         err,
			Code:        http.StatusBadRequest,
		}
	}

	trigger, err := ownerCheck(c.Context(), v.repo, webhookID, owner)
	if err != nil {
		return err
	}
	permissions := defaultPermissions
	if triggersrepo.IsSignalService(trigger.Service) {
		permissions = signals.GetSignalDefinitionOrDefault(signals.BareSignalName(trigger.MetricName), signals.NumberType).Permissions
	}

	return v.subscribeMultipleVehiclesToWebhook(c, webhookID, owner, req.AssetDIDs, permissions)
}

// UnsubscribeVehiclesFromList godoc
// @Summary      Unsubscribe multiple vehicles from a webhook using a list
// @Description  Unsubscribes each assetDID from the webhook.
// @Tags         Webhooks
// @Accept       json
// @Produce      json
// @Param        webhookId  path  string  true  "Webhook ID"
// @Success      200        {object}  GenericResponse  "Count of unsubscribed vehicles"
// @Failure      400        {object}  map[string]string  "Bad request"
// @Failure      401        {object}  map[string]string  "Unauthorized"
// @Failure      500        {object}  map[string]string  "Internal server error"
// @Security     DPoPAuth
// @Router       /v1/webhooks/{webhookId}/unsubscribe/list [delete]
func (v *VehicleSubscriptionController) UnsubscribeVehiclesFromList(c *fiber.Ctx) error {
	webhookID, err := getWebhookID(c)
	if err != nil {
		return err
	}
	owner, err := getOwner(c)
	if err != nil {
		return err
	}
	_, err = ownerCheck(c.Context(), v.repo, webhookID, owner)
	if err != nil {
		return err
	}

	var req VehicleListRequest
	if err := c.BodyParser(&req); err != nil {
		return richerrors.Error{
			ExternalMsg: "Invalid request body",
			Err:         err,
			Code:        http.StatusBadRequest,
		}
	}

	var failedUnSubscriptions []FailedSubscription

	for _, assetDid := range req.AssetDIDs {
		_, err := v.repo.DeleteVehicleSubscription(c.Context(), webhookID, assetDid)
		if err != nil {
			errMsg := "failed to unsubscribe asset"
			if richErr, ok := richerrors.AsRichError(err); ok {
				errMsg = richErr.ExternalMsg
			}
			failedUnSubscriptions = append(failedUnSubscriptions, FailedSubscription{
				AssetDid: assetDid,
				Message:  errMsg,
			})
		}
	}

	if len(failedUnSubscriptions) > 0 {
		return c.JSON(FailedSubscriptionResponse{FailedSubscriptions: failedUnSubscriptions})
	}
	v.cache.ScheduleRefresh(c.Context())
	return c.JSON(GenericResponse{Message: fmt.Sprintf("Unsubscribed %d assets", len(req.AssetDIDs)-len(failedUnSubscriptions))})

}

// RemoveVehicleFromWebhook godoc
// @Summary      Unsubscribe a vehicle from a webhook
// @Description  Removes a vehicle's subscription.
// @Tags         Webhooks
// @Produce      json
// @Param        webhookId       path  string  true  "Webhook ID"
// @Param        assetDID  path  string  true  "Asset DID"
// @Success      200             {object}  GenericResponse  "Vehicle removed"
// @Failure      400             {object}  map[string]string  "Bad request"
// @Failure      401             {object}  map[string]string  "Unauthorized"
// @Failure      500             {object}  map[string]string  "Internal server error"
// @Security     DPoPAuth
// @Router       /v1/webhooks/{webhookId}/unsubscribe/{assetDID} [delete]
func (v *VehicleSubscriptionController) RemoveVehicleFromWebhook(c *fiber.Ctx) error {
	webhookID, err := getWebhookID(c)
	if err != nil {
		return err
	}
	assetDid, err := getAssetDID(c)
	if err != nil {
		return err
	}
	owner, err := getOwner(c)
	if err != nil {
		return err
	}
	_, err = ownerCheck(c.Context(), v.repo, webhookID, owner)
	if err != nil {
		return err
	}

	_, err = v.repo.DeleteVehicleSubscription(c.Context(), webhookID, assetDid)
	if err != nil {
		return richerrors.Error{ExternalMsg: "Failed to unsubscribe", Err: err, Code: http.StatusInternalServerError}
	}
	v.cache.ScheduleRefresh(c.Context())
	v.publishSubscriptionAudit(c.Context(), configaudit.OpUnsubscribeVehicle, webhookID, assetDid, owner)
	return c.JSON(GenericResponse{Message: "Vehicle unsubscribed successfully"})
}

// UnsubscribeAllVehiclesFromWebhook godoc
// @Summary      Unsubscribe all shared vehicles
// @Description  Removes every shared vehicle subscription for this webhook.
// @Tags         Webhooks
// @Produce      json
// @Param        webhookId  path  string  true  "Webhook ID"
// @Success      200        {object}  GenericResponse  "Count of unsubscribed vehicles"
// @Failure      400        {object}  map[string]string  "Bad request"
// @Failure      401        {object}  map[string]string  "Unauthorized"
// @Failure      500        {object}  map[string]string  "Internal server error"
// @Security     DPoPAuth
// @Router       /v1/webhooks/{webhookId}/unsubscribe/all [delete]
func (v *VehicleSubscriptionController) UnsubscribeAllVehiclesFromWebhook(c *fiber.Ctx) error {
	webhookID, err := getWebhookID(c)
	if err != nil {
		return err
	}
	owner, err := getOwner(c)
	if err != nil {
		return err
	}
	_, err = ownerCheck(c.Context(), v.repo, webhookID, owner)
	if err != nil {
		return err
	}

	res, err := v.repo.DeleteAllVehicleSubscriptionsForTrigger(c.Context(), webhookID)
	if err != nil {
		return fmt.Errorf("failed to unsubscribe all vehicles: %w", err)
	}
	v.cache.ScheduleRefresh(c.Context())
	return c.JSON(GenericResponse{Message: fmt.Sprintf("Unsubscribed %d vehicles", res)})
}

// ListSubscriptions godoc
// @Summary      List subscriptions for a vehicle
// @Description  Retrieves all webhook subscriptions for a given vehicle.
// @Tags         Webhooks
// @Produce      json
// @Param        assetDID path string true "Asset DID"
// @Success      200            {array}   SubscriptionView
// @Failure      401            {object}  map[string]string  "Unauthorized"
// @Failure      500            {object}  map[string]string  "Internal server error"
// @Security     DPoPAuth
// @Router       /v1/webhooks/vehicles/{assetDID} [get]
func (v *VehicleSubscriptionController) ListSubscriptions(c *fiber.Ctx) error {
	assetDid, err := getAssetDID(c)
	if err != nil {
		return err
	}
	owner, err := getOwner(c)
	if err != nil {
		return err
	}

	subs, err := v.repo.GetVehicleSubscriptionsByVehicleAndOwner(c.Context(), assetDid, owner)
	if err != nil {
		return fmt.Errorf("failed to fetch subscriptions: %w", err)
	}

	out := make([]SubscriptionView, 0, len(subs))
	for _, s := range subs {
		desc := ""
		if s.R != nil && s.R.Trigger != nil {
			desc = s.R.Trigger.Description.String
		}
		out = append(out, SubscriptionView{
			WebhookID:   s.TriggerID,
			AssetDid:    s.AssetDid,
			CreatedAt:   s.CreatedAt,
			Description: desc,
		})
	}
	return c.JSON(out)
}

// ListVehiclesForWebhook godoc
// @Summary      List all vehicles subscribed to a webhook
// @Description  Returns every vehicle currently subscribed.
// @Tags         Webhooks
// @Produce      json
// @Param        webhookId  path  string  true  "Webhook ID"
// @Success      200        {array}   string
// @Failure      401        {object}  map[string]string  "Unauthorized"
// @Failure      500        {object}  map[string]string  "Internal server error"
// @Security     DPoPAuth
// @Router       /v1/webhooks/{webhookId} [get]
func (v *VehicleSubscriptionController) ListVehiclesForWebhook(c *fiber.Ctx) error {
	webhookID, err := getWebhookID(c)
	if err != nil {
		return err
	}
	owner, err := getOwner(c)
	if err != nil {
		return err
	}

	_, err = ownerCheck(c.Context(), v.repo, webhookID, owner)
	if err != nil {
		return err
	}

	subs, err := v.repo.GetVehicleSubscriptionsByTriggerID(c.Context(), webhookID)
	if err != nil {
		return fmt.Errorf("failed to get vehicle subscriptions: %w", err)
	}

	assetDIDs := make([]string, len(subs))
	for i, s := range subs {
		assetDIDs[i] = s.AssetDid
	}
	return c.JSON(assetDIDs)
}

func (v *VehicleSubscriptionController) subscribeMultipleVehiclesToWebhook(c *fiber.Ctx, webhookID string, owner string, assetDIDs []string, permissions []string) error {
	for _, assetDid := range assetDIDs {
		if !did.Valid(assetDid) {
			return richerrors.Error{
				ExternalMsg: fmt.Sprintf("Invalid asset DID %q", assetDid),
				Code:        http.StatusBadRequest,
			}
		}
	}
	for _, assetDid := range assetDIDs {
		if err := v.mayReceive(c.Context(), owner, assetDid, permissions); err != nil {
			return err
		}
	}

	var failedSubscriptions []FailedSubscription

	for _, assetDid := range assetDIDs {
		_, err := v.repo.CreateVehicleSubscription(c.Context(), assetDid, webhookID)
		if err != nil {
			errMsg := "failed to subscribe asset"
			if richErr, ok := richerrors.AsRichError(err); ok {
				errMsg = richErr.ExternalMsg
			}
			failedSubscriptions = append(failedSubscriptions, FailedSubscription{
				AssetDid: assetDid,
				Message:  errMsg,
			})
		}
	}

	if len(failedSubscriptions) > 0 {
		return c.JSON(FailedSubscriptionResponse{FailedSubscriptions: failedSubscriptions})
	}
	v.cache.ScheduleRefresh(c.Context())
	return c.JSON(GenericResponse{Message: fmt.Sprintf("Subscribed %d assets", len(assetDIDs)-len(failedSubscriptions))})
}

// mayReceive answers a subscription request: nil when a grant gives owner
// every one of abilities over the vehicle's data as of now, and the error to
// return otherwise. Later data is checked again as it arrives.
func (v *VehicleSubscriptionController) mayReceive(ctx context.Context, owner, assetDid string, abilities []string) error {
	decision, err := v.access.Check(ctx, owner, assetDid, abilities, time.Now())
	if err != nil {
		return richerrors.Error{
			ExternalMsg: "Failed to validate permissions for asset " + assetDid,
			Err:         err,
			Code:        http.StatusInternalServerError,
		}
	}
	if decision != access.Allowed {
		return richerrors.Error{
			ExternalMsg: "Insufficient permissions for asset " + assetDid,
			Err:         fmt.Errorf("%s holds no grant for %v over %s now (%s)", owner, abilities, assetDid, decision),
			Code:        http.StatusForbidden,
		}
	}
	return nil
}

func ownerCheck(ctx context.Context, repo Repository, webhookID string, owner string) (*models.Trigger, error) {
	if uuid.Validate(webhookID) != nil {
		return nil, richerrors.Error{
			ExternalMsg: "Invalid webhook id",
			Err:         fmt.Errorf("invalid webhook Id is not a valid uuid '%s'", webhookID),
			Code:        http.StatusBadRequest,
		}
	}
	trigger, err := repo.GetTriggerByIDAndOwner(ctx, webhookID, owner)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, richerrors.Error{
				ExternalMsg: "Webhook not found",
				Code:        fiber.StatusNotFound,
			}
		}
		return nil, richerrors.Error{
			ExternalMsg: "Failed to fetch webhook",
			Err:         err,
			Code:        fiber.StatusInternalServerError,
		}
	}
	if trigger.OwnerDid != owner {
		return nil, richerrors.Error{
			ExternalMsg: "Webhook not found",
			Err:         fmt.Errorf("%s is not the owner of webhook %s", owner, webhookID),
			Code:        fiber.StatusNotFound,
		}
	}
	return trigger, nil
}

func getAssetDID(c *fiber.Ctx) (string, error) {
	assetDidStr := c.Params("assetDID")
	if assetDidStr == "" {
		return "", richerrors.Error{
			ExternalMsg: "Asset DID path parameter can not be empty",
			Code:        http.StatusBadRequest,
		}
	}

	assetDidStr, err := url.PathUnescape(assetDidStr)
	if err != nil {
		return "", richerrors.Error{
			ExternalMsg: fmt.Sprintf("Invalid asset DID format: %s", err),
			Err:         fmt.Errorf("invalid asset DID: %w", err),
			Code:        http.StatusBadRequest}
	}
	if !did.Valid(assetDidStr) {
		return "", richerrors.Error{
			ExternalMsg: "Invalid asset DID format",
			Err:         fmt.Errorf("invalid asset DID %q", assetDidStr),
			Code:        http.StatusBadRequest}
	}
	return assetDidStr, nil
}

// getOwner returns the DID the request was authenticated as: the owner of
// every webhook it may touch.
func getOwner(c *fiber.Ctx) (string, error) {
	return auth.Caller(c)
}

func getWebhookID(c *fiber.Ctx) (string, error) {
	webhookID := c.Params("webhookId")
	if webhookID == "" {
		return "", richerrors.Error{
			ExternalMsg: "Webhook ID path parameter can not be empty",
			Code:        http.StatusBadRequest,
		}
	}
	if uuid.Validate(webhookID) != nil {
		return "", richerrors.Error{
			ExternalMsg: "Invalid webhook id",
			Err:         fmt.Errorf("invalid webhook Id is not a valid uuid '%s'", webhookID),
			Code:        http.StatusBadRequest,
		}
	}
	return webhookID, nil
}
