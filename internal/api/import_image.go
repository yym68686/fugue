package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

type importImageRequest struct {
	TenantID          string                               `json:"tenant_id"`
	ProjectID         string                               `json:"project_id"`
	Project           *importProjectRequest                `json:"project,omitempty"`
	ImageRef          string                               `json:"image_ref"`
	Name              string                               `json:"name"`
	Description       string                               `json:"description"`
	RuntimeID         string                               `json:"runtime_id"`
	Replicas          int                                  `json:"replicas"`
	NetworkMode       string                               `json:"network_mode"`
	ServicePort       int                                  `json:"service_port"`
	Env               map[string]string                    `json:"env"`
	ConfigContent     string                               `json:"config_content"`
	Files             []model.AppFile                      `json:"files"`
	StartupCommand    *string                              `json:"startup_command,omitempty"`
	NetworkPolicy     *model.AppNetworkPolicySpec          `json:"network_policy,omitempty"`
	GeneratedEnv      map[string]model.AppGeneratedEnvSpec `json:"generated_env,omitempty"`
	PersistentStorage *model.AppPersistentStorageSpec      `json:"persistent_storage,omitempty"`
	Postgres          *model.AppPostgresSpec               `json:"postgres"`
}

func (s *Server) handleImportImageApp(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && (!principal.HasScope("app.write") || !principal.HasScope("app.deploy")) {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write or app.deploy scope")
		return
	}

	var req importImageRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if principal.ActorType == model.ActorTypeWorkload && !model.AppPersistentStorageIsolatedForChildCreation(req.PersistentStorage) {
		httpx.WriteError(w, http.StatusForbidden, "workload child storage must use a new app-owned claim")
		return
	}
	if !allowPostgresResourceOverrides(w, principal, req.Postgres) {
		return
	}
	if strings.TrimSpace(req.ProjectID) != "" && req.Project != nil {
		httpx.WriteError(w, http.StatusBadRequest, "project_id and project are mutually exclusive")
		return
	}
	if strings.TrimSpace(principal.ProjectID) != "" {
		if req.Project != nil {
			httpx.WriteError(w, http.StatusForbidden, "workload credentials cannot create projects")
			return
		}
		req.ProjectID = projectIDForPrincipal(principal, req.ProjectID)
		if req.ProjectID != principal.ProjectID {
			httpx.WriteError(w, http.StatusForbidden, "cannot create app for another project")
			return
		}
	}

	tenantID, ok := s.resolveTenantID(principal, req.TenantID)
	if !ok {
		httpx.WriteError(w, http.StatusForbidden, "cannot create app for another tenant")
		return
	}
	// A workspace runs external images directly, including stateless services, via the same
	// deployment path as a source-free app. Mirroring would create an
	// unbounded registry commitment after the account capacity was sold.
	direct := req.PersistentStorage.AccountStorage()
	if !direct && principal.ActorType != model.ActorTypeWorkload {
		enrolled, err := s.store.HasAccountStorage(r.Context(), tenantID)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		direct = enrolled
	}
	if direct && s.registryRefFromRuntimeImageRef(req.ImageRef) != "" {
		httpx.WriteError(w, http.StatusBadRequest, "workspace storage requires an external image without managed retention")
		return
	}
	if !direct && strings.TrimSpace(s.registryPushBase) == "" {
		httpx.WriteError(w, http.StatusInternalServerError, "internal registry is not configured")
		return
	}

	source, err := buildQueuedImageSource(req.ImageRef, "", "")
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}

	replicas := req.Replicas
	if replicas <= 0 {
		replicas = 1
	}
	runtimeID := strings.TrimSpace(req.RuntimeID)
	networkMode, err := resolveImportNetworkMode(req.NetworkMode)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(s.appBaseDomain) == "" && networkMode == "" {
		httpx.WriteError(w, http.StatusInternalServerError, "app base domain is not configured")
		return
	}

	description := strings.TrimSpace(req.Description)
	if description == "" {
		description = fmt.Sprintf("Imported from image %s", strings.TrimSpace(req.ImageRef))
	}

	baseName := strings.TrimSpace(req.Name)
	if baseName == "" {
		baseName = imageImportBaseName(req.ImageRef)
	}
	baseName = normalizeImportBaseName(baseName)
	if baseName == "" {
		baseName = "app"
	}

	project, _, err := s.resolveImportProjectFields(tenantID, req.ProjectID, req.Project)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !principalAllowsProject(principal, project) {
		httpx.WriteError(w, http.StatusForbidden, "cannot create app for another project")
		return
	}

	var cleanupProject *model.Project
	if req.Project != nil && strings.TrimSpace(req.ProjectID) == "" {
		projectCopy := project
		cleanupProject = &projectCopy
	}
	cleanupApps := make([]model.App, 0, 1)
	cleanupEnabled := true
	defer func() {
		if !cleanupEnabled {
			return
		}
		if err := s.cleanupImportArtifacts(cleanupProject, cleanupApps); err != nil {
			s.log.Printf("cleanup failed after image import error for tenant=%s image=%s: %v", tenantID, strings.TrimSpace(req.ImageRef), err)
		}
	}()

	var app model.App
	for attempt := 0; attempt < 8; attempt++ {
		candidateName, candidateHost := buildImportIdentity(baseName, s.appBaseDomain, attempt)
		if s.isReservedAppHostname(candidateHost) {
			continue
		}

		spec, err := s.buildImportedAppSpec(
			"",
			candidateName,
			"",
			runtimeID,
			replicas,
			effectiveImportServicePort(req.ServicePort, 0),
			req.ConfigContent,
			req.Files,
			req.PersistentStorage,
			req.Postgres,
			req.Env,
		)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		if !acceptStorageReservation(w, principal, nil, spec.PersistentStorage) {
			return
		}
		applyStartupCommand(&spec, req.StartupCommand)
		applyImportedNetworkMode(&spec, networkMode)
		applyImportedNetworkPolicy(&spec, req.NetworkPolicy)
		applyImportedGeneratedEnv(&spec, req.GeneratedEnv)
		route := model.AppRoute{}
		if model.AppManagedRouteEnabled(spec) {
			route = model.AppRoute{
				Hostname:    candidateHost,
				BaseDomain:  s.appBaseDomain,
				PublicURL:   "https://" + candidateHost,
				ServicePort: firstServicePort(spec),
			}
		}
		if direct {
			spec.Image = source.ImageRef
			app, err = s.store.CreateAppWithRoute(tenantID, project.ID, candidateName, description, spec, route)
		} else if principal.ActorType == model.ActorTypeWorkload {
			app, err = s.store.CreateImportedWorkloadChild(principal, tenantID, project.ID, candidateName, description, spec, source, route)
		} else {
			app, err = s.store.CreateImportedApp(tenantID, project.ID, candidateName, description, spec, source, route)
		}
		if err == nil {
			cleanupApps = append(cleanupApps, app)
			break
		}
		if !errors.Is(err, store.ErrConflict) {
			s.writeStoreError(w, err)
			return
		}
	}
	if app.ID == "" {
		httpx.WriteError(w, http.StatusConflict, "could not allocate a unique app name")
		return
	}

	spec := cloneAppSpec(app.Spec)
	operation := model.Operation{
		TenantID:            tenantID,
		Type:                model.OperationTypeImport,
		RequestedByType:     principal.ActorType,
		RequestedByID:       principal.ActorID,
		AppID:               app.ID,
		DesiredSpec:         &spec,
		DesiredSource:       model.CloneAppSource(app.Source),
		DesiredOriginSource: model.CloneAppSource(app.Source),
	}
	if direct {
		operation.Type = model.OperationTypeDeploy
	}
	op, err := s.store.CreateOperation(operation)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	s.appendAudit(principal, "app.import_image", "app", app.ID, app.TenantID, map[string]string{
		"image_ref": source.ImageRef,
	})
	cleanupEnabled = false
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{
		"app":       appViewForPrincipal(principal, app),
		"operation": operationViewForPrincipal(principal, op),
	})
}

func buildQueuedImageSource(imageRef, imageNameSuffix, composeService string) (model.AppSource, error) {
	imageRef = strings.TrimSpace(imageRef)
	if imageRef == "" {
		return model.AppSource{}, fmt.Errorf("image_ref is required")
	}
	return model.AppSource{
		Type:            model.AppSourceTypeDockerImage,
		ImageRef:        imageRef,
		ImageNameSuffix: strings.TrimSpace(imageNameSuffix),
		ComposeService:  strings.TrimSpace(composeService),
	}, nil
}

func imageImportBaseName(imageRef string) string {
	imageRef = strings.TrimSpace(imageRef)
	if imageRef == "" {
		return ""
	}
	if idx := strings.Index(imageRef, "@"); idx >= 0 {
		imageRef = imageRef[:idx]
	}
	lastSegment := imageRef
	if idx := strings.LastIndex(lastSegment, "/"); idx >= 0 {
		lastSegment = lastSegment[idx+1:]
	}
	if idx := strings.Index(lastSegment, ":"); idx >= 0 {
		lastSegment = lastSegment[:idx]
	}
	return lastSegment
}
