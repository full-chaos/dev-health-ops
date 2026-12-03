package membershipreads_test

// authTableLedger is the checked-in census table (CHAOS-10867); its layout is described in its own header lines.
const authTableLedger = `# CHAOS-10867 census: every SQL statement go-api (internal/api, internal/apiservice, production code) holds on the auth tables
# users, memberships, org_invites, organizations, impersonation_sessions, auth.sessions.
# Columns: file, function, op, table, columns, count.
#   op        SELECT | INSERT | UPDATE | DELETE; NAME = a string that is exactly a table name (a name list, a column-less call such as CopyFrom);
#             DYNAMIC-<op> = a statement whose table name arrives at run time (the table is "(dynamic)").
#   columns   INSERT / UPDATE: the columns the statement sets (exact). SELECT: the columns it reads from the table (alias.column, or the
#             select list when the table is alone in the string); "?" = the string holds no select list (it is joined to the rest at run
#             time) or the read is joined; "-" = no column (EXISTS, count, a name, a DELETE).
#   count     the number of such statements in that function; a new statement in a listed function moves it.
# A new row or a moved count fails TestGoAPIAuthTableStatementsAreListed. Adding a write row is a design decision (CHAOS-10867):
# the rows with op INSERT, UPDATE, DELETE and DYNAMIC-* are the direct writes of go-api on the auth tables.
internal/api/billing/entitlements.go	handlers.entitlementAccess	SELECT	memberships	-	1
internal/api/billing/entitlements.go	handlers.entitlementAccessSQL	SELECT	users	?	1
internal/api/billing/entitlements.go	handlers.orgEntitlements	NAME	users	-	1
internal/api/billing/entitlements.go	handlers.orgEntitlements	SELECT	organizations	tier	1
internal/api/billing/invoicewebhook.go	handlers.invoiceEvent	SELECT	organizations	-	1
internal/api/billing/orgname.go	handlers.orgName	SELECT	organizations	name	1
internal/api/billing/refundwebhook.go	handlers.upsertStripeRefund	SELECT	organizations	-	1
internal/api/billing/subscription.go	handlers.syncOrgLicense	SELECT	organizations	managed_by,tier	1
internal/api/billing/subscription.go	handlers.syncOrgLicense	UPDATE	organizations	tier,updated_at	1
internal/api/billing/subscription.go	handlers.upsertSubscription	DYNAMIC-UPDATE	(dynamic)	-	1
internal/api/billing/subscription.go	handlers.upsertSubscription	SELECT	organizations	-	1
internal/api/billing/subscriptionhooks.go	handlers.orgTier	SELECT	organizations	tier	1
internal/api/billing/subscriptionhooks.go	handlers.revokeLicense	SELECT	organizations	managed_by	1
internal/api/billing/subscriptionhooks.go	handlers.revokeLicense	UPDATE	organizations	tier,updated_at	1
internal/api/billing/subscriptions.go	handlers.resolveOrg	SELECT	memberships	-	1
internal/api/billing/subscriptions.go	handlers.servedOrgWriteRefusal	SELECT	memberships	role	1
internal/api/billing/webhook.go	handlers.persistLicense	SELECT	organizations	managed_by,tier	1
internal/api/billing/webhook.go	handlers.persistLicense	UPDATE	organizations	tier,updated_at	1
internal/api/integrationsadmin/artifact_exclude.go	keepArtifactExcludeAndDecode	DYNAMIC-UPDATE	(dynamic)	-	1
internal/api/licensing/featureflag.go	ResolveOrgTier	SELECT	organizations	tier	1
internal/api/licensing/orgfeature.go	OrgHasFeature	SELECT	organizations	tier	1
internal/api/licensing/processlicense/verify.go	validateLimits	NAME	users	-	1
internal/api/licensing/sign.go	SignLicense	NAME	users	-	1
internal/api/licensing/store.go	LoadState	SELECT	organizations	id,tier	1
internal/api/licensing/tierlimits.go	LoadTierLimitInputs	SELECT	organizations	tier	1
internal/api/orgs/entitlements_data.go	LoadRows	SELECT	organizations	tier	1
internal/api/orgs/orgs.go	handlers.entitlements	SELECT	organizations	id,tier	1
internal/api/orgs/orgs.go	handlers.loadOrg	SELECT	organizations	description,id,is_active,name,slug,tier	1
internal/api/orgs/orgs.go	handlers.updateOwnOrg	SELECT	memberships	role	1
internal/api/orgs/orgs.go	handlers.updateOwnOrg	UPDATE	organizations	description,name,updated_at	1
internal/api/policy/legacycounters.go	const kindReadImpersonation	NAME	impersonation_sessions	-	1
internal/api/policy/legacycounters.go	const kindReadMemberships	NAME	memberships	-	1
internal/api/policy/legacycounters.go	const kindReadUsers	NAME	users	-	1
internal/api/policy/store.go	PGStore.ActiveImpersonation	SELECT	impersonation_sessions	admin_user_id,ended_at,expires_at,id,target_org_id,target_role,target_user_id	1
internal/api/policy/store.go	PGStore.ActiveImpersonation	SELECT	users	email,id	1
internal/api/policy/store.go	PGStore.accessUserSQL	SELECT	users	email,full_name,token_version,username	1
internal/api/policy/store.go	PGStore.userStateSQL	SELECT	users	token_version	1
internal/api/policy/store.go	const membershipSQL	SELECT	memberships	org_id,role,user_id	1
internal/api/policy/store.go	const membershipSQL	SELECT	organizations	id,is_active	1
internal/api/policy/store.go	const orgMembershipSQL	SELECT	memberships	?	1
internal/api/policy/store.go	const orgMembershipSQL	SELECT	organizations	id,is_active	1
internal/api/session/activity.go	handlers.chooseMembership	NAME	memberships	-	1
internal/api/session/changepassword.go	handlers.changePassword	SELECT	users	-	1
internal/api/session/changepassword.go	handlers.changePassword	UPDATE	users	password_hash,token_version,updated_at	1
internal/api/session/invites.go	handlers.acceptInvite	SELECT	memberships	-	1
internal/api/session/invites.go	handlers.acceptInvite	SELECT	org_invites	expires_at,status	1
internal/api/session/invites.go	handlers.acceptInvite	SELECT	users	-	1
internal/api/session/invites.go	handlers.acceptInvite	UPDATE	org_invites	accepted_at,status,updated_at	1
internal/api/session/invites.go	handlers.onboard	SELECT	memberships	-	1
internal/api/session/invites.go	handlers.validateInvite	SELECT	org_invites	email,expires_at,id,invited_by_id,org_id,role,status	1
internal/api/session/invites.go	organizationName	SELECT	organizations	name	1
internal/api/session/invites_provision.go	handlers.joinInAuth	SELECT	memberships	-	1
internal/api/session/invites_provision.go	handlers.onboardInAuth	SELECT	memberships	-	1
internal/api/session/login.go	handlers.loginInTx	NAME	memberships	-	1
internal/api/session/onboarding.go	handlers.buildOnboardingState	SELECT	organizations	name,onboarding_integration_skipped_at	1
internal/api/session/onboarding.go	handlers.skipIntegration	SELECT	memberships	-	1
internal/api/session/onboarding.go	handlers.skipIntegration	SELECT	organizations	onboarding_integration_skipped_at	1
internal/api/session/onboarding.go	handlers.skipIntegration	UPDATE	organizations	onboarding_integration_skipped_at,updated_at	1
internal/api/session/onboarding.go	onboardingMembership	SELECT	memberships	org_id	1
internal/api/session/register.go	insertMembership	INSERT	memberships	created_at,id,invited_by_id,joined_at,org_id,role,updated_at,user_id	1
internal/api/session/register.go	insertOrganization	INSERT	organizations	created_at,description,id,is_active,managed_by,name,onboarding_integration_skipped_at,settings,slug,stripe_customer_id,tier,updated_at	1
internal/api/session/routes.go	handlers.myOrganizations	NAME	organizations	-	1
internal/api/session/routes.go	handlers.myOrganizations	SELECT	memberships	created_at,joined_at,org_id,role,user_id	1
internal/api/session/routes.go	handlers.myOrganizations	SELECT	organizations	id,is_active,name,slug,tier	1
internal/api/session/routes.go	handlers.switchOrg	SELECT	memberships	created_at,joined_at,org_id,role,user_id	1
internal/api/session/routes.go	handlers.switchOrg	SELECT	organizations	id,is_active	1
internal/api/session/routes.go	handlers.switchOrg	SELECT	users	id,is_active	1
internal/api/session/social.go	handlers.createSocialUser	INSERT	users	auth_provider,auth_provider_id,avatar_url,created_at,email,full_name,id,is_active,is_verified,last_login_at,password_hash,token_version,updated_at,username	1
internal/api/session/store.go	firstMembership	SELECT	memberships	created_at,joined_at,org_id,role	1
internal/api/session/store.go	firstMembershipOrg	SELECT	memberships	org_id	1
internal/api/session/store.go	handlers.userByEmail	SELECT	users	?	1
internal/api/session/store.go	handlers.userByID	SELECT	users	?	1
internal/api/session/store.go	handlers.userByProvider	SELECT	users	auth_provider,auth_provider_id	1
internal/api/session/store.go	membershipRole	SELECT	memberships	role	1
internal/api/session/store.go	orderedMemberships	SELECT	memberships	created_at,joined_at,org_id,role	1
internal/api/session/store.go	organizationExists	SELECT	organizations	id	1
internal/api/session/store.go	touchLastLogin	UPDATE	users	last_login_at,updated_at	1
internal/api/session/tokens.go	orgGone	SELECT	organizations	-	1
internal/api/sso/providers_proxy.go	handlers.updateProvider	DYNAMIC-UPDATE	(dynamic)	-	1
internal/api/syncadmin/backfill_detail.go	const rowsPerDayQuery	DYNAMIC-SELECT	(dynamic)	-	1
internal/api/syncadmin/backfill_detail.go	rowsPerDayStatement	DYNAMIC-SELECT	(dynamic)	-	1
internal/api/syncadmin/update_config.go	handlers.writeGitHubRuntimeOptions	DYNAMIC-UPDATE	(dynamic)	-	1
internal/api/telemetry/report.go	handlers.recordHeartbeat	SELECT	organizations	id	1
internal/api/telemetry/report.go	usageStats	SELECT	organizations	?	2
internal/api/telemetry/report.go	usageStats	SELECT	organizations	id,tier	1
internal/api/telemetry/report.go	usageStats	SELECT	users	?	2
internal/apiservice/acr/store.go	organizationActive	SELECT	organizations	is_active	1
internal/apiservice/acr/store.go	organizationExists	SELECT	organizations	-	1
internal/apiservice/admin/auditlogs.go	const auditLogFrom	SELECT	memberships	org_id,user_id	1
internal/apiservice/admin/auditlogs.go	const auditLogFrom	SELECT	organizations	id	1
internal/apiservice/admin/auditlogs.go	const auditLogFrom	SELECT	users	id	2
internal/apiservice/admin/auditlogs.go	handlers.getAuditLog	SELECT	memberships	org_id,user_id	1
internal/apiservice/admin/auditlogs.go	handlers.getAuditLog	SELECT	organizations	id,name	1
internal/apiservice/admin/auditlogs.go	handlers.getAuditLog	SELECT	users	full_name,id	2
internal/apiservice/admin/auditlogs.go	handlers.getResourceAuditHistory	SELECT	memberships	org_id,user_id	1
internal/apiservice/admin/auditlogs.go	handlers.getResourceAuditHistory	SELECT	organizations	id,name	1
internal/apiservice/admin/auditlogs.go	handlers.getResourceAuditHistory	SELECT	users	full_name,id	2
internal/apiservice/admin/auditlogs.go	handlers.getUserAuditActivity	SELECT	memberships	org_id,user_id	1
internal/apiservice/admin/auditlogs.go	handlers.getUserAuditActivity	SELECT	organizations	id,name	1
internal/apiservice/admin/auditlogs.go	handlers.getUserAuditActivity	SELECT	users	full_name,id	2
internal/apiservice/admin/auditlogs.go	pgStore.auditPage	SELECT	memberships	org_id,user_id	1
internal/apiservice/admin/auditlogs.go	pgStore.auditPage	SELECT	organizations	id,name	1
internal/apiservice/admin/auditlogs.go	pgStore.auditPage	SELECT	users	full_name,id	2
internal/apiservice/admin/guards.go	pgStore.membershipRole	SELECT	memberships	role	1
internal/apiservice/admin/guards.go	pgStore.targetsSuperuserSQL	SELECT	users	?	1
internal/apiservice/admin/guards.go	pgStore.userHasMembership	SELECT	memberships	-	1
internal/apiservice/admin/guards.go	superuserTx.keyShare	SELECT	users	-	1
internal/apiservice/admin/invites.go	handlers.createInvite	INSERT	org_invites	created_at,email,expires_at,id,invited_by_id,org_id,role,status,token_hash,updated_at	1
internal/apiservice/admin/invites.go	handlers.createInvite	SELECT	org_invites	-	1
internal/apiservice/admin/invites.go	pgStore.inviterIdentity	SELECT	users	email,full_name	1
internal/apiservice/admin/llmsettings.go	handlers.byoLLMAccessOrg	SELECT	organizations	id	1
internal/apiservice/admin/operator.go	Operator.DeleteUser	SELECT	memberships	-	1
internal/apiservice/admin/operator.go	Operator.DeleteUser	SELECT	users	-	1
internal/apiservice/admin/org_acr_revoke.go	handlers.revokeACRBeforeDelete	UPDATE	organizations	is_active,updated_at	1
internal/apiservice/admin/orgdeletion.go	const orgDeletionMembershipCountSQL	SELECT	memberships	-	1
internal/apiservice/admin/orgdeletion.go	deletionTarget.countSQL	DYNAMIC-SELECT	(dynamic)	-	1
internal/apiservice/admin/orgdeletion.go	deletionTarget.deleteSQL	DYNAMIC-DELETE	(dynamic)	-	1
internal/apiservice/admin/orgdeletion.go	handlers.orgDeletionPurgePostgres	NAME	memberships	-	1
internal/apiservice/admin/orgdeletion.go	handlers.orgDeletionPurgePostgres	NAME	organizations	-	1
internal/apiservice/admin/orgdeletion.go	var orgDeletionLockSQL	DYNAMIC-UPDATE	(dynamic)	-	1
internal/apiservice/admin/orgdeletion.go	var orgDeletionLockSQL	SELECT	memberships	-	1
internal/apiservice/admin/orgdeletion.go	var orgDeletionLockSQL	SELECT	org_invites	-	1
internal/apiservice/admin/orgdeletion.go	var orgDeletionLockSQL	SELECT	organizations	-	1
internal/apiservice/admin/orgdeletion.go	var orgDeletionReducedLockSQL	DYNAMIC-UPDATE	(dynamic)	-	1
internal/apiservice/admin/orgdeletion.go	var orgDeletionReducedLockSQL	SELECT	organizations	-	1
internal/apiservice/admin/orgdeletion_record.go	handlers.orgDeletionPostgresRecordArgs	NAME	organizations	-	1
internal/apiservice/admin/orgdeletion_targets.go	var orgDeletionTargets	NAME	impersonation_sessions	-	1
internal/apiservice/admin/orgdeletion_targets.go	var orgDeletionTargets	NAME	memberships	-	1
internal/apiservice/admin/orgdeletion_targets.go	var orgDeletionTargets	NAME	org_invites	-	1
internal/apiservice/admin/orgdeletion_targets.go	var orgDeletionTargets	NAME	organizations	-	1
internal/apiservice/admin/orgs_provision.go	pgStore.inviteByID	SELECT	org_invites	accepted_at,created_at,email,expires_at,id,invited_by_id,org_id,role,status,updated_at	1
internal/apiservice/admin/orgs_provision.go	pgStore.isSuperuserSQL	SELECT	users	?	1
internal/apiservice/admin/orgs_provision.go	pgStore.soleOwner	SELECT	memberships	user_id	1
internal/apiservice/admin/orgstate_reconcile.go	OrgStateReconciler.fix	SELECT	organizations	is_active	1
internal/apiservice/admin/orgstate_reconcile.go	OrgStateReconciler.fix	UPDATE	organizations	is_active,updated_at	1
internal/apiservice/admin/orgstate_reconcile.go	OrgStateReconciler.page	SELECT	organizations	id,is_active	1
internal/apiservice/admin/orgstore.go	const listMembersWithUsersQuery	SELECT	memberships	created_at,id,invited_by_id,joined_at,org_id,role,updated_at,user_id	1
internal/apiservice/admin/orgstore.go	const listMembersWithUsersQuery	SELECT	users	email,full_name,id	1
internal/apiservice/admin/orgstore.go	pgStore.currentOwner	SELECT	memberships	user_id	1
internal/apiservice/admin/orgstore.go	pgStore.insertMembershipTx	INSERT	memberships	created_at,id,invited_by_id,joined_at,org_id,role,updated_at,user_id	1
internal/apiservice/admin/orgstore.go	pgStore.insertMembershipTx	SELECT	memberships	created_at,id,invited_by_id,joined_at,org_id,role,updated_at,user_id	1
internal/apiservice/admin/orgstore.go	pgStore.insertOrganizationTx	INSERT	organizations	created_at,description,id,is_active,managed_by,name,settings,slug,tier,updated_at	1
internal/apiservice/admin/orgstore.go	pgStore.listMemberships	SELECT	memberships	created_at,id,invited_by_id,joined_at,org_id,role,updated_at,user_id	1
internal/apiservice/admin/orgstore.go	pgStore.listOrganizations	SELECT	organizations	created_at,description,id,is_active,managed_by,name,settings,slug,tier,updated_at	1
internal/apiservice/admin/orgstore.go	pgStore.membershipByOrgUser	SELECT	memberships	created_at,id,invited_by_id,joined_at,org_id,role,updated_at,user_id	1
internal/apiservice/admin/orgstore.go	pgStore.orgByID	SELECT	organizations	created_at,description,id,is_active,managed_by,name,settings,slug,tier,updated_at	1
internal/apiservice/admin/orgstore.go	pgStore.orgBySlug	SELECT	organizations	created_at,description,id,is_active,managed_by,name,settings,slug,tier,updated_at	1
internal/apiservice/admin/orgstore.go	pgStore.ownerCountLocked	SELECT	memberships	id	1
internal/apiservice/admin/orgstore.go	pgStore.removeMembership	DELETE	memberships	-	1
internal/apiservice/admin/orgstore.go	pgStore.transferOwnership	SELECT	memberships	-	1
internal/apiservice/admin/orgstore.go	pgStore.transferOwnership	SELECT	memberships	role	1
internal/apiservice/admin/orgstore.go	pgStore.transferOwnership	UPDATE	memberships	role,updated_at	2
internal/apiservice/admin/orgstore.go	pgStore.updateMembershipRole	UPDATE	memberships	role,updated_at	1
internal/apiservice/admin/orgstore.go	pgStore.updateOrganization	DYNAMIC-UPDATE	(dynamic)	-	1
internal/apiservice/admin/orgstore.go	pgStore.updateOrganization	SELECT	organizations	created_at,description,id,is_active,managed_by,name,settings,slug,tier,updated_at	1
internal/apiservice/admin/orgstore.go	pgStore.updateOrganization	UPDATE	organizations	description,is_active,managed_by,name,settings,tier,updated_at	1
internal/apiservice/admin/pagerduty.go	var pagerDutyDatasetFamilies	NAME	users	-	2
internal/apiservice/admin/pagerduty.go	var pagerDutyDatasetScopes	NAME	users	-	1
internal/apiservice/admin/platformstats.go	pgStore.platformStats	SELECT	memberships	-	1
internal/apiservice/admin/platformstats.go	pgStore.platformStats	SELECT	organizations	-	1
internal/apiservice/admin/platformstats.go	pgStore.platformStats	SELECT	organizations	is_active	1
internal/apiservice/admin/platformstats.go	pgStore.platformStats	SELECT	organizations	tier	1
internal/apiservice/admin/platformstats.go	pgStore.platformStats	SELECT	users	-	1
internal/apiservice/admin/platformstats.go	pgStore.platformStats	SELECT	users	is_active	1
internal/apiservice/admin/platformstats.go	pgStore.superuserCountSQL	SELECT	users	-	1
internal/apiservice/admin/servicemodel.go	handlers.serviceModelOrg	SELECT	organizations	id	1
internal/apiservice/admin/setupstatus.go	pgStore.onboardingIntegrationSkipped	SELECT	organizations	onboarding_integration_skipped_at	1
internal/apiservice/admin/store.go	pgStore.activeImpersonationSession	SELECT	impersonation_sessions	admin_user_id,ended_at,expires_at,id,target_org_id,target_role,target_user_id	1
internal/apiservice/admin/store.go	pgStore.activeImpersonationSession	SELECT	users	email,id	1
internal/apiservice/admin/store.go	pgStore.activeImpersonationSessionTx	SELECT	impersonation_sessions	expires_at,id,target_org_id,target_role,target_user_id	1
internal/apiservice/admin/store.go	pgStore.endActiveImpersonationSessions	UPDATE	impersonation_sessions	ended_at	1
internal/apiservice/admin/store.go	pgStore.endImpersonationSession	UPDATE	impersonation_sessions	ended_at	1
internal/apiservice/admin/store.go	pgStore.firstMembership	SELECT	memberships	org_id,role	1
internal/apiservice/admin/store.go	pgStore.insertImpersonationSession	INSERT	impersonation_sessions	admin_user_id,created_at,expires_at,id,target_org_id,target_role,target_user_id	1
internal/apiservice/admin/store.go	pgStore.targetUserSQL	SELECT	users	?	1
internal/apiservice/admin/userdelete.go	pgStore.forceDeleteUser	DELETE	users	-	1
internal/apiservice/admin/userdelete.go	pgStore.forceDeleteUser	DYNAMIC-SELECT	(dynamic)	-	2
internal/apiservice/admin/userdelete.go	pgStore.forceDeleteUser	DYNAMIC-UPDATE	(dynamic)	-	1
internal/apiservice/admin/userdelete.go	pgStore.softDeleteUser	SELECT	users	is_active	1
internal/apiservice/admin/userdelete.go	pgStore.softDeleteUser	UPDATE	users	is_active,token_version,updated_at	1
internal/apiservice/admin/userstore.go	pgStore.actorByEmail	SELECT	users	id,password_hash	1
internal/apiservice/admin/userstore.go	pgStore.actorByID	SELECT	users	id,password_hash	1
internal/apiservice/admin/userstore.go	pgStore.fullUserByID	SELECT	users	?	1
internal/apiservice/admin/userstore.go	pgStore.insertUser	INSERT	users	auth_provider,auth_provider_id,created_at,email,full_name,id,is_active,is_superuser,is_verified,password_hash,token_version,updated_at,username	1
internal/apiservice/admin/userstore.go	pgStore.insertUser	INSERT	users	auth_provider,auth_provider_id,created_at,email,full_name,id,is_active,is_verified,password_hash,token_version,updated_at,username	1
internal/apiservice/admin/userstore.go	pgStore.listAllUsers	SELECT	users	?	1
internal/apiservice/admin/userstore.go	pgStore.listUsersByOrg	SELECT	memberships	org_id,user_id	1
internal/apiservice/admin/userstore.go	pgStore.listUsersByOrg	SELECT	users	id	1
internal/apiservice/admin/userstore.go	pgStore.membershipOrgIDForUser	SELECT	memberships	org_id	1
internal/apiservice/admin/userstore.go	pgStore.setUserPassword	UPDATE	users	password_hash,token_version,updated_at	1
internal/apiservice/admin/userstore.go	pgStore.updateUser	UPDATE	users	avatar_url,email,full_name,is_active,is_superuser,is_verified,updated_at,username	1
internal/apiservice/admin/userstore.go	pgStore.updateUser	UPDATE	users	avatar_url,email,full_name,is_active,is_verified,updated_at,username	1
internal/apiservice/admin/userstore.go	pgStore.userByEmail	SELECT	users	?	1
internal/apiservice/admin/userstore.go	pgStore.userByUsername	SELECT	users	?	1`
