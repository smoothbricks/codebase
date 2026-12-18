import { createHash } from 'node:crypto';
import type { DeploymentStage } from '@smoothbricks/nx-plugin/deploy-policy';
import typia, { type tags } from 'typia';
import { derivedStagingName, hasStageLabel, replaceExactToken, replaceHostnameLabel } from './stage-labels.js';

export type { DeploymentStage } from '@smoothbricks/nx-plugin/deploy-policy';

const MAX_PULL_REQUEST_NUMBER = 999_999_999;
const PULL_REQUEST_NUMBER_RULE = `Pull request number must be an integer from 1 through ${MAX_PULL_REQUEST_NUMBER}.`;
/** 1 through 999999999 in decimal, the only way anyone writes a pull-request number. */
const PULL_REQUEST_NUMBER_PATTERN = /^[1-9][0-9]{0,8}$/;
const STAGE_PATTERN = /^(?:staging|production|pr[1-9][0-9]{0,8})$/;

export function pullRequestStage(prNumber: number): `pr${number}` {
  if (!Number.isInteger(prNumber) || prNumber < 1 || prNumber > MAX_PULL_REQUEST_NUMBER) {
    throw new Error(PULL_REQUEST_NUMBER_RULE);
  }
  return `pr${prNumber}`;
}

/**
 * A pull-request number as it is written on the command line. `Number` alone also reads `1e3`,
 * `0x10` and ` 7 ` as numbers, each naming a pull request nobody wrote.
 */
export function parsePullRequestNumber(value: string): number {
  if (!PULL_REQUEST_NUMBER_PATTERN.test(value)) throw new Error(PULL_REQUEST_NUMBER_RULE);
  return Number(value);
}

export function parseDeploymentStage(value: string): DeploymentStage {
  if (!STAGE_PATTERN.test(value)) {
    throw new Error(
      'Deployment stage must be exactly staging, production, or pr followed by an integer from 1 through 999999999.',
    );
  }
  if (value === 'staging' || value === 'production') return value;
  return pullRequestStage(Number(value.slice(2)));
}

export function isPullRequestStage(stage: DeploymentStage): stage is `pr${number}` {
  // After parseDeploymentStage the only values are staging, production, or prN.
  // `production` starts with `pr`, so a prefix check is not a stage check.
  return stage !== 'staging' && stage !== 'production';
}

export function stageDomain(stage: string, zone: string): string {
  const token = parseDeploymentStage(stage);
  if (!zone || zone.startsWith('.') || zone.endsWith('.')) {
    throw new Error('Zone must be a non-empty DNS name without leading or trailing dots.');
  }
  return token === 'production' ? zone : `${token}.${zone}`;
}

export function stageResourceName(base: string, stage: string): string {
  const token = parseDeploymentStage(stage);
  if (!base) {
    throw new Error('Resource base name must not be empty.');
  }
  return token === 'production' ? base : `${base}-${token}`;
}

export function hasExactStageSegment(value: string, stage: `pr${number}`): boolean {
  const escaped = stage.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`(?:^|[-.])${escaped}(?=$|[-.])`).test(value);
}

/**
 * A whole Wrangler configuration as data — the one model both source formats parse into
 * (`source-config.ts` owns the parsers). Nothing in this module reads configuration text, which
 * is what makes a stage derive identically from `wrangler.toml` and from `wrangler.jsonc`.
 */
export type WranglerVarValue = string | number | boolean;
export type WranglerVars = Record<string, WranglerVarValue>;

interface WranglerAssetsConfig {
  binding?: string;
  directory?: string;
  not_found_handling?: string;
}

interface WranglerObservabilityConfig {
  enabled?: boolean;
}

interface WranglerMigrationConfig {
  tag: string;
  new_classes?: string[];
  new_sqlite_classes?: string[];
  renamed_classes?: Array<{ from: string; to: string }>;
  deleted_classes?: string[];
}

interface WranglerDurableObjectsConfig {
  bindings?: Array<{
    name: string;
    class_name: string;
    script_name?: string;
    environment?: string;
  }>;
}

export interface WranglerSendEmailBinding {
  name: string;
  destination_address?: string;
  allowed_destination_addresses?: string[];
  allowed_sender_addresses?: string[];
}

export interface StageRoute {
  pattern: string;
  zone_name?: string;
  zone_id?: string & tags.MinLength<1>;
  custom_domain?: boolean;
}

type RawOptionalStrings<T> = {
  [K in keyof T]?: [NonNullable<T[K]>] extends [string] ? string : T[K];
};

export type WranglerRouteObjectRow = RawOptionalStrings<StageRoute>;
export type WranglerRouteRow = string | WranglerRouteObjectRow;

export interface StageKvBinding {
  binding: string;
  id: string;
  preview_id?: string & tags.MinLength<1>;
}

export interface StageR2Binding {
  binding: string;
  bucket_name: string;
  preview_bucket_name?: string;
}

export interface StageD1Binding {
  binding: string;
  database_name: string;
  database_id: string;
  migrations_dir?: string;
}

export interface StageServiceBinding {
  binding: string;
  service: string;
  environment?: string;
  entrypoint?: string;
}

export interface StageRateLimit {
  name: string;
  namespace_id: string;
  simple?: {
    limit: number;
    period: number;
  };
}

export type WranglerKvBindingRow = RawOptionalStrings<StageKvBinding>;
export type WranglerR2BindingRow = RawOptionalStrings<StageR2Binding>;
export type WranglerD1BindingRow = RawOptionalStrings<StageD1Binding>;
export type WranglerServiceBindingRow = RawOptionalStrings<StageServiceBinding>;
export type WranglerRateLimitRow = RawOptionalStrings<StageRateLimit>;

interface WranglerCommonFields {
  main?: string;
  compatibility_date?: string;
  compatibility_flags?: string[];
  workers_dev?: boolean;
  targetEnvironment?: string;
  assets?: WranglerAssetsConfig;
  observability?: WranglerObservabilityConfig;
  migrations?: WranglerMigrationConfig[];
  durable_objects?: WranglerDurableObjectsConfig;
  vars?: WranglerVars;
  send_email?: WranglerSendEmailBinding[];
  secrets?: {
    required?: string[];
  };
}

interface WranglerRawBindingFields extends WranglerCommonFields {
  kv_namespaces?: WranglerKvBindingRow[];
  r2_buckets?: WranglerR2BindingRow[];
  d1_databases?: WranglerD1BindingRow[];
  services?: WranglerServiceBindingRow[];
  ratelimits?: WranglerRateLimitRow[];
}

export interface WranglerEnvironment extends WranglerRawBindingFields {
  name?: string;
  routes?: WranglerRouteRow[];
}

export interface WranglerDocument extends WranglerRawBindingFields {
  name?: string;
  routes?: WranglerRouteRow[];
  env?: Record<string, WranglerEnvironment | undefined>;
}

/** One reconciled binding of the plan: exactly what Cloudflare is asked about, and nothing else. */
export interface KvBinding {
  binding: string;
  id: string;
}
export interface R2Binding {
  binding: string;
  bucketName: string;
}

/** One-stage bindings that an env block and a flat JSON config both present. */
export interface StageConfigFields extends WranglerCommonFields {
  name: string;
  routes?: StageRoute[];
  kv_namespaces?: StageKvBinding[];
  r2_buckets?: StageR2Binding[];
  d1_databases?: StageD1Binding[];
  services?: StageServiceBinding[];
  ratelimits?: StageRateLimit[];
}

const isWranglerEnvironment = typia.createIs<WranglerEnvironment>();
const isNonEmptyTagString = typia.createIs<string & tags.MinLength<1>>();

export interface LiveKvNamespace {
  id: string;
  title: string;
}

export interface PullRequestKvResource {
  binding: string;
  stagingId: string;
  stagingTitle: string;
  title: string;
}

export interface PullRequestD1Resource {
  binding: string;
  stagingId: string;
  name: string;
}

export interface PullRequestResourcePlan {
  stage: `pr${number}`;
  workerName: string;
  workerBaseName: string;
  kvNamespaces: PullRequestKvResource[];
  d1Databases: PullRequestD1Resource[];
  r2Buckets: R2Binding[];
  /** `zoneId` is the route's `zone_id`; a route has it or `zoneName`, never both. */
  routes: Array<{ pattern: string; zoneName?: string; zoneId?: string; customDomain: boolean }>;
}
export interface ConfiguredStageResourcePlan {
  stage: DeploymentStage;
  workerName: string;
  kvNamespaces: KvBinding[];
  r2Buckets: R2Binding[];
  routes: Array<{ pattern: string; zoneName?: string; customDomain: boolean }>;
}

/** The reconcile plan (`reconcileStageResources`) read off one resolved stage's bindings. */
export function planStageResources(config: StageConfigFields, stage: DeploymentStage): ConfiguredStageResourcePlan {
  return {
    stage,
    workerName: config.name,
    kvNamespaces: (config.kv_namespaces ?? []).map(({ binding, id }) => ({ binding, id })),
    r2Buckets: (config.r2_buckets ?? []).map((bucket) => ({ binding: bucket.binding, bucketName: bucket.bucket_name })),
    routes: (config.routes ?? []).map((route) => ({
      pattern: route.pattern,
      ...(typeof route.zone_name === 'string' ? { zoneName: route.zone_name } : {}),
      customDomain: route.custom_domain === true,
    })),
  };
}

export function planConfiguredStageResources(
  document: WranglerDocument,
  stage: DeploymentStage,
): ConfiguredStageResourcePlan {
  return planStageResources(stageEnvironmentConfig(document, stage), stage);
}

/** The `env.<stage>` block as the stage model, or the refusal that it is not declared. */
function stageEnvironmentConfig(document: WranglerDocument, stage: DeploymentStage): StageConfigFields {
  const block = document.env?.[stage];
  if (!isWranglerEnvironment(block)) {
    throw new Error(`Wrangler configuration must declare [env.${stage}].`);
  }
  return environmentStageConfig(block, `[env.${stage}]`);
}

/**
 * One env block as the stage model: every field the derivation reads proven present and typed,
 * every other key carried verbatim. A field absent from the source stays absent, so the same
 * worker written as TOML and as JSONC produces the same model down to the key set.
 */
function environmentStageConfig(environment: WranglerEnvironment, label: string): StageConfigFields {
  const { routes, kv_namespaces, r2_buckets, d1_databases, services, ratelimits, ...rest } = environment;
  const config: StageConfigFields = {
    ...rest,
    name: nonEmptyString(environment.name, 'name', label),
  };
  if (routes !== undefined) config.routes = normalizeStageRoutes(routes);
  assertOneZonePerRoute(config.name, config.routes);
  if (kv_namespaces !== undefined) config.kv_namespaces = validateKvBindings(kv_namespaces);
  if (r2_buckets !== undefined) config.r2_buckets = validateR2Buckets(r2_buckets);
  if (d1_databases !== undefined) config.d1_databases = validateD1Bindings(d1_databases);
  if (services !== undefined) config.services = validateServices(services);
  if (ratelimits !== undefined) config.ratelimits = validateRateLimits(ratelimits);
  return config;
}

/** The staging worker name without its required `-staging` suffix. */
export function stagingWorkerBaseName(name: string): string {
  if (!name.endsWith('-staging')) {
    throw new Error(`Worker name ${name} must end with the exact suffix -staging.`);
  }
  return name.slice(0, -'-staging'.length);
}

/**
 * A template whose routes are all pinned (no derivable stage label) cannot serve a
 * pull-request stage: it would deploy unrouted and Wrangler would expose it on workers.dev.
 */
export function assertPullRequestRoutable(name: string, routes: StageRoute[] | undefined): void {
  const list = routes ?? [];
  if (list.length === 0 || list.some((route) => hasStageLabel(route.pattern))) return;
  const patterns = list.map((route) => route.pattern).join(', ');
  throw new Error(
    `Every route of ${name} is pinned (no staging label): ${patterns}. A pull-request stage would deploy unrouted and Wrangler would expose it on workers.dev; add a stage-derivable route such as site.staging.<zone>/*.`,
  );
}

/**
 * Refuses a route that declares both `zone_id` and `zone_name`, which wrangler refuses for every
 * stage. Checked as the routes are read, so no deploy records, reconciles or creates anything for
 * a config wrangler would then reject: nothing could say which zone the route is bound in.
 */
export function assertOneZonePerRoute(name: string, routes: StageRoute[] | undefined): void {
  const route = (routes ?? []).find((row) => typeof row.zone_name === 'string' && typeof row.zone_id === 'string');
  if (!route) return;
  throw new Error(
    `Route ${route.pattern} of ${name} declares both zone_id and zone_name, which wrangler refuses; declare only one of the two.`,
  );
}

export function planPullRequestResources(
  document: WranglerDocument,
  stage: `pr${number}`,
  liveNamespaces: LiveKvNamespace[],
): PullRequestResourcePlan {
  return planPullRequestBindings(stageEnvironmentConfig(document, 'staging'), stage, liveNamespaces);
}

/** KV/R2/D1 isolation and route checks for a pull-request stage, shared by every source format. */
export function planPullRequestBindings(
  config: StageConfigFields,
  stage: `pr${number}`,
  liveNamespaces: LiveKvNamespace[],
): PullRequestResourcePlan {
  parseDeploymentStage(stage);
  assertPullRequestRoutable(config.name, config.routes);
  const workerBaseName = stagingWorkerBaseName(config.name);
  const namespaceById = new Map(liveNamespaces.map((namespace) => [namespace.id, namespace]));
  const kvNamespaces = (config.kv_namespaces ?? []).map(({ binding, id }) => {
    const stagingNamespace = namespaceById.get(id);
    if (!stagingNamespace) {
      throw new Error(
        `Staging KV binding ${binding} references namespace ${id}, which is absent from the account listing.`,
      );
    }
    const title = derivedStagingName(stagingNamespace.title, stage, 'Staging KV namespace title');
    return { binding, stagingId: id, stagingTitle: stagingNamespace.title, title };
  });
  const d1Databases = (config.d1_databases ?? []).map((database) => ({
    binding: database.binding,
    stagingId: database.database_id,
    name: derivedStagingName(database.database_name, stage, 'Staging D1 database'),
  }));
  // Planned, not created: the deploy refuses an underivable bucket here, before it mutates the account.
  const r2Buckets = (config.r2_buckets ?? []).map((bucket) => ({
    binding: bucket.binding,
    bucketName: derivedStagingName(bucket.bucket_name, stage, 'Staging R2 bucket'),
  }));
  const routes = (config.routes ?? [])
    .filter((route) => hasStageLabel(route.pattern))
    .map((route) => ({
      pattern: replaceHostnameLabel(route.pattern, stage),
      ...(typeof route.zone_name === 'string' ? { zoneName: route.zone_name } : {}),
      ...(typeof route.zone_id === 'string' ? { zoneId: route.zone_id } : {}),
      customDomain: route.custom_domain === true,
    }));
  return {
    stage,
    workerName: stageResourceName(workerBaseName, stage),
    workerBaseName,
    kvNamespaces,
    d1Databases,
    r2Buckets,
    routes,
  };
}

export interface DerivePullRequestConfigOptions {
  stage: `pr${number}`;
  accountId: string;
  kvNamespaceIds: ReadonlyMap<string, string>;
  d1DatabaseIds: ReadonlyMap<string, string>;
}

interface DeriveContext {
  stage: `pr${number}`;
  accountId: string;
  workerBaseName: string;
  kvNamespaceIds: ReadonlyMap<string, string>;
  d1DatabaseIds: ReadonlyMap<string, string>;
}

function deriveContext(name: string, options: DerivePullRequestConfigOptions): DeriveContext {
  parseDeploymentStage(options.stage);
  if (!options.accountId) {
    throw new Error('Cloudflare account id is required to derive rate-limit namespaces.');
  }
  return {
    stage: options.stage,
    accountId: options.accountId,
    workerBaseName: stagingWorkerBaseName(name),
    kvNamespaceIds: options.kvNamespaceIds,
    d1DatabaseIds: options.d1DatabaseIds,
  };
}

function deriveVarValue(key: string, current: WranglerVarValue, ctx: DeriveContext): WranglerVarValue {
  if (typeof current !== 'string') return current;
  return key === 'ENVIRONMENT' ? ctx.stage : replaceHostnameLabel(current, ctx.stage);
}

function deriveKvNamespaceId(current: string, ctx: DeriveContext): string {
  const derived = ctx.kvNamespaceIds.get(current);
  if (!derived) {
    throw new Error(`No derived KV namespace id was supplied for staging namespace ${current}.`);
  }
  return derived;
}

function deriveD1DatabaseId(current: string, ctx: DeriveContext): string {
  const derived = ctx.d1DatabaseIds.get(current);
  if (!derived) {
    throw new Error(`No derived D1 database id was supplied for staging database ${current}.`);
  }
  return derived;
}

/** Staging bindings rewritten for a pull-request stage; keys this module does not model are left to the caller. */
export function derivePullRequestStageConfig<T extends StageConfigFields>(
  config: T,
  options: DerivePullRequestConfigOptions,
): T {
  const ctx = deriveContext(config.name, options);
  const derived: T = { ...config, name: stageResourceName(ctx.workerBaseName, ctx.stage) };
  if (config.routes) {
    derived.routes = config.routes
      .filter((route) => hasStageLabel(route.pattern))
      .map((route) => ({
        ...route,
        pattern: replaceHostnameLabel(route.pattern, ctx.stage),
      }));
  }
  if (config.vars) {
    derived.vars = Object.fromEntries(
      Object.entries(config.vars).map(([key, value]) => [key, deriveVarValue(key, value, ctx)]),
    );
  }
  if (config.kv_namespaces) {
    derived.kv_namespaces = config.kv_namespaces.map((namespace) => ({
      ...namespace,
      id: deriveKvNamespaceId(namespace.id, ctx),
    }));
  }
  if (config.r2_buckets) {
    derived.r2_buckets = config.r2_buckets.map((bucket) => ({
      ...bucket,
      bucket_name: derivedStagingName(bucket.bucket_name, ctx.stage, 'Staging R2 bucket'),
    }));
  }
  if (config.d1_databases) {
    derived.d1_databases = config.d1_databases.map((database) => ({
      ...database,
      database_name: derivedStagingName(database.database_name, ctx.stage, 'Staging D1 database'),
      database_id: deriveD1DatabaseId(database.database_id, ctx),
    }));
  }
  if (config.services) {
    derived.services = config.services.map((service) => ({
      ...service,
      service: replaceExactToken(service.service, 'staging', ctx.stage),
    }));
  }
  if (config.ratelimits) {
    derived.ratelimits = config.ratelimits.map((limit) => {
      if (!limit.name) {
        throw new Error('Rate-limit binding must declare a non-empty name.');
      }
      return {
        ...limit,
        namespace_id: rateLimitNamespaceId(ctx.accountId, ctx.workerBaseName, ctx.stage, limit.name),
      };
    });
  }
  if (config.send_email) {
    derived.send_email = config.send_email.map((row) =>
      row.allowed_sender_addresses
        ? {
            ...row,
            allowed_sender_addresses: row.allowed_sender_addresses.map((address) =>
              replaceHostnameLabel(address, ctx.stage),
            ),
          }
        : { ...row },
    );
  }
  return derived;
}

/**
 * The whole document with `env.<prN>` added, derived from `env.staging`. Nothing read from disk
 * is mutated — every level the derivation touches is rebuilt — so the committed source config is
 * still exactly what the repo wrote once the deploy is done with it.
 */
export function derivePullRequestDocument(
  document: WranglerDocument,
  options: DerivePullRequestConfigOptions,
): WranglerDocument {
  if (document.env?.[options.stage] !== undefined) {
    throw new Error(
      `Wrangler configuration already declares [env.${options.stage}]; a pull-request stage is derived from [env.staging] and must not be committed.`,
    );
  }
  const derived = derivePullRequestStageConfig(stageEnvironmentConfig(document, 'staging'), options);
  return { ...document, env: { ...document.env, [options.stage]: derived } };
}

export function rateLimitNamespaceId(
  accountId: string,
  workerBaseName: string,
  stage: string,
  bindingName: string,
): string {
  const token = parseDeploymentStage(stage);
  const digest = createHash('sha256').update(`${accountId}:${workerBaseName}:${token}:${bindingName}`).digest();
  const value = digest.readUInt32BE(0) & 0x7fff_ffff;
  return String(value === 0 ? 1 : value);
}

/**
 * Wrangler accepts a route as an object or as a bare pattern string. Both become the object form
 * here, so one derivation rewrites the hostname label either way — a string route used to be
 * carried into the pull-request stage verbatim, pointing it at staging's own hostname.
 */
function normalizeStageRoutes(rows: WranglerRouteRow[]): StageRoute[] {
  return rows.map((row) => {
    if (typeof row === 'string') {
      return { pattern: nonEmptyString(row, 'pattern', 'route') };
    }
    const { zone_id, ...rest } = row;
    return {
      ...rest,
      pattern: nonEmptyString(row.pattern, 'pattern', 'route'),
      ...(zone_id !== undefined ? { zone_id: nonEmptyTagString(zone_id, 'zone_id', 'route') } : {}),
    };
  });
}

function validateKvBindings(rows: WranglerKvBindingRow[]): StageKvBinding[] {
  return rows.map((row) => {
    const { preview_id, ...rest } = row;
    return {
      ...rest,
      binding: nonEmptyString(row.binding, 'binding', 'KV namespace'),
      id: nonEmptyString(row.id, 'id', 'KV namespace'),
      ...(preview_id !== undefined ? { preview_id: nonEmptyTagString(preview_id, 'preview_id', 'KV namespace') } : {}),
    };
  });
}

function validateR2Buckets(rows: WranglerR2BindingRow[]): StageR2Binding[] {
  return rows.map((row) => {
    const binding = nonEmptyString(row.binding, 'binding', 'R2 binding');
    return { ...row, binding, bucket_name: nonEmptyString(row.bucket_name, 'bucket_name', `R2 binding ${binding}`) };
  });
}

function validateD1Bindings(rows: WranglerD1BindingRow[]): StageD1Binding[] {
  return rows.map((row) => {
    const binding = nonEmptyString(row.binding, 'binding', 'D1 database');
    return {
      ...row,
      binding,
      database_name: nonEmptyString(row.database_name, 'database_name', `D1 binding ${binding}`),
      database_id: nonEmptyString(row.database_id, 'database_id', `D1 binding ${binding}`),
    };
  });
}

function validateServices(rows: WranglerServiceBindingRow[]): StageServiceBinding[] {
  return rows.map((row) => {
    const binding = nonEmptyString(row.binding, 'binding', 'Service binding');
    return { ...row, binding, service: nonEmptyString(row.service, 'service', `Service binding ${binding}`) };
  });
}

function validateRateLimits(rows: WranglerRateLimitRow[]): StageRateLimit[] {
  return rows.map((row) => {
    const name = nonEmptyString(row.name, 'name', 'Rate-limit binding');
    return {
      ...row,
      name,
      namespace_id: nonEmptyString(row.namespace_id, 'namespace_id', `Rate-limit binding ${name}`),
    };
  });
}

function nonEmptyTagString(value: string, key: string, context: string): string & tags.MinLength<1> {
  if (!isNonEmptyTagString(value)) {
    throw new Error(`${context} must declare a non-empty ${key}.`);
  }
  return value;
}

function nonEmptyString(value: string | undefined, key: string, context: string): string {
  if (typeof value !== 'string' || !value) {
    throw new Error(`${context} must declare a non-empty ${key}.`);
  }
  return value;
}
