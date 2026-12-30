import {
  COGNITIVE_MEMORY,
  KipDatabase,
  SYSTEM_PRINCIPAL,
  mergeRequestContext,
  principalAuth,
  type AuthContext,
  type RequestContext,
  type SchemaPackage,
} from '../src/index.js'
import type { ExposureInput } from '../src/exposure.js'
import { OPTIONS } from './support/options.js'

/**
 * Test harness object.
 *
 * The real class, not a stand-in: the engine's own tests reach into the object
 * with `runInDurableObject` and build their own `CognitiveNexus`, but the HTTP
 * surface has to be exercised as a host would deploy it.
 */
export class TestKipDatabase extends KipDatabase {
  /** The Profile, and the options package the tests type preferences with. */
  protected override packages(): readonly SchemaPackage[] {
    return [COGNITIVE_MEMORY, OPTIONS]
  }
}

/**
 * A host that authenticates its callers, as a multi-tenant deployment would.
 *
 * The identity comes from `authenticate` and not from the request body — here
 * a fixed Principal standing in for whatever the real host would observe about
 * the connection. The envelope's context is still merged, because a declared
 * purpose may narrow the session and can never widen it.
 */
export const TENANT_PRINCIPAL = 'kip:principal:tenant'

export class TenantKipDatabase extends KipDatabase {
  protected override packages(): readonly SchemaPackage[] {
    return [COGNITIVE_MEMORY, OPTIONS]
  }

  protected override authenticate(
    context: RequestContext | undefined,
  ): AuthContext {
    return mergeRequestContext(principalAuth(TENANT_PRINCIPAL), context)
  }
}

/**
 * The object the conformance suite drives.
 *
 * The suite goes through this object's HTTP surface rather than calling the
 * engine's methods, because the request envelope is part of what a second
 * engine has to reproduce — Space selection, parameter binding, the result and
 * receipt shapes, and how an error reaches the caller. A harness that called
 * `nexus.find` directly would prove the two engines agree about everything
 * except the layer a client actually talks to.
 *
 * The one thing it adds is a way to install a fixture's own vocabulary. A
 * fixture declares the packages its cases need so it does not depend on what
 * some other fixture happened to install, and there is no KML clause that
 * installs a Schema Package — that is a host decision, deliberately out of
 * reach of anything a command could say.
 */
export class ConformanceKipDatabase extends KipDatabase {
  private requestPrincipal: string | null = null

  /**
   * Nothing on construction: the fixture's Schema Environment is activated
   * once, Profile and fixture packages together, as the reference harness
   * does — a second activation would advance `schema_environment_version`,
   * which the history fixtures compare.
   */
  protected override packages(): readonly SchemaPackage[] {
    return []
  }

  protected override authenticate(
    context: RequestContext | undefined,
  ): AuthContext {
    if (this.requestPrincipal !== null) {
      return mergeRequestContext(principalAuth(this.requestPrincipal), context)
    }
    return super.authenticate(context)
  }

  override async fetch(request: Request): Promise<Response> {
    const principal = request.headers.get('x-kip-principal')
    if (principal === null || principal.length === 0) {
      return super.fetch(request)
    }
    const buffered = new Request(request.url, {
      method: request.method,
      headers: request.headers,
      body: await request.arrayBuffer(),
    })
    this.requestPrincipal = principal
    try {
      return await super.fetch(buffered)
    } finally {
      this.requestPrincipal = null
    }
  }

  activateFixturePackages(
    packages: readonly SchemaPackage[],
    principals: readonly { principal_id: string; actions: string[] }[] = [],
  ): void {
    this.nexus.activatePackages([COGNITIVE_MEMORY, ...packages])
    const gov = this.nexus.store.governance
    for (const p of principals) {
      gov.ensurePrincipal({ principal_id: p.principal_id })
      if (p.actions.length > 0) {
        gov.createGrant(
          {
            space_id: this.nexus.space,
            grantee_principal: p.principal_id,
            actions: p.actions,
          },
          SYSTEM_PRINCIPAL,
        )
      }
    }
  }

  recordFixtureExposures(
    entries: readonly ExposureInput[],
    principal?: string,
  ): void {
    const session = principal
      ? this.nexus.session(principalAuth(principal))
      : this.nexus.systemSession()
    session.recordExposures([...entries])
  }
}

export interface Env {
  KIP_DB: DurableObjectNamespace<TestKipDatabase>
  KIP_TENANT_DB: DurableObjectNamespace<TenantKipDatabase>
  KIP_CONFORMANCE_DB: DurableObjectNamespace<ConformanceKipDatabase>
}

export default {
  async fetch(): Promise<Response> {
    return new Response('kip-do test harness')
  },
}
