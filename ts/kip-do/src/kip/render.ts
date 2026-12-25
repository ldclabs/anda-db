/**
 * Renders an executable AST back to KIP text (Spec §73.2).
 *
 * A host may send `Operation.ast` in place of text, and a tree that arrives
 * over the wire has not been through the grammar: it can hold a literal
 * subject, a predicate path inside a mutation, a guard on nothing. Rather than
 * restate the grammar as a second set of checks over trees — a copy that would
 * drift — the tree is spelled as the text it stands for and parsed by the one
 * parser this engine has. An AST is therefore accepted exactly when some text
 * lowers to it, and refused with the error that text would get.
 *
 * Nothing the caller controls reaches the text unescaped: names are held to the
 * grammar's identifiers and every other value is a JSON string or number.
 */
import { errors } from '../errors.js'
import type {
  AsOf, Assignments, BoundValue, Command, DotPathVar, ElementRef, ExpectVersion,
  FacetAssignment, FacetUnset, FilterExpression, FilterOperand, KipValue, MatchValue,
  MetaCommand, MutationClause, MutationValue, ObjectMatcher, PredAtom, PredTerm,
  PropositionMatcher, PropositionTriple, Scalar, StructuralEdge, StructuralRemoval,
  SymbolSlot, Term, UpdateExpr, WhereClause,
} from './ast.js'

const AGGREGATES = { Count: 'COUNT', Sum: 'SUM', Avg: 'AVG', Min: 'MIN', Max: 'MAX' } as const
const COMPARISONS = {
  Equal: '==', NotEqual: '!=', LessThan: '<', GreaterThan: '>', LessEqual: '<=', GreaterEqual: '>=',
} as const
const FILTERS = {
  Contains: 'CONTAINS', StartsWith: 'STARTS_WITH', EndsWith: 'ENDS_WITH', Regex: 'REGEX', In: 'IN',
  IsNull: 'IS_NULL', IsNotNull: 'IS_NOT_NULL', IsLiteral: 'IS_LITERAL', IsElement: 'IS_ELEMENT',
  IsKind: 'IS_KIND', LiteralType: 'LITERAL_TYPE',
} as const
const UPDATES = { Add: 'ADD', Mul: 'MUL', Clamp: 'CLAMP', Coalesce: 'COALESCE' } as const
const LISTS = {
  Spaces: 'SPACES', SchemaPackages: 'SCHEMA PACKAGES', Types: 'TYPES', Predicates: 'PREDICATES',
  Facets: 'FACETS', StructuralFields: 'STRUCTURAL FIELDS', EpistemicPolicies: 'EPISTEMIC POLICIES',
  Dependents: 'DEPENDENTS',
} as const
const VERIFIES = { Capsule: 'CAPSULE', SchemaPackage: 'SCHEMA PACKAGE', Receipt: 'RECEIPT' } as const
const VALIDATES = {
  Kql: 'KQL', Kml: 'KML', Capsule: 'CAPSULE', SchemaPackage: 'SCHEMA PACKAGE', ImportPlan: 'IMPORT PLAN',
} as const

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]*$/
/**
 * What lowering names the Assertion an `ASSERT` left unnamed (`#assert0`) and
 * the Proposition beside it (`a#proposition`). `#` occurs in no source name.
 */
const GENERATED = /^[A-Za-z0-9_]*#[A-Za-z0-9_#]+$/

/** The text a tree stands for, and the generated handle names it had to respell. */
export interface Rendered {
  text: string
  /** Each spelling the text uses, mapped to the generated name it stands for. */
  handles: Map<string, string>
}

/** Renders one command. The tree must already satisfy the exec-ast schema. */
export function renderKip(command: Command): Rendered {
  const printer = new Printer(command)
  return { text: printer.command(command), handles: printer.handles }
}

class Printer {
  readonly handles = new Map<string, string>()
  private readonly spelled = new Map<string, string>()
  private readonly prefix: string

  constructor(command: Command) {
    // A spelling the command uses nowhere, so it cannot capture a name.
    const source = JSON.stringify(command)
    let prefix = 'generated_'
    while (source.includes(prefix)) prefix = `_${prefix}`
    this.prefix = prefix
  }

  command(command: Command): string {
    if ('Kql' in command) {
      const q = command.Kql
      const order = (q.order_by ?? []).map((item) => {
        const path = this.path(item.variable)
        const key = item.aggregation === null
          ? `${item.distinct ? 'DISTINCT ' : ''}${path}`
          : `${AGGREGATES[item.aggregation]}(${item.distinct ? 'DISTINCT ' : ''}${path})`
        return `${key} ${item.direction === 'Desc' ? 'DESC' : 'ASC'}`
      })
      const find = q.find_clause.expressions.map((e) =>
        'Variable' in e
          ? this.path(e.Variable)
          : `${AGGREGATES[e.Aggregation.func]}(${e.Aggregation.distinct ? 'DISTINCT ' : ''}${this.path(e.Aggregation.var)})`)
      return words(
        `FIND(${find.join(', ')}) WHERE ${this.where(q.where_clauses)}`,
        this.asOf(q.as_of),
        this.opt('FOR TIME', q.for_time),
        q.epistemic && `WITH EPISTEMIC ${this.object(q.epistemic)}`,
        q.order_by && `ORDER BY ${order.join(', ')}`,
        this.opt('LIMIT', q.limit),
        this.opt('CURSOR', q.cursor),
      )
    }
    if ('Kml' in command) {
      const { explicit_transaction, clauses } = command.Kml
      const body = clauses.map((clause) => this.clause(clause))
      // A lone `ASSERT` lowers to several clauses and no MUTATE; those only
      // have a spelling inside one, and the caller restores the flag.
      return !explicit_transaction && body.length === 1 ? body[0]! : `MUTATE { ${body.join('\n')} }`
    }
    return this.meta(command.Meta)
  }

  // --- names and values ---------------------------------------------------

  private identifier(name: string, what: string): string {
    if (!IDENTIFIER.test(name)) throw errors.invalidSyntax(`${JSON.stringify(name)} is not a ${what} name`)
    return name
  }

  private variable(name: string): string {
    if (!GENERATED.test(name)) return `?${this.identifier(name, 'variable')}`
    let spelling = this.spelled.get(name)
    if (spelling === undefined) {
      spelling = `${this.prefix}${this.spelled.size}`
      this.spelled.set(name, spelling)
      this.handles.set(spelling, name)
    }
    return `?${spelling}`
  }

  private param(name: string): string {
    return `:${this.identifier(name, 'parameter')}`
  }

  private path(value: DotPathVar): string {
    return this.variable(value.var) + value.path.map((step) =>
      'Field' in step ? `.${this.identifier(step.Field, 'field')}` : `[${JSON.stringify(step.Key)}]`).join('')
  }

  private literal(value: KipValue): string {
    if (value === 'Null') return 'null'
    if ('Bool' in value) return String(value.Bool)
    if ('Number' in value) return JSON.stringify(value.Number)
    if ('String' in value) return JSON.stringify(value.String)
    if ('Array' in value) return `[${value.Array.map((item) => this.literal(item)).join(', ')}]`
    return members(Object.entries(value.Object), (item) => this.literal(item))
  }

  private scalar(value: Scalar): string {
    return 'Param' in value ? this.param(value.Param) : this.literal(value.Literal)
  }

  private opt(words: string, value: Scalar | null | undefined): string | null {
    return value == null ? null : `${words} ${this.scalar(value)}`
  }

  private symbol(value: SymbolSlot): string {
    return 'Param' in value ? this.param(value.Param) : JSON.stringify(value.Name)
  }

  private element(value: ElementRef): string {
    if ('Handle' in value) return this.variable(value.Handle)
    return 'Param' in value ? this.param(value.Param) : JSON.stringify(value.Id)
  }

  private bound(value: MutationValue): string {
    if ('Value' in value) return this.literal(value.Value)
    if ('Param' in value) return this.param(value.Param)
    if ('Handle' in value) return this.variable(value.Handle)
    if ('Variable' in value) return this.path(value.Variable)
    if ('Array' in value) return `[${value.Array.map((item) => this.bound(item)).join(', ')}]`
    if ('Object' in value) return members(value.Object, (item) => this.bound(item))
    return this.expr(value.Expr)
  }

  private object(value: Record<string, BoundValue>): string {
    return members(Object.entries(value), (item) => this.bound(item))
  }

  private expr(value: UpdateExpr): string {
    if ('Variable' in value) return this.path(value.Variable)
    if ('Number' in value) return JSON.stringify(value.Number)
    if ('Param' in value) return this.param(value.Param)
    return `${UPDATES[value.Function.func]}(${value.Function.args.map((arg) => this.expr(arg)).join(', ')})`
  }

  private asOf(value: AsOf | null): string | null {
    return value === null ? null : `AS OF SEQ ${this.scalar(value.Seq)}`
  }

  // --- patterns -----------------------------------------------------------

  private where(clauses: readonly WhereClause[]): string {
    return `{ ${clauses.map((clause) => this.pattern(clause)).join('\n')} }`
  }

  private pattern(clause: WhereClause): string {
    if ('Concept' in clause) return `${this.variable(clause.Concept.variable)} CONCEPT ${this.matcher(clause.Concept.matcher)}`
    if ('Assertion' in clause) return `${this.variable(clause.Assertion.variable)} ASSERTION ${this.matcher(clause.Assertion.matcher)}`
    if ('Evidence' in clause) return `${this.variable(clause.Evidence.variable)} EVIDENCE ${this.matcher(clause.Evidence.matcher)}`
    if ('Activity' in clause) return `${this.variable(clause.Activity.variable)} ACTIVITY ${this.matcher(clause.Activity.matcher)}`
    if ('Proposition' in clause) {
      const { variable, matcher } = clause.Proposition
      return words(variable === null ? null : this.variable(variable), 'PROPOSITION', this.proposition(matcher))
    }
    if ('Structural' in clause) {
      const { variable, subject, field, object } = clause.Structural
      return words(
        variable === null ? null : this.variable(variable),
        `STRUCTURAL (${this.term(subject)}, ${this.symbol(field)}, ${this.term(object)})`,
      )
    }
    if ('Belief' in clause) {
      const { variable, target } = clause.Belief
      const operand = 'Proposition' in target
        ? `(${this.variable(target.Proposition)})`
        : 'Id' in target ? `(id: ${this.scalar(target.Id)})` : this.triple(target.Tuple)
      return `${this.variable(variable)} BELIEF ${operand}`
    }
    if ('BeliefSlot' in clause) {
      const { variable, subject, predicate, partition } = clause.BeliefSlot
      const operands = [this.term(subject), this.atom(predicate), ...(partition == null ? [] : [this.symbol(partition)])]
      return `${this.variable(variable)} BELIEF SLOT (${operands.join(', ')})`
    }
    if ('Search' in clause) {
      const s = clause.Search
      return words(
        `${this.variable(s.variable)} SEARCH ${s.target.toUpperCase()} ${this.scalar(s.term)}`,
        this.opt('WITH TYPE', s.with_type),
        this.opt('WITH PREDICATE', s.with_predicate),
        this.opt('MODE', s.mode),
        this.opt('THRESHOLD', s.threshold),
        this.opt('LIMIT', s.limit),
      )
    }
    if ('Filter' in clause) return `FILTER(${this.filter(clause.Filter.expression)})`
    if ('Not' in clause) return `NOT ${this.where(clause.Not)}`
    if ('Optional' in clause) return `OPTIONAL ${this.where(clause.Optional)}`
    return `UNION ${this.where(clause.Union)}`
  }

  private matcher(value: ObjectMatcher): string {
    return members(Object.entries(value), (item) => this.match(item))
  }

  private match(value: MatchValue): string {
    if ('Variable' in value) return this.variable(value.Variable)
    if ('Param' in value) return this.param(value.Param)
    if ('Literal' in value) return this.literal(value.Literal)
    if ('Array' in value) return `[${value.Array.map((item) => this.match(item)).join(', ')}]`
    return 'Match' in value ? this.matcher(value.Match) : this.proposition(value.Proposition)
  }

  private term(value: Term): string {
    if ('Variable' in value) return this.variable(value.Variable)
    if ('Param' in value) return this.param(value.Param)
    if ('Literal' in value) return this.literal(value.Literal)
    return 'Match' in value ? this.matcher(value.Match) : this.proposition(value.Proposition)
  }

  private proposition(value: PropositionMatcher): string {
    return 'Id' in value ? `(id: ${this.scalar(value.Id)})` : this.triple(value.Tuple)
  }

  private triple(value: PropositionTriple): string {
    return `(${this.term(value.subject)}, ${this.predicate(value.predicate)}, ${this.term(value.object)})`
  }

  private atom(value: PredAtom): string {
    if ('Variable' in value) return this.variable(value.Variable)
    return 'Param' in value ? this.param(value.Param) : JSON.stringify(value.Literal)
  }

  private predicate(value: PredTerm): string {
    if ('Atom' in value) return this.atom(value.Atom)
    return value.Path.map(({ predicate, hops }) => {
      if (hops === null) return this.atom(predicate)
      const range = hops.max === hops.min ? `${hops.min}` : `${hops.min},${hops.max ?? ''}`
      return `${this.atom(predicate)}{${range}}`
    }).join(' | ')
  }

  private filter(value: FilterExpression): string {
    if ('Comparison' in value) {
      const { left, operator, right } = value.Comparison
      return `${this.operand(left)} ${COMPARISONS[operator]} ${this.operand(right)}`
    }
    if ('Logical' in value) {
      const { left, operator, right } = value.Logical
      return `(${this.filter(left)}) ${operator === 'And' ? '&&' : '||'} (${this.filter(right)})`
    }
    if ('Not' in value) return `!(${this.filter(value.Not)})`
    return `${FILTERS[value.Function.func]}(${value.Function.args.map((arg) => this.operand(arg)).join(', ')})`
  }

  private operand(value: FilterOperand): string {
    if ('Variable' in value) return this.path(value.Variable)
    if ('Literal' in value) return this.literal(value.Literal)
    if ('Param' in value) return this.param(value.Param)
    if ('List' in value) return `[${value.List.map((item) => this.operand(item)).join(', ')}]`
    return `-(${this.operand(value.Negate)})`
  }

  // --- KML ----------------------------------------------------------------

  private assignments(value: Assignments): string {
    return members(value, (item) => this.bound(item))
  }

  private set(words: string, value: Assignments | null): string | null {
    return value === null ? null : `SET ${words} ${this.assignments(value)}`
  }

  private facet(value: FacetAssignment): string {
    return `SET FACET ${this.symbol(value.facet)} ${this.assignments(value.values)}`
  }

  private unsetFacet(value: FacetUnset): string {
    return `UNSET FACET ${this.symbol(value.facet)} ${names(value.fields)}`
  }

  private edges(value: StructuralEdge[] | null): string | null {
    if (value === null) return null
    const edges = value.map((edge) => words(
      `(${this.symbol(edge.field)}, ${this.bound(edge.value)})`,
      edge.options && this.object(edge.options),
    ))
    return `SET STRUCTURAL { ${edges.join(' ')} }`
  }

  private removals(value: StructuralRemoval[] | null): string | null {
    if (value === null) return null
    const edges = value.map((edge) => `(${this.symbol(edge.field)}, ${this.bound(edge.value)})`)
    return `UNSET STRUCTURAL { ${edges.join(' ')} }`
  }

  private expects(value: readonly ExpectVersion[]): string {
    return value.map(({ version, plane }) => words(
      `EXPECT VERSION ${this.scalar(version)}`,
      plane && `OF ${typeof plane === 'string' ? plane.toUpperCase() : `FACET ${this.symbol(plane.Facet)}`}`,
    )).join(' ')
  }

  /** The tail every selecting mutation shares (§52.8). */
  private tail(value: { where_clauses: WhereClause[] | null; limit?: Scalar | null; expect_versions: ExpectVersion[] }): string {
    return words(
      value.where_clauses && `WHERE ${this.where(value.where_clauses)}`,
      this.opt('LIMIT', value.limit),
      this.expects(value.expect_versions),
    )
  }

  private clause(clause: MutationClause): string {
    if ('CreateConcept' in clause) {
      const c = clause.CreateConcept
      return words(
        `CREATE CONCEPT ${this.variable(c.handle)} {`,
        c.type && `TYPE ${this.symbol(c.type)}`,
        this.opt('CLIENT KEY', c.client_key),
        this.opt('NAME', c.name),
        this.set('FIELDS', c.set_fields),
        this.set('ATTRIBUTES', c.set_attributes),
        ...c.set_facets.map((facet) => this.facet(facet)),
        this.edges(c.set_structural),
        '}',
      )
    }
    if ('UpsertConcept' in clause) {
      const c = clause.UpsertConcept
      return words(
        `UPSERT CONCEPT ${this.variable(c.handle)} {`,
        c.match && `MATCH ${this.matcher(c.match)}`,
        this.set('FIELDS', c.set_fields),
        this.set('ATTRIBUTES', c.set_attributes),
        ...c.set_facets.map((facet) => this.facet(facet)),
        c.unset_attributes && `UNSET ATTRIBUTES ${names(c.unset_attributes)}`,
        ...c.unset_facets.map((facet) => this.unsetFacet(facet)),
        this.edges(c.set_structural),
        this.removals(c.unset_structural),
        '}',
        this.expects(c.expect_versions),
      )
    }
    if ('EnsureProposition' in clause) {
      const c = clause.EnsureProposition
      return words(
        'ENSURE PROPOSITION',
        c.handle === null ? null : this.variable(c.handle),
        `(${this.term(c.subject)}, ${this.atom(c.predicate)}, ${this.term(c.object)})`,
        this.expects(c.expect_versions),
      )
    }
    if ('CreateEvidence' in clause || 'CreateAssertion' in clause || 'CreateActivity' in clause) {
      const [kind, c] = 'CreateEvidence' in clause
        ? ['EVIDENCE', clause.CreateEvidence] as const
        : 'CreateAssertion' in clause
          ? ['ASSERTION', clause.CreateAssertion] as const
          : ['ACTIVITY', clause.CreateActivity] as const
      return words(
        `CREATE ${kind} ${this.variable(c.handle)} {`,
        this.opt('CLIENT KEY', c.client_key),
        this.set('FIELDS', c.set_fields),
        ...c.set_facets.map((facet) => this.facet(facet)),
        this.edges(c.set_structural),
        '}',
      )
    }
    if ('Update' in clause) {
      const c = clause.Update
      const actions = c.actions.map((action) => {
        if ('SetFields' in action) return this.set('FIELDS', action.SetFields)
        if ('SetAttributes' in action) return this.set('ATTRIBUTES', action.SetAttributes)
        if ('SetFacet' in action) return this.facet(action.SetFacet)
        if ('UnsetAttributes' in action) return `UNSET ATTRIBUTES ${names(action.UnsetAttributes)}`
        if ('UnsetFacet' in action) return this.unsetFacet(action.UnsetFacet)
        return 'SetStructural' in action ? this.edges(action.SetStructural) : this.removals(action.UnsetStructural)
      })
      return words(`UPDATE ${this.element(c.target)}`, ...actions, this.tail(c))
    }
    if ('Transition' in clause) {
      const c = clause.Transition
      return words(
        `TRANSITION ${this.element(c.target)} TO ${this.scalar(c.to)}`,
        c.by && `BY ${this.element(c.by)}`,
        this.set('FIELDS', c.set_fields),
        this.edges(c.set_structural),
        this.tail(c),
      )
    }
    if ('SetRetention' in clause) {
      const c = clause.SetRetention
      return words(`SET RETENTION ${this.element(c.target)} ${this.assignments(c.values)}`, this.tail(c))
    }
    if ('Purge' in clause) {
      const c = clause.Purge
      return words(
        `PURGE ${this.element(c.target)}`,
        this.tail(c),
        this.opt('REFERENCE POLICY', c.reference_policy),
        `CONFIRM ${JSON.stringify(c.confirm)}`,
      )
    }
    if ('PurgePayload' in clause) {
      const c = clause.PurgePayload
      return words(`PURGE PAYLOAD ${this.element(c.target)}`, this.tail(c), `CONFIRM ${JSON.stringify(c.confirm)}`)
    }
    if ('MergeConcept' in clause) {
      const c = clause.MergeConcept
      return words(`MERGE CONCEPT ${this.element(c.source)} INTO ${this.element(c.into)}`, this.tail(c))
    }
    const c = clause.Define
    return `DEFINE ${c.kind === 'Predicate' ? 'PREDICATE' : 'CONCEPT TYPE'} ${this.symbol(c.name)} ${this.object(c.definition)}`
  }

  // --- META ---------------------------------------------------------------

  private meta(meta: MetaCommand): string {
    if ('Describe' in meta) return `DESCRIBE ${this.describe(meta.Describe)}`
    if ('List' in meta) {
      const l = meta.List
      return words(
        `LIST ${LISTS[l.target]}`,
        l.element && this.scalar(l.element),
        this.opt('STATUS', l.status),
        this.opt('DEPTH', l.depth),
        this.opt('LIMIT', l.limit),
        this.opt('CURSOR', l.cursor),
      )
    }
    if ('Search' in meta) {
      const s = meta.Search
      return words(
        `SEARCH ${s.target.toUpperCase()} ${this.scalar(s.term)}`,
        this.opt('WITH TYPE', s.with_type),
        this.opt('WITH PREDICATE', s.with_predicate),
        this.opt('MODE', s.mode),
        this.opt('THRESHOLD', s.threshold),
        this.opt('AS OF SEQ', s.as_of_seq),
        this.opt('LIMIT', s.limit),
        this.opt('CURSOR', s.cursor),
      )
    }
    if ('Verify' in meta) return `VERIFY ${VERIFIES[meta.Verify.target]} ${this.scalar(meta.Verify.value)}`
    if ('Validate' in meta) {
      const v = meta.Validate
      return words(`VALIDATE ${VALIDATES[v.target]} ${this.scalar(v.value)}`, v.options && `WITH ${this.object(v.options)}`)
    }
    if ('Preview' in meta) {
      const p = meta.Preview
      return 'Kml' in p
        ? `PREVIEW KML ${this.scalar(p.Kml)}`
        : `PREVIEW IMPORT CAPSULE ${this.scalar(p.ImportCapsule.capsule)} INTO ${this.scalar(p.ImportCapsule.into)}`
    }
    if ('History' in meta) {
      const h = meta.History
      const range = 'Element' in h ? h.Element : h.Space
      return words(
        'Element' in h ? `HISTORY ELEMENT ${this.scalar(h.Element.value)}` : 'HISTORY SPACE',
        this.opt('FROM SEQ', range.from_seq),
        this.opt('TO SEQ', range.to_seq),
        this.opt('LIMIT', range.limit),
        this.opt('CURSOR', range.cursor),
      )
    }
    if ('Changes' in meta) {
      const c = meta.Changes
      return 'Since' in c
        ? words(`CHANGES SINCE ${this.scalar(c.Since.cursor)}`, this.opt('LIMIT', c.Since.limit))
        : words(`CHANGES AFTER SEQ ${this.scalar(c.AfterSeq.seq)}`, this.opt('LIMIT', c.AfterSeq.limit))
    }
    const e = meta.ExportCapsule
    return words(
      `EXPORT CAPSULE ${this.element(e.target)} WHERE ${this.where(e.where_clauses)}`,
      e.options && `WITH ${this.object(e.options)}`,
      this.asOf(e.as_of),
    )
  }

  private describe(target: Extract<MetaCommand, { Describe: unknown }>['Describe']): string {
    if (target === 'Protocol') return 'PROTOCOL'
    if (target === 'Capabilities') return 'CAPABILITIES'
    if ('Primer' in target) return words('PRIMER', this.opt('MODE', target.Primer.mode))
    if ('Space' in target) return words('SPACE', target.Space.value && this.scalar(target.Space.value))
    if ('SchemaEnvironment' in target) return words('SCHEMA ENVIRONMENT', this.asOf(target.SchemaEnvironment.as_of))
    if ('Package' in target) return `PACKAGE ${this.scalar(target.Package)}`
    if ('Type' in target) return `TYPE ${this.scalar(target.Type)}`
    if ('Predicate' in target) return `PREDICATE ${this.scalar(target.Predicate)}`
    if ('Facet' in target) return `FACET ${this.scalar(target.Facet)}`
    if ('StructuralField' in target) return `STRUCTURAL FIELD ${this.scalar(target.StructuralField)}`
    if ('Compatibility' in target) {
      return `COMPATIBILITY FROM ${this.scalar(target.Compatibility.from)} TO ${this.scalar(target.Compatibility.to)}`
    }
    if ('Error' in target) return `ERROR ${this.scalar(target.Error)}`
    if ('Transaction' in target) return `TRANSACTION ${this.scalar(target.Transaction)}`
    if ('TransactionByIdempotencyKey' in target) {
      return `TRANSACTION BY IDEMPOTENCY KEY ${this.scalar(target.TransactionByIdempotencyKey)}`
    }
    if ('Snapshot' in target) {
      return words('SNAPSHOT', this.asOf(target.Snapshot.as_of), this.opt('AT TIME', target.Snapshot.at_time))
    }
    if ('Capsule' in target) return `CAPSULE ${this.scalar(target.Capsule)}`
    if ('EpistemicPolicy' in target) {
      return words('EPISTEMIC POLICY', target.EpistemicPolicy.value && this.scalar(target.EpistemicPolicy.value))
    }
    if ('Trust' in target) return words('TRUST', target.Trust.value && this.scalar(target.Trust.value))
    return words('ACCESS', target.Access.with && `WITH ${this.object(target.Access.with)}`)
  }
}

const words = (...parts: (string | null | undefined | '')[]): string => parts.filter(Boolean).join(' ')

const names = (fields: readonly string[]): string => `{ ${fields.map((field) => JSON.stringify(field)).join(', ')} }`

const members = <T>(entries: readonly (readonly [string, T])[], render: (value: T) => string): string =>
  `{${entries.map(([name, value]) => `${JSON.stringify(name)}: ${render(value)}`).join(', ')}}`
