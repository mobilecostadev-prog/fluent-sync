import { Client, ClientConfig } from 'pg';
import { from as copyFrom, to as copyTo } from 'pg-copy-streams';
import { pipeline } from 'stream/promises';
import { config } from 'dotenv';
import * as path from 'path';
import { logger } from './logger';
import {
  syncDictionaryByStamp,
  applyCatalogViews,
  applyCatalogSequences,
  applyCatalogProcedures,
  physicalNameByModo,
} from './catalog-sync.service';
import { runWithSessions, runInTransaction, getSyncConcurrency } from './async-pool';

// Carrega o .env da raiz do projeto (funciona tanto em src/services quanto em dist/services)
config({ path: path.resolve(__dirname, '..', '..', '.env') });
// Fallback: .env do diretório atual (dotenv não sobrescreve variáveis já definidas)
config();

export type ConnectionEnvVar = 'SUPABASE_SOURCE_URL' | 'SUPABASE_DEST_URL';

export interface TableSyncResult {
  table: string;
  success: boolean;
  columnsCount: number;
  indexesCount: number;
  triggersCount: number;
  constraintsCount: number;
  error?: string;
}

export interface TableDataResult {
  table: string;
  codtable: string;
  description: string | null;
  success: boolean;
  skipped?: boolean;
  rowsCopied?: number;
  reason?: string;
  error?: string;
}

export interface DataExportResult {
  success: boolean;
  message: string;
  error?: string;
  /** Registros com export=1 encontrados em public.ss009 */
  flaggedTables: number;
  /** Registros de ss009 cujo codtable correspondeu a uma tabela física em public */
  resolvedTables: number;
  /** Tabelas efetivamente selecionadas (após filtro opcional) */
  selectedTables: number;
  /** Tabelas cujos dados foram copiados com sucesso */
  copiedTables: number;
  /** Tabelas selecionadas ignoradas (ex.: ausente no destino) */
  skippedTables: number;
  /** Registros export=1 sem tabela física correspondente (views/inexistentes) */
  unresolvedTables: number;
  rowsCopied: number;
  results: TableDataResult[];
}

export interface DataExportOptions {
  /** Avisar individualmente quando um nome do filtro não estiver marcado com export=1 */
  warnUnselected?: boolean;
  /** Ler as tabelas marcadas de ss009 do banco destino (dicionários já sincronizados) em vez do fonte */
  flaggedFromDest?: boolean;
}

export interface SyncResult {
  success: boolean;
  message: string;
  error?: string;
  tablesProcessed?: number;
  exportedTables?: number;
  importedTables?: number;
  results: TableSyncResult[];
  /** Resultado da fase de exportação de dados (tabelas com ss009.export=1) */
  data?: DataExportResult;
}

/**
 * Resultado da operação de drop de objetos de sistema do catálogo.
 */
export interface DropResult {
  success: boolean;
  message: string;
  error?: string;
  /** Tabelas removidas */
  droppedTables: string[];
  /** Views removidas (dependentes das tabelas de sistema) */
  droppedViews: string[];
  /** Constraints FK removidas */
  droppedConstraints: string[];
  /** Resultado detalhado por objeto */
  results: Array<{ table: string; success: boolean; reason?: string }>;
}

const TARGET_SCHEMA = 'public';
const IGNORED_TABLES = new Set(['_prisma_migrations']);

interface SourceTable {
  name: string;
  comment: string | null;
}

interface SourceColumn {
  name: string;
  dataType: string;
  nullable: boolean;
  defaultExpr: string | null;
  identity: string;
  generated: string;
  comment: string | null;
}

interface SourceConstraint {
  name: string;
  type: string;
  definition: string;
  referencedSchema: string | null;
  referencedTable: string | null;
}

interface SourceIndex {
  name: string;
  definition: string;
}

interface SourceTrigger {
  name: string;
  definition: string;
  functionDefinition: string;
  functionName: string;
  functionSchema: string;
  functionLanguage: string;
  functionLibrary: string | null;
  functionExtension: string | null;
}

interface SourceStructure {
  table: SourceTable;
  columns: SourceColumn[];
  constraints: SourceConstraint[];
  indexes: SourceIndex[];
  triggers: SourceTrigger[];
}

interface SourceSequence {
  name: string;
  dataType: string;
  start: string;
  increment: string;
  minValue: string;
  maxValue: string;
  cache: string;
  cycle: boolean;
  comment: string | null;
  ownedByTable: string | null;
  ownedByColumn: string | null;
  /** Sequência interna de coluna IDENTITY (criada automaticamente pela própria coluna) */
  internal: boolean;
}

/** Sequência lida das ss* tables do dicionário de dados */
interface SequenceInfo {
  name: string;
  type: string;
  ownedByTable?: string;
  ownedByColumn?: string;
  internal?: boolean;
}

interface SourceSnapshot {
  structures: SourceStructure[];
  sequences: SourceSequence[];
}

function toMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function quoteIdent(identifier: string): string {
  return `"${identifier.replace(/"/g, '""')}"`;
}

function qualified(tableName: string, schema: string = TARGET_SCHEMA): string {
  return `${quoteIdent(schema)}.${quoteIdent(tableName)}`;
}

function quoteLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

// ---------------------------------------------------------------------------
// Conexão
// ---------------------------------------------------------------------------

function parseConnectionString(rawValue: string, sourceLabel: string): ClientConfig {
  const raw = rawValue.trim().replace(/^["']|["']$/g, '');

  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new Error(
      `${sourceLabel}: URL de conexão inválida. Use o formato postgresql://usuario:senha@host:porta/banco`
    );
  }

  if (url.protocol !== 'postgres:' && url.protocol !== 'postgresql:') {
    throw new Error(
      `${sourceLabel}: protocolo "${url.protocol}" não suportado. Use uma URL postgresql:// (o supabase-js/REST não é usado para DDL).`
    );
  }

  const host = url.hostname.replace(/^\[|\]$/g, '');
  if (!host) {
    throw new Error(`${sourceLabel}: host não informado na URL de conexão.`);
  }

  const isLocal =
    host === 'localhost' || host === '127.0.0.1' || host === '::1' || host.endsWith('.localhost');

  // `sslmode` explícito na URL tem prioridade. Sem ele, bancos remotos (ex.: Supabase) usam TLS.
  const sslMode = (url.searchParams.get('sslmode') ?? '').toLowerCase();
  let ssl: ClientConfig['ssl'];
  if (sslMode === 'disable') {
    ssl = false;
  } else if (sslMode === 'verify-ca' || sslMode === 'verify-full') {
    ssl = { rejectUnauthorized: true };
  } else if (sslMode) {
    ssl = { rejectUnauthorized: false };
  } else {
    ssl = isLocal ? false : { rejectUnauthorized: false };
  }

  const decode = (value: string): string => {
    try {
      return decodeURIComponent(value);
    } catch {
      return value;
    }
  };

  return {
    host,
    port: url.port ? Number(url.port) : 5432,
    user: decode(url.username),
    password: decode(url.password),
    database: decode(url.pathname.replace(/^\//, '')) || 'postgres',
    ssl,
    application_name: 'fluent-sync',
    connectionTimeoutMillis: 15000,
  };
}

export function getConnectionConfig(envVar: ConnectionEnvVar): ClientConfig {
  const rawValue = process.env[envVar];
  if (!rawValue || !rawValue.trim()) {
    throw new Error(`Variável de ambiente ${envVar} não configurada. Defina-a no arquivo .env.`);
  }
  return parseConnectionString(rawValue, envVar);
}

/**
 * Mascara a senha de uma URL de conexão para exibição segura em logs.
 */
export function maskConnectionString(rawValue: string | undefined): string {
  if (!rawValue || !rawValue.trim()) return '(não configurada)';
  const raw = rawValue.trim().replace(/^["']|["']$/g, '');
  try {
    const url = new URL(raw);
    const auth = url.username ? `${url.username}${url.password ? ':***' : ''}@` : '';
    return `${url.protocol}//${auth}${url.host}${url.pathname}`;
  } catch {
    return raw.replace(/\/\/([^:@/]+):[^@/]*@/, '//$1:***@');
  }
}

export async function testConnectionUrl(
  connectionString: string
): Promise<{ ok: boolean; error?: string }> {
  let client: Client | null = null;
  try {
    client = new Client(parseConnectionString(connectionString, 'URL de conexão'));
    await client.connect();
    await client.query('SELECT 1');
    return { ok: true };
  } catch (error) {
    return { ok: false, error: toMessage(error) };
  } finally {
    if (client) {
      try {
        await client.end();
      } catch {
        /* ignore */
      }
    }
  }
}

export async function testPostgresConnection(
  envVar: ConnectionEnvVar
): Promise<{ ok: boolean; error?: string }> {
  const rawValue = process.env[envVar];
  if (!rawValue || !rawValue.trim()) {
    return { ok: false, error: `Variável de ambiente ${envVar} não configurada.` };
  }
  return testConnectionUrl(rawValue);
}

// ---------------------------------------------------------------------------
// Leitura do catálogo do banco fonte
// ---------------------------------------------------------------------------

/**
 * Lê as tabelas do dicionário de dados (ss* tables) no schema public.
 * Apenas retorna tabelas com table_sys = 1 (tabelas do dicionário/sistema).
 */
async function readTablesFromDictionary(client: Client): Promise<Array<{name: string; codtable: string; comment: string | null}>> {
  const { rows } = await client.query(`
    SELECT codtable AS "name",
           COALESCE("view", 0)::int AS "view",
           table_sys AS "table_sys",
           status AS "status"
      FROM public.ss009
     WHERE (table_sys = 1 OR export = 1)
       AND status = 0
       AND COALESCE("view", 0) = 0
     ORDER BY codtable
  `);
  return rows as Array<{name: string; codtable: string; comment: string | null}>;
}

/**
 * Lê a estrutura completa (colunas, índices, constraints, triggers) de uma tabela
 * baseada exclusivamente no dicionário de dados (ss* tables).
 */
async function readStructureFromDictionary(client: Client, tableName: string): Promise<SourceStructure> {
  // Ler colunas da tabela ss012 (estrutura real do banco fluent)
  const { rows: columns } = await client.query(`
    SELECT c.columnname AS name,
           CASE WHEN c.primarykey = 1 THEN 'integer' ELSE 'varchar' END AS dataType,
           CASE WHEN c.allownull = 0 THEN 'NO' ELSE 'true' END AS nullable,
           '' AS identity,
           '' AS generated,
           c.default_ AS defaultExpr
   FROM public.ss012 c
   WHERE c.codtable = $1 AND c.status = 0
`);

  // Ler índices da tabela ss013 (estrutura real do banco fluent)
  const { rows: indexes } = await client.query(`
    SELECT c.index_ AS name,
           c.fields AS column_names,
           c.descript AS description,
           CASE WHEN c.tipo = 4 THEN 'UNIQUE' ELSE 'INDEX' END AS definition,
           c.codtable AS table_name
   FROM public.ss013 c
   WHERE c.codtable = $1 AND c.mostrar = 1
`);

  // Ler constraints da tabela ss032 (estrutura real do banco fluent)
  const { rows: constraints } = await client.query(`
    SELECT c.constname AS name,
           CASE WHEN c.tipo = 1 THEN 'FOREIGN KEY' WHEN c.tipo = 2 THEN 'UNIQUE' WHEN c.tipo = 3 THEN 'CHECK' ELSE 'PRIMARY KEY' END AS type,
           c.check_stmt AS definition,
           c.fktable AS referencedTable,
           NULL::text AS referencedSchema,
           c.descript AS descript,
           c.fields AS fkfields,
           c.onupdate AS on_update,
           c.ondelete AS on_delete
   FROM public.ss032 c
   WHERE c.codtable = $1 AND c.status = 1
`);

  // Ler triggers da tabela ss036 (estrutura real do banco fluent)
  const { rows: triggers } = await client.query(`
    SELECT t.rotina AS name,
           t.descri AS definition,
           t.stmt AS functionDefinition,
           t.rotina AS functionName,
           CASE WHEN t.tipo = 1 THEN 'plpgsql' ELSE 'sql' END AS functionSchema,
           t.tipo AS functionLanguage,
           NULL::text AS functionLibrary,
           NULL::text AS functionExtension
   FROM public.ss036 t
   WHERE t.codtable = $1 AND t.status = 1
`);

  return {
    table: { name: tableName, comment: '' },
    columns: columns as SourceColumn[],
    indexes: indexes as SourceIndex[],
    constraints: constraints as SourceConstraint[],
    triggers: triggers as SourceTrigger[]
  };
}

/**
 * Lê as sequências do dicionário de dados (ss* tables).
 */
async function readSequencesFromDictionary(client: Client): Promise<SequenceInfo[]> {
  const { rows } = await client.query(`
    SELECT s.nome_sequence AS name,
           s.tipo_sequence AS type,
           s.codtable_ownership AS owned_by_table,
           s.codcolumn_ownership AS owned_by_column
      FROM public.ss014 s
     WHERE s.tipo_sequence IN ('SERIAL', 'IDENTITY')
       AND s.status = 0
     ORDER BY s.nome_sequence
  `);
  return rows as SequenceInfo[];
}

// ---------------------------------------------------------------------------
// Leitura do catálogo do banco fonte
// ---------------------------------------------------------------------------

async function readSourceTables(client: Client): Promise<SourceTable[]> {
  const { rows } = await client.query(
    `SELECT c.relname AS name, obj_description(c.oid, 'pg_class') AS comment
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relkind = 'r'
        AND NOT c.relispartition
      ORDER BY c.relname`,
    [TARGET_SCHEMA]
  );
  return (rows as SourceTable[]).filter((t) => !IGNORED_TABLES.has(t.name));
}

async function readColumns(client: Client, tableName: string): Promise<SourceColumn[]> {
  const { rows } = await client.query(
    `SELECT a.attname AS "name",
            format_type(a.atttypid, a.atttypmod) AS "dataType",
            NOT a.attnotnull AS "nullable",
            pg_get_expr(d.adbin, d.adrelid) AS "defaultExpr",
            a.attidentity AS "identity",
            a.attgenerated AS "generated",
            col_description(c.oid, a.attnum) AS "comment"
       FROM pg_attribute a
       JOIN pg_class c ON c.oid = a.attrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
      WHERE n.nspname = $1
        AND c.relname = $2
        AND a.attnum > 0
        AND NOT a.attisdropped
      ORDER BY a.attnum`,
    [TARGET_SCHEMA, tableName]
  );
  return rows as SourceColumn[];
}

async function readConstraints(client: Client, tableName: string): Promise<SourceConstraint[]> {
  const { rows } = await client.query(
    `SELECT con.conname AS "name",
            con.contype AS "type",
            pg_get_constraintdef(con.oid) AS "definition",
            CASE WHEN con.contype = 'f' THEN fn.nspname END AS "referencedSchema",
            CASE WHEN con.contype = 'f' THEN fc.relname END AS "referencedTable"
       FROM pg_constraint con
       JOIN pg_class c ON c.oid = con.conrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       LEFT JOIN pg_class fc ON fc.oid = con.confrelid
       LEFT JOIN pg_namespace fn ON fn.oid = fc.relnamespace
      WHERE n.nspname = $1
        AND c.relname = $2
        AND con.contype IN ('p', 'u', 'c', 'f')
      ORDER BY CASE con.contype WHEN 'p' THEN 0 WHEN 'u' THEN 1 WHEN 'c' THEN 2 ELSE 3 END,
               con.conname`,
    [TARGET_SCHEMA, tableName]
  );
  return rows as SourceConstraint[];
}

async function readIndexes(client: Client, tableName: string): Promise<SourceIndex[]> {
  // Exclui índices que apenas sustentam constraints (PK/UNIQUE), pois já são criados via constraint
  const { rows } = await client.query(
    `SELECT i.relname AS "name",
            pg_get_indexdef(ix.indexrelid) AS "definition"
       FROM pg_index ix
       JOIN pg_class i ON i.oid = ix.indexrelid
       JOIN pg_class t ON t.oid = ix.indrelid
       JOIN pg_namespace n ON n.oid = t.relnamespace
       LEFT JOIN pg_constraint con ON con.conindid = ix.indexrelid AND con.contype IN ('p', 'u')
      WHERE n.nspname = $1
        AND t.relname = $2
        AND con.oid IS NULL
      ORDER BY i.relname`,
    [TARGET_SCHEMA, tableName]
  );
  return rows as SourceIndex[];
}

async function readTriggers(client: Client, tableName: string): Promise<SourceTrigger[]> {
  const { rows } = await client.query(
    `SELECT t.tgname AS "name",
            pg_get_triggerdef(t.oid) AS "definition",
            pg_get_functiondef(t.tgfoid) AS "functionDefinition",
            p.proname AS "functionName",
            pn.nspname AS "functionSchema",
            l.lanname AS "functionLanguage",
            p.probin AS "functionLibrary",
            (SELECT e.extname
               FROM pg_depend d
               JOIN pg_extension e ON e.oid = d.refobjid
              WHERE d.classid = 'pg_proc'::regclass
                AND d.objid = p.oid
                AND d.deptype = 'e'
              LIMIT 1) AS "functionExtension"
       FROM pg_trigger t
       JOIN pg_class c ON c.oid = t.tgrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_proc p ON p.oid = t.tgfoid
       JOIN pg_namespace pn ON pn.oid = p.pronamespace
       JOIN pg_language l ON l.oid = p.prolang
      WHERE n.nspname = $1
        AND c.relname = $2
        AND NOT t.tgisinternal
      ORDER BY t.tgname`,
    [TARGET_SCHEMA, tableName]
  );
  return rows as SourceTrigger[];
}

async function readSequences(client: Client): Promise<SourceSequence[]> {
  const { rows } = await client.query(
    `SELECT s.relname AS "name",
            format_type(q.seqtypid, NULL) AS "dataType",
            q.seqstart::text AS "start",
            q.seqincrement::text AS "increment",
            q.seqmin::text AS "minValue",
            q.seqmax::text AS "maxValue",
            q.seqcache::text AS "cache",
            q.seqcycle AS "cycle",
            obj_description(s.oid, 'pg_class') AS "comment",
            t.relname AS "ownedByTable",
            a.attname AS "ownedByColumn",
            COALESCE(dep.deptype, '') AS "dependencyType"
       FROM pg_class s
       JOIN pg_namespace ns ON ns.oid = s.relnamespace AND ns.nspname = $1
       JOIN pg_sequence q ON q.seqrelid = s.oid
       LEFT JOIN pg_depend dep
              ON dep.classid = 'pg_class'::regclass
             AND dep.objid = s.oid
             AND dep.refclassid = 'pg_class'::regclass
             AND dep.deptype IN ('a', 'i')
       LEFT JOIN pg_class t ON t.oid = dep.refobjid
       LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = dep.refobjsubid
      WHERE s.relkind = 'S'
      ORDER BY s.relname`,
    [TARGET_SCHEMA]
  );
  return (rows as Array<Omit<SourceSequence, 'internal'> & { dependencyType: string }>).map((row) => ({
    name: row.name,
    dataType: row.dataType,
    start: row.start,
    increment: row.increment,
    minValue: row.minValue,
    maxValue: row.maxValue,
    cache: row.cache,
    cycle: row.cycle,
    comment: row.comment,
    ownedByTable: row.ownedByTable,
    ownedByColumn: row.ownedByColumn,
    internal: row.dependencyType === 'i',
  }));
}

async function readTableStructure(client: Client, table: SourceTable): Promise<SourceStructure> {
  return {
    table,
    columns: await readColumns(client, table.name),
    constraints: await readConstraints(client, table.name),
    indexes: await readIndexes(client, table.name),
    triggers: await readTriggers(client, table.name),
  };
}

/**
 * Extrai os nomes de tabelas (do schema sincronizado) referenciados no corpo de uma função
 * (ex.: `%TYPE`, `%ROWTYPE`, `tabela.coluna`, `FROM/INTO/JOIN/UPDATE tabela`).
 * Apenas tabelas existentes em `available` e diferentes de `selfTable` são retornadas.
 */
function extractReferencedTables(
  functionDefinition: string,
  available: Set<string>,
  selfTable: string
): string[] {
  const found = new Set<string>();
  const identRe = /"([^"]+)"|[A-Za-z_][A-Za-z0-9_$]*/g;
  let match: RegExpExecArray | null;
  while ((match = identRe.exec(functionDefinition)) !== null) {
    const quoted = match[1] !== undefined;
    const rawName = quoted ? match[1] : match[0];
    const candidate = quoted ? rawName : rawName.toLowerCase();
    if (candidate === selfTable || !available.has(candidate)) continue;

    const before = functionDefinition.slice(Math.max(0, match.index - 48), match.index);
    const after = functionDefinition.slice(match.index + match[0].length, match.index + match[0].length + 24);

    // Referência qualificada: FROM / JOIN / INTO / UPDATE / TABLE / ONLY <nome> ou public.<nome>
    const precededByKeyword =
      /(?:^|[^A-Za-z0-9_$])(?:from|join|into|update|table|only)\s*$/i.test(before) ||
      /(?:^|[^A-Za-z0-9_$])(?:public|"public")\s*\.\s*$/i.test(before);
    // Referência por coluna/atributo: <nome>.campo, <nome>%type, <nome>%rowtype
    const followedByMember = /^\s*(?:\.|%(?:type|rowtype)\b)/i.test(after);

    if (precededByKeyword || followedByMember) {
      found.add(candidate);
    }
  }
  return Array.from(found);
}

/**
 * Colunas serial-like (default nextval em coluna inteira) são convertidas para IDENTITY,
 * que cria a própria sequência no destino — a sequência original não precisa ser criada.
 */
function isSerialLikeColumn(column: SourceColumn): boolean {
  return (
    Boolean(column.defaultExpr) &&
    /^nextval\(/i.test(column.defaultExpr as string) &&
    /^(smallint|integer|bigint)$/i.test(column.dataType)
  );
}

/**
 * Extrai nomes de sequências referenciadas por nextval/currval/setval em uma expressão SQL
 * (default de coluna ou corpo de função de trigger).
 */
function extractReferencedSequences(sql: string): string[] {
  const found = new Set<string>();
  const re = /(?:nextval|currval|setval)\s*\(\s*'((?:[^']|'')+)'/gi;
  let match: RegExpExecArray | null;
  while ((match = re.exec(sql)) !== null) {
    let name = match[1].replace(/''/g, "'").trim();
    const dot = name.lastIndexOf('.');
    if (dot >= 0) {
      const schemaPart = name.slice(0, dot).replace(/"/g, '').toLowerCase();
      if (schemaPart !== TARGET_SCHEMA) continue;
      name = name.slice(dot + 1);
    }
    name = name.replace(/"/g, '');
    if (name) found.add(name);
  }
  return Array.from(found);
}

interface TableDependency {
  table: string;
  reason: string;
}

/**
 * Lê as dependências diretas de uma tabela: tabelas referenciadas por FKs e por funções de trigger.
 */
async function readTableDependencies(
  client: Client,
  tableName: string,
  available: Set<string>
): Promise<TableDependency[]> {
  const deps: TableDependency[] = [];

  const constraints = await readConstraints(client, tableName);
  for (const con of constraints) {
    if (con.type !== 'f' || !con.referencedTable) continue;
    if (con.referencedSchema !== TARGET_SCHEMA) continue;
    if (con.referencedTable === tableName || !available.has(con.referencedTable)) continue;
    deps.push({
      table: con.referencedTable,
      reason: `FK "${con.name}" de "${tableName}"`,
    });
  }

  const triggers = await readTriggers(client, tableName);
  for (const trigger of triggers) {
    const referenced = extractReferencedTables(trigger.functionDefinition, available, tableName);
    for (const name of referenced) {
      deps.push({
        table: name,
        reason: `função "${trigger.functionName}" (trigger "${trigger.name}" de "${tableName}")`,
      });
    }
  }

  return deps;
}

interface ExpandedSelection {
  tables: SourceTable[];
  autoIncluded: Array<{ table: string; includedFor: string }>;
}

/**
 * Expande a seleção de tabelas incluindo recursivamente as dependências (FKs e funções de trigger).
 * Tabelas do filtro explícito têm prioridade; dependências são descobertas em largura até fechar o conjunto.
 */
async function expandSelectionWithDependencies(
  client: Client,
  allTables: SourceTable[],
  requestedNames: string[]
): Promise<ExpandedSelection> {
  const available = new Set(allTables.map((t) => t.name));
  const selected = new Set(requestedNames);
  let frontier = allTables.filter((t) => selected.has(t.name)).map((t) => t.name);
  const autoIncluded: Array<{ table: string; includedFor: string }> = [];

  // Log inicial: número de tabelas no filtro
  logger.info(`Expansão de dependências: ${frontier.length} tabela(s) no filtro, ${selected.size} tabela(s) explicitamente solicitadas`);

  while (frontier.length > 0) {
    const next: string[] = [];
    logger.info(`Iteração de expansão: processando ${frontier.length} tabela(s) (${selected.size} já selecionadas)`);

    for (const tableName of frontier) {
      const deps = await readTableDependencies(client, tableName, available);
      logger.debug(`  → Dependências de "${tableName}": ${deps.length} dependência(s) encontradas`);

      for (const dep of deps) {
        if (selected.has(dep.table)) continue;
        selected.add(dep.table);
        autoIncluded.push({ table: dep.table, includedFor: dep.reason });
        next.push(dep.table);
        logger.debug(`    - ${dep.table} incluída por: ${dep.reason}`);
      }
    }

    frontier = next.sort();
  }

  const tables = allTables.filter((t) => selected.has(t.name));

  logger.info(
    `Expansão de dependências concluída: ${autoIncluded.length} tabela(s) adicionada(s) automaticamente, totalizando ${tables.length} tabela(s) para processar`
  );

  return {
    tables,
    autoIncluded,
  };
}

async function readSourceStructures(
  tableNames?: string[],
  destClient?: Client
): Promise<SourceSnapshot> {
  const source = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
  await source.connect();
  logger.debug('Conexão com o banco fonte estabelecida');
  // A estrutura (pg_catalog) e o dicionário (ss009) são lidos do banco fonte
  // usando o MESMO cliente já conectado. Antes era criado um novo Client sem
  // connect(), e as queries ficavam enfileiradas indefinidamente (hang).
  const structureClient = source;
  const useDictionary = true;
  try {
    const allTables = await readSourceTables(structureClient);
    let tables: SourceTable[];
    if (useDictionary) {
      // ss009 guarda codtable (ex.: "A001"); a tabela física no PostgreSQL é
      // "a0010000001". resolveFlaggedTables faz esse mapeamento contra as
      // tabelas físicas reais do schema.
      const flagged = await readFlaggedTables(structureClient);
      const { resolved, unresolved } = await resolveFlaggedTables(allTables, flagged);
      const flaggedNames = new Set(resolved.map((r) => r.table));
      tables = allTables.filter((t) => flaggedNames.has(t.name));
      logger.info(
        `Banco fonte: ${tables.length} tabela(s) física(s) resolvida(s) a partir de ${flagged.length} registro(s) em ss009 ` +
          `(${unresolved.length} ignorado(s); ${allTables.length} tabela(s) no schema "${TARGET_SCHEMA}")`
      );
    } else {
      tables = allTables;
      logger.info(`Banco fonte: ${tables.length} tabela(s) encontrada(s) no schema "${TARGET_SCHEMA}"`);
    }

    let selected = tables;
    // Quando o destino está vazio (ex.: após drop:database), não lançamos erro
    // para um filtro que não resolve - permitimos que o fluxo continue.
    const destinationEmpty = Boolean(destClient) && allTables.length === 0;
    if (tableNames && tableNames.length > 0) {
      const requested = Array.from(new Set(tableNames.map((n) => n.trim()).filter(Boolean)));
      const available = new Set(allTables.map((t) => t.name));
      const missing = requested.filter((n) => !available.has(n));
      if (missing.length > 0 && !destinationEmpty) {
        const message = `Tabelas não encontradas no schema "${TARGET_SCHEMA}" do banco fonte: ${missing.join(', ')}`;
        logger.error(message);
        throw new Error(message);
      }
      const wanted = new Set(requested);
      selected = allTables.filter((t) => wanted.has(t.name));
      logger.info(`Filtro aplicado: ${selected.length} de ${allTables.length} tabela(s) selecionada(s)`);

      logger.info(
        'Resolvendo dependências das tabelas selecionadas (FKs, funções de trigger e sequências)'
      );
      // Dependências (FKs e funções de trigger) são lidas do banco FONTE,
      // onde a estrutura real das tabelas está disponível (o destino pode
      // estar vazio na primeira sincronização).
      const expanded = await expandSelectionWithDependencies(structureClient, allTables, requested);
      selected = expanded.tables;
      if (expanded.autoIncluded.length > 0) {
        logger.info(
          `Dependências automáticas: ${expanded.autoIncluded.length} tabela(s) incluída(s) além do filtro`
        );
        for (const item of expanded.autoIncluded) {
          logger.info(`  + ${item.table} — incluída por: ${item.includedFor}`);
        }
      } else {
        logger.info('Nenhuma dependência adicional encontrada para as tabelas do filtro');
      }
      logger.info(
        `Seleção final: ${selected.length} tabela(s) (${requested.length} do filtro + ${expanded.autoIncluded.length} dependência(s))`
      );
    }

    const structures: SourceStructure[] = [];
    let index = 0;
    for (const table of selected) {
      index += 1;
      logger.info(`Lendo estrutura da tabela "${table.name}" (${index}/${selected.length})`);
      const structure = await readTableStructure(structureClient, table);
      logger.info(
        `  → "${table.name}": ${structure.columns.length} coluna(s), ${structure.constraints.length} constraint(s), ` +
          `${structure.indexes.length} índice(s), ${structure.triggers.length} trigger(s)`
      );
      structures.push(structure);
    }
    logger.info(`Leitura da estrutura concluída: ${structures.length} tabela(s)`);

    // Sequências necessárias: referenciadas por defaults de coluna não convertidos em IDENTITY
    // e por funções de trigger (nextval/currval/setval). Sequências de colunas IDENTITY/serial
    // são criadas automaticamente pela própria coluna e não entram aqui.
    // Ler sequências do destino quando estrutura vinda do destino, senão do fonte
    const allSequences = await readSequences(structureClient);
    const sequenceByName = new Map(allSequences.map((seq) => [seq.name, seq]));
    const identityOwned = new Set<string>();
    for (const structure of structures) {
      for (const column of structure.columns) {
        if (
          column.identity === 'a' ||
          column.identity === 'd' ||
          isSerialLikeColumn(column)
        ) {
          identityOwned.add(`${structure.table.name}.${column.name}`);
        }
      }
    }
    const sequenceReasons = new Map<string, string>();
    const isNeededSequence = (name: string): boolean => {
      const seq = sequenceByName.get(name);
      if (!seq || seq.internal) return false;
      if (seq.ownedByTable && seq.ownedByColumn) {
        if (identityOwned.has(`${seq.ownedByTable}.${seq.ownedByColumn}`)) return false;
      }
      return true;
    };
    for (const structure of structures) {
      for (const column of structure.columns) {
        if (!column.defaultExpr || column.identity === 'a' || column.identity === 'd' || column.generated === 's') {
          continue;
        }
        for (const name of extractReferencedSequences(column.defaultExpr)) {
          if (sequenceReasons.has(name) || !isNeededSequence(name)) continue;
          sequenceReasons.set(
            name,
            `default da coluna "${structure.table.name}"."${column.name}"`
          );
        }
      }
      for (const trigger of structure.triggers) {
        for (const name of extractReferencedSequences(trigger.functionDefinition)) {
          if (sequenceReasons.has(name) || !isNeededSequence(name)) continue;
          sequenceReasons.set(
            name,
            `função "${trigger.functionName}" (trigger "${trigger.name}" de "${structure.table.name}")`
          );
        }
      }
    }
    const sequences = allSequences.filter((seq) => sequenceReasons.has(seq.name));
    if (sequences.length > 0) {
      logger.info(`Sequências necessárias: ${sequences.length}`);
      for (const seq of sequences) {
        logger.info(`  + sequência "${seq.name}" — incluída por: ${sequenceReasons.get(seq.name)}`);
      }
    }

    return { structures, sequences };
  } finally {
    try {
      await source.end();
      logger.debug('Conexão com o banco fonte encerrada');
    } catch {
      /* ignore */
    }
  }
}

// ---------------------------------------------------------------------------
// Aplicação da estrutura no banco destino
// ---------------------------------------------------------------------------

function buildColumnDefinition(column: SourceColumn): string {
  const parts: string[] = [quoteIdent(column.name), column.dataType];

  if (column.generated === 's' && column.defaultExpr) {
    parts.push(`GENERATED ALWAYS AS (${column.defaultExpr}) STORED`);
  } else if (column.identity === 'a' || column.identity === 'd') {
    parts.push(
      column.identity === 'a' ? 'GENERATED ALWAYS AS IDENTITY' : 'GENERATED BY DEFAULT AS IDENTITY'
    );
  } else if (column.defaultExpr) {
    if (isSerialLikeColumn(column)) {
      // Converte colunas serial/sequence em IDENTITY (cria a sequence automaticamente no destino)
      parts.push('GENERATED BY DEFAULT AS IDENTITY');
    } else {
      parts.push(`DEFAULT ${column.defaultExpr}`);
    }
  }

  if (!column.nullable) {
    parts.push('NOT NULL');
  }

  return parts.join(' ');
}

async function tableExists(client: Client, schema: string, table: string): Promise<boolean> {
  const { rows } = await client.query('SELECT to_regclass($1) AS reg', [qualified(table, schema)]);
  return rows[0]?.reg != null;
}

async function validateTablesExistInDestination(snapshot: SourceSnapshot, dest: Client): Promise<{ success: boolean; error?: string }> {
  const { structures } = snapshot;
  let missingTables: Array<{ table: string }> = [];
  let allFound = true;

  for (const struct of structures) {
    const tableName = struct.table?.name;
    if (!tableName) {
      continue;
    }
    const exists = await tableExists(dest, TARGET_SCHEMA, tableName);
    if (!exists) {
      allFound = false;
      missingTables.push({ table: tableName });
    }
  }

  if (!allFound) {
    const missingSummary = missingTables
      .map((m) => m.table)
      .slice(0, 20)
      .join(', ');
    return { success: false, error: `Tabelas nao encontradas no schema "${TARGET_SCHEMA}" do destino: ${missingSummary}` };
  }

  return { success: true };
}

async function getExistingColumnNames(client: Client, tableName: string): Promise<Set<string>> {
  const { rows } = await client.query(
    `SELECT a.attname AS name
       FROM pg_attribute a
       JOIN pg_class c ON c.oid = a.attrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped`,
    [TARGET_SCHEMA, tableName]
  );
  return new Set((rows as Array<{ name: string }>).map((r) => r.name));
}

async function getExistingConstraintNames(client: Client, tableName: string): Promise<Set<string>> {
  const { rows } = await client.query(
    `SELECT con.conname AS name
       FROM pg_constraint con
       JOIN pg_class c ON c.oid = con.conrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND c.relname = $2`,
    [TARGET_SCHEMA, tableName]
  );
  return new Set((rows as Array<{ name: string }>).map((r) => r.name));
}

async function triggerExists(client: Client, tableName: string, triggerName: string): Promise<boolean> {
  const { rows } = await client.query(
    `SELECT 1
       FROM pg_trigger t
       JOIN pg_class c ON c.oid = t.tgrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND c.relname = $2 AND t.tgname = $3 AND NOT t.tgisinternal
      LIMIT 1`,
    [TARGET_SCHEMA, tableName, triggerName]
  );
  return rows.length > 0;
}

function isSqlLanguageTrigger(language: string | undefined): boolean {
  const normalized = (language ?? 'plpgsql').toLowerCase();
  return normalized === 'plpgsql' || normalized === 'sql';
}

async function triggerFunctionResolvable(client: Client, trigger: SourceTrigger): Promise<boolean> {
  const qualifiedName = `${quoteIdent(trigger.functionSchema)}.${quoteIdent(trigger.functionName)}()`;
  const bareName = `${quoteIdent(trigger.functionName)}()`;
  const { rows } = await client.query(
    'SELECT to_regprocedure($1) AS qualified, to_regprocedure($2) AS bare',
    [qualifiedName, bareName]
  );
  return rows[0]?.qualified != null || rows[0]?.bare != null;
}

async function tryCreateExtension(
  client: Client,
  extensionName: string,
  schemaName: string
): Promise<boolean> {
  await client.query('SAVEPOINT fluent_sync_extension');
  try {
    await client.query(
      `CREATE EXTENSION IF NOT EXISTS ${quoteIdent(extensionName)} WITH SCHEMA ${quoteIdent(schemaName)}`
    );
    await client.query('RELEASE SAVEPOINT fluent_sync_extension');
    return true;
  } catch (error) {
    await client.query('ROLLBACK TO SAVEPOINT fluent_sync_extension');
    logger.debug(
      `  → Não foi possível instalar a extensão "${extensionName}" no schema "${schemaName}": ${toMessage(error)}`
    );
    return false;
  }
}

/**
 * Funções de trigger em linguagem C (ex.: lo_manage, da extensão "lo") não podem ser criadas
 * com CREATE FUNCTION por usuários sem privilégio de superusuário (ex.: Supabase).
 * Nesses casos, tenta instalar a extensão correspondente no destino.
 * @returns true se a função está resolvível no destino após a tentativa
 */
async function ensureExternalTriggerFunction(
  client: Client,
  trigger: SourceTrigger
): Promise<boolean> {
  if (await triggerFunctionResolvable(client, trigger)) return true;

  const extensionName =
    trigger.functionExtension ??
    (trigger.functionLibrary?.startsWith('$libdir/')
      ? trigger.functionLibrary.slice('$libdir/'.length)
      : null);
  if (!extensionName) return false;

  logger.info(
    `  → Instalando extensão "${extensionName}" no destino para a função "${trigger.functionSchema}"."${trigger.functionName}" (linguagem ${trigger.functionLanguage})`
  );
  await tryCreateExtension(client, extensionName, trigger.functionSchema);
  if (await triggerFunctionResolvable(client, trigger)) return true;

  await tryCreateExtension(client, extensionName, TARGET_SCHEMA);
  return triggerFunctionResolvable(client, trigger);
}

/**
 * Palavras/tokens que não podem aparecer em uma definição de constraint injetada
 * dinamicamente (proteção contra injeção via catálogo comprometido).
 */
const CONSTRAINT_FORBIDDEN_TOKENS = [
  ';',
  '--',
  '/*',
  '*/',
  'DROP ',
  'DELETE ',
  'UPDATE ',
  'INSERT ',
  'TRUNCATE ',
  'EXECUTE ',
  'COPY ',
];

function validateConstraintDefinition(definition: string): void {
  const upper = definition.toUpperCase();
  for (const token of CONSTRAINT_FORBIDDEN_TOKENS) {
    if (upper.includes(token.toUpperCase())) {
      throw new Error(
        `Definição de constraint contém token não permitido: "${token}"`
      );
    }
  }
}

/**
 * Adiciona uma constraint (PK / UNIQUE / CHECK / FK) a uma tabela existente.
 * A definição é lida do catálogo (`pg_get_constraintdef`) e validada antes de
 * ser injetada no DDL, evitando injeção de SQL através do dicionário.
 */
async function addConstraint(client: Client, tableName: string, con: SourceConstraint): Promise<void> {
  validateConstraintDefinition(con.definition);
  await client.query(
    `ALTER TABLE ${qualified(tableName)} ADD CONSTRAINT ${quoteIdent(con.name)} ${con.definition}`
  );
}

/**
 * Tokens que não podem aparecer em uma definição de índice injetada dinamicamente
 * (proteção contra injeção via catálogo comprometido).
 */
const INDEX_FORBIDDEN_TOKENS = [
  ';',
  '--',
  '/*',
  '*/',
  'DROP ',
  'DELETE ',
  'UPDATE ',
  'INSERT ',
  'TRUNCATE ',
  'EXECUTE ',
  'COPY ',
];

function validateIndexDefinition(definition: string): void {
  const upper = definition.toUpperCase();
  for (const token of INDEX_FORBIDDEN_TOKENS) {
    if (upper.includes(token.toUpperCase())) {
      throw new Error(`Definição de índice contém token não permitido: "${token}"`);
    }
  }
}

function toCreateIndexIfNotExists(indexDefinition: string): string {
  validateIndexDefinition(indexDefinition);
  return indexDefinition.replace(
    /^CREATE\s+(UNIQUE\s+)?INDEX\s+/i,
    (_match, unique: string | undefined) => `CREATE ${unique ?? ''}INDEX IF NOT EXISTS `
  );
}

async function applyTable(client: Client, structure: SourceStructure): Promise<void> {
  const tableName = structure.table.name;
  // Cria tabela se não existir (IF NOT EXISTS é idempotente: sucesso se já existir)
  // Isso evita query desnecessária de tableExists; o dicionário sincronizado no destino
  // já define o que deveria estar lá, e esta operação apenas garante a existência.
  await client.query(`CREATE TABLE IF NOT EXISTS ${qualified(tableName)} (\n  ${structure.columns.map(buildColumnDefinition).join(',\n  ') }\n)`);
  logger.info(`  → Tabela "${tableName}" processada (IF NOT EXISTS)`);

  // Sincronização não destrutiva: adiciona apenas colunas que ainda não existem no destino
  const existingColumns = await getExistingColumnNames(client, tableName);
  for (const column of structure.columns) {
    if (existingColumns.has(column.name)) continue;
    await client.query(
      `ALTER TABLE ${qualified(tableName)} ADD COLUMN ${buildColumnDefinition(column)}`
    );
    logger.info(`  → Coluna "${column.name}" adicionada em "${tableName}"`);
  }

  if (structure.table.comment) {
    await client.query(
      `COMMENT ON TABLE ${qualified(tableName)} IS ${quoteLiteral(structure.table.comment)}`
    );
    logger.debug(`  → Comentário da tabela "${tableName}" aplicado`);
  }
  for (const column of structure.columns) {
    if (!column.comment) continue;
    await client.query(
      `COMMENT ON COLUMN ${qualified(tableName)}.${quoteIdent(column.name)} IS ${quoteLiteral(column.comment)}`
    );
    logger.debug(`  → Comentário da coluna "${tableName}"."${column.name}" aplicado`);
  }

  // PK / UNIQUE / CHECK são adicionadas junto com a tabela; FKs ficam para a fase 2
  const existingConstraints = await getExistingConstraintNames(client, tableName);
  for (const con of structure.constraints) {
    if (con.type === 'f') continue;
    if (existingConstraints.has(con.name)) continue;
    await addConstraint(client, tableName, con);
    logger.info(`  → Constraint "${con.name}" adicionada em "${tableName}"`);
  }
}

interface ApplyOutcome {
  success: boolean;
  error?: string;
  results: TableSyncResult[];
}

function buildCreateSequenceSql(sequence: SourceSequence): string {
  const parts: string[] = [
    `CREATE SEQUENCE ${qualified(sequence.name)}`,
    `AS ${sequence.dataType}`,
    `INCREMENT BY ${sequence.increment}`,
    `MINVALUE ${sequence.minValue}`,
    `MAXVALUE ${sequence.maxValue}`,
    `START WITH ${sequence.start}`,
    `CACHE ${sequence.cache}`,
  ];
  parts.push(sequence.cycle ? 'CYCLE' : 'NO CYCLE');
  return parts.join(' ');
}

/**
 * Efetiva os objetos aplicados até aqui (checkpoint): COMMIT + BEGIN abre um novo
 * ciclo transacional, garantindo que o que já foi aplicado permaneça no banco destino
 * mesmo que uma fase posterior falhe.
 * @param inTransaction flag atual de estado da transação (será definido como false após o COMMIT)
 */
async function commitCheckpoint(dest: Client, label: string, inTransaction: boolean): Promise<void> {
  await dest.query('COMMIT');
  logger.info(`[Checkpoint] COMMIT efetuado após ${label}`);
  if (inTransaction) {
    inTransaction = false;
  }
  await dest.query('BEGIN');
}

/**
 * Cria uma nova sessão (conexão) independente para o banco destino, usada pelos
 * workers assíncronos das fases que podem ser executadas em paralelo.
 */
async function createDestWorkerSession(): Promise<Client> {
  const client = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
  await client.connect();
  return client;
}

async function applyStructuresToDest(snapshot: SourceSnapshot): Promise<ApplyOutcome> {
  let structures = snapshot.structures;
  let sequences = snapshot.sequences;
  const results: TableSyncResult[] = [];
  logger.info(`Conectando ao banco destino: ${maskConnectionString(process.env.SUPABASE_DEST_URL)}`);
  const dest = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
  const source = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
  let currentTable: string | null = null;
  let currentStep: string | null = null;
  let inTransaction = false;

  try {
    await dest.connect();
    await source.connect();
    await dest.query('BEGIN');
    inTransaction = true;
    logger.info('Transação iniciada no banco destino (BEGIN)');
    await dest.query(`CREATE SCHEMA IF NOT EXISTS ${quoteIdent(TARGET_SCHEMA)}`);

    // --------------------------------------------------------------
    // ORDEM EXECUÇÃO GARANTIDA:
    // 1. Sincronização do dicionário (tabelas ss* com stamp_) — DEVE ser
    //    realizada ANTES da verificação/ aplicação da estrutura das tabelas,
    //    para que as tabelas de dicionário (ss009, ss012, ss013, ss036, ss006,
    //    etc.) no destino reflitam o estado fonte antes que tabelas, triggers,
    //    procedures etc. sejam aplicadas. Isso garante que referências cruzadas
    //    e defaults de sequência sejam resolvidos corretamente.
    // 2. Aplicação da estrutura (tabelas, colunas, constraints, índices, triggers)
    //    — ocorre APENAS depois da sincronização do dicionário, usando o dicionário
    //    do destino que acabou de ser populado.
    // 3. Exportação de dados — usa ss009.export=1 do destino (já sincronizado).
    // --------------------------------------------------------------
    logger.info('[Fase Dicionário] Sincronizando tabelas ss* com stamp_ na fonte (ORDEM: dicionario PRIMEIRO -> estrutura DEPOIS)');
    const dictSyncFirst = await syncDictionaryByStamp(source, dest);
    logger.info(
      `[Fase Dicionário] ${dictSyncFirst.inserted} inserido(s), ${dictSyncFirst.updated} atualizado(s), ` +
        `${dictSyncFirst.kept} mantido(s), ${dictSyncFirst.missingInDest.length} tabela(s) ausente(s) no destino`
    );
    
    // Efetivar dicionário inicial como checkpoint
    await commitCheckpoint(dest, 'sincronização do dicionário inicial', inTransaction);
 
    // **Releitura da estrutura após o dicionário sincronizado**
    // A estrutura aplicada vem do banco FONTE (mesmo client usado para ler
    // dependências), que agora reflete o dicionário recém-sincronizado no
    // destino — e não mais do snapshot lido antes da sincronização do dicionário.
    // As dependências (FKs, funções de trigger) são resolvidas contra o banco
    // informado em destClient, que pode estar vazio na primeira sincronização.
    logger.info('[Fase Dicionário] Releitura da estrutura (tabelas ss* já sincronizadas no destino)');
    // Preserva a seleção original (incluindo dependências expandidas). Chamar
    // sem nomes faria o refresh voltar apenas às tabelas de ss009, descartando
    // as tabelas incluídas por dependência.
    const selectedTableNames = structures.map((s) => s.table.name);
    const refreshedSnapshot = await readSourceStructures(selectedTableNames, dest);
    structures = refreshedSnapshot.structures;
    sequences = refreshedSnapshot.sequences;
    logger.info(
      `Estrutura relida do destino: ${structures.length} tabela(s), ${sequences.length} sequência(s)`
    );

    // Fase 0: sequências referenciadas por defaults de coluna e funções de trigger
    if (sequences.length > 0) {
      logger.info(`[Fase 0/4] Sequências (${sequences.length})`);
      for (const seq of sequences) {
        currentStep = `sequência "${seq.name}"`;
        if (await tableExists(dest, TARGET_SCHEMA, seq.name)) {
          logger.debug(`  → Sequência "${seq.name}" já existe no destino`);
          continue;
        }
        await dest.query(buildCreateSequenceSql(seq));
        if (seq.comment) {
          await dest.query(
            `COMMENT ON SEQUENCE ${qualified(seq.name)} IS ${quoteLiteral(seq.comment)}`
          );
        }
        logger.info(`  → Sequência "${seq.name}" criada`);
      }
      
      // Efetivar sequências como checkpoint
      await commitCheckpoint(dest, 'sequências (Fase 0/4)', inTransaction);
    }

    // Fase 1: tabelas, colunas, comentários e constraints (exceto FK)
    // Executada com um pool de sessões independentes (padrão: 10 simultâneas).
    const concurrency = getSyncConcurrency();
    logger.info(
      `[Fase 1/4] Tabelas, colunas, comentários e constraints (${structures.length} tabela(s)) — ${concurrency} sessões simultâneas`
    );
    const phase1 = await runWithSessions(structures, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: true,
      handler: async (structure, client) => {
        const tableName = structure.table.name;
        logger.info(`[Fase 1/4] Aplicando tabela "${tableName}"`);
        await runInTransaction(client, () => applyTable(client, structure));
        return tableName;
      },
    });
    let phase1Failure: { table: string; error: unknown } | null = null;
    for (const result of phase1) {
      const structure = structures[result.index];
      const tableName = structure.table.name;
      if (result.ok) {
        results.push({
          table: tableName,
          success: true,
          columnsCount: structure.columns.length,
          indexesCount: structure.indexes.length,
          triggersCount: structure.triggers.length,
          constraintsCount: structure.constraints.length,
        });
      } else if (!phase1Failure) {
        phase1Failure = { table: tableName, error: result.error };
      }
    }
    if (phase1Failure) {
      currentTable = phase1Failure.table;
      currentStep = `tabela "${phase1Failure.table}"`;
      throw new Error(toMessage(phase1Failure.error));
    }
    logger.success(`[Fase 1/4] ${structures.length} tabela(s) aplicada(s) em paralelo`);

    // Efetivar tabelas como checkpoint antes de prosseguir
    await commitCheckpoint(dest, 'Fase 1/4 tabelas', inTransaction);

    // Retomada da sincronização do dicionário para tabelas ss* que não existiam no
    // destino antes da Fase 1 (agora criadas como tabelas vazias).
    if (dictSyncFirst.missingInDest.length > 0) {
      const retryTables = new Set(dictSyncFirst.missingInDest);
      logger.info(
        `[Fase Dicionário] Retomando sincronização de ${retryTables.size} tabela(s) ss* recém-criada(s)`
      );
      const dictSyncRetry = await syncDictionaryByStamp(source, dest, retryTables);
      logger.info(
        `[Fase Dicionário] Retomada: ${dictSyncRetry.inserted} inserido(s), ${dictSyncRetry.updated} atualizado(s), ` +
          `${dictSyncRetry.kept} mantido(s)`
      );
    }

    // Fase 2: índices (necessários antes das FKs, que exigem restrições de
    // unicidade nas tabelas referenciadas).
    const indexStructures = structures.filter((s) => s.indexes.length > 0);
    logger.info(
      `[Fase 2/4] Índices em ${indexStructures.length} tabela(s) — ${concurrency} sessões simultâneas`
    );
    const phase2 = await runWithSessions(indexStructures, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: true,
      handler: async (structure, client) => {
        const tableName = structure.table.name;
        await runInTransaction(client, async () => {
          for (const index of structure.indexes) {
            await client.query('SAVEPOINT sp_fluent_index');
            try {
              await client.query(toCreateIndexIfNotExists(index.definition));
              await client.query('RELEASE SAVEPOINT sp_fluent_index');
              logger.info(`  → Índice "${index.name}" aplicado em "${tableName}"`);
            } catch (error) {
              await client.query('ROLLBACK TO SAVEPOINT sp_fluent_index');
              logger.warn(
                `Índice "${index.name}" de "${tableName}" ignorado: ${toMessage(error) || String(error)}`
              );
            }
          }
        });
      },
    });
    const phase2Failure = phase2.find((r) => !r.ok);
    if (phase2Failure) {
      currentTable = indexStructures[phase2Failure.index].table.name;
      currentStep = `índices da tabela "${currentTable}"`;
      throw new Error(toMessage(phase2Failure.error));
    }

    // Efetivar índices como checkpoint
    await commitCheckpoint(dest, 'Índices (Fase 2/4)', inTransaction);

    // Fase 3: chaves estrangeiras (depois que todas as tabelas referenciadas e
    // seus índices únicos existem). Quando já existem dados que violam a FK
    // (ex.: dicionário sincronizado antes), a constraint é criada como NOT VALID
    // para não abortar o processo inteiro.
    const fkStructures = structures.filter((s) =>
      s.constraints.some((c) => c.type === 'f')
    );
    logger.info(
      `[Fase 3/4] Chaves estrangeiras em ${fkStructures.length} tabela(s) — ${concurrency} sessões simultâneas`
    );
    const phase3 = await runWithSessions(fkStructures, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: true,
      handler: async (structure, client) => {
        const tableName = structure.table.name;
        await runInTransaction(client, async () => {
          const existingConstraints = await getExistingConstraintNames(client, tableName);
          for (const con of structure.constraints) {
            if (con.type !== 'f') continue;
            if (existingConstraints.has(con.name)) continue;
            await client.query('SAVEPOINT sp_fluent_fk');
            try {
              await addConstraint(client, tableName, con);
              await client.query('RELEASE SAVEPOINT sp_fluent_fk');
              logger.info(`  → Chave estrangeira "${con.name}" aplicada em "${tableName}"`);
            } catch (error) {
              await client.query('ROLLBACK TO SAVEPOINT sp_fluent_fk');
              const code = (error as { code?: string }).code;
              if (code === '23503') {
                await client.query(
                  `ALTER TABLE ${qualified(tableName)} ADD CONSTRAINT ${quoteIdent(con.name)} ${con.definition} NOT VALID`
                );
                await client.query('RELEASE SAVEPOINT sp_fluent_fk');
                logger.warn(
                  `  → Chave estrangeira "${con.name}" aplicada em "${tableName}" como NOT VALID (dados existentes violam a FK)`
                );
              } else {
                await client.query('RELEASE SAVEPOINT sp_fluent_fk');
                throw error;
              }
            }
          }
        });
      },
    });
    const phase3Failure = phase3.find((r) => !r.ok);
    if (phase3Failure) {
      currentTable = fkStructures[phase3Failure.index].table.name;
      currentStep = `chave estrangeira da tabela "${currentTable}"`;
      throw new Error(toMessage(phase3Failure.error));
    }
    await commitCheckpoint(dest, 'Chaves estrangeiras (Fase 3/4)', inTransaction);

    // Fase 4: triggers (e funções de trigger) — executada em paralelo.
    const triggerStructures = structures.filter((s) => s.triggers.length > 0);
    const uniqueFunctions = new Map<string, { trigger: SourceTrigger; tableName: string }>();
    for (const structure of structures) {
      for (const trigger of structure.triggers) {
        const key = `${trigger.functionSchema ?? 'public'}.${trigger.functionName}`;
        if (!uniqueFunctions.has(key)) {
          uniqueFunctions.set(key, { trigger, tableName: structure.table.name });
        }
      }
    }
    const sqlFunctions: Array<{ trigger: SourceTrigger; tableName: string }> = [];
    const externalFunctions: Array<{ trigger: SourceTrigger; tableName: string }> = [];
    for (const entry of uniqueFunctions.values()) {
      if (isSqlLanguageTrigger(entry.trigger.functionLanguage)) sqlFunctions.push(entry);
      else externalFunctions.push(entry);
    }
    logger.info(
      `[Fase 4/4] Triggers em ${triggerStructures.length} tabela(s), ${uniqueFunctions.size} função(ões) — ${concurrency} sessões simultâneas`
    );
    if (sqlFunctions.length > 0) {
      const fnResults = await runWithSessions(sqlFunctions, {
        concurrency,
        createSession: createDestWorkerSession,
        stopOnError: false,
        handler: async (entry, client) => {
          await client.query(entry.trigger.functionDefinition);
        },
      });
      for (const r of fnResults) {
        if (!r.ok) {
          const entry = sqlFunctions[r.index];
          logger.warn(
            `Função de trigger "${entry.trigger.functionSchema}"."${entry.trigger.functionName}" (tabela "${entry.tableName}") não aplicada: ${toMessage(r.error)}`
          );
        }
      }
    }
    for (const entry of externalFunctions) {
      currentTable = entry.tableName;
      currentStep = `função de trigger "${entry.trigger.functionName}"`;
      const available = await ensureExternalTriggerFunction(dest, entry.trigger);
      if (!available) {
        logger.warn(
          `Função de trigger "${entry.trigger.functionSchema}"."${entry.trigger.functionName}" (linguagem ${entry.trigger.functionLanguage}) não está disponível no destino e não pôde ser instalada automaticamente.`
        );
      }
    }
    const phase4 = await runWithSessions(triggerStructures, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: true,
      handler: async (structure, client) => {
        const tableName = structure.table.name;
        await runInTransaction(client, async () => {
          for (const trigger of structure.triggers) {
            if (await triggerExists(client, tableName, trigger.name)) {
              logger.debug(`  → Trigger "${trigger.name}" já existe em "${tableName}"`);
              continue;
            }
            if (!isSqlLanguageTrigger(trigger.functionLanguage)) {
              const available = await ensureExternalTriggerFunction(client, trigger);
              if (!available) {
                logger.warn(
                  `Trigger "${trigger.name}" de "${tableName}" ignorado: função "${trigger.functionSchema}"."${trigger.functionName}" (linguagem ${trigger.functionLanguage}) não está disponível no destino.`
                );
                continue;
              }
            }
            await client.query('SAVEPOINT sp_fluent_trigger');
            try {
              await client.query(trigger.definition);
              await client.query('RELEASE SAVEPOINT sp_fluent_trigger');
              logger.info(`  → Trigger "${trigger.name}" aplicado em "${tableName}"`);
            } catch (error) {
              await client.query('ROLLBACK TO SAVEPOINT sp_fluent_trigger');
              logger.warn(
                `Trigger "${trigger.name}" de "${tableName}" ignorado: ${toMessage(error)}`
              );
            }
          }
        });
      },
    });
    const phase4Failure = phase4.find((r) => !r.ok);
    if (phase4Failure) {
      currentTable = triggerStructures[phase4Failure.index].table.name;
      currentStep = `triggers da tabela "${currentTable}"`;
      throw new Error(toMessage(phase4Failure.error));
    }

    // Efetivar triggers como checkpoint
    await commitCheckpoint(dest, 'Triggers (Fase 4/4)', inTransaction);

    // -------------------------------------------------------------------------
    // Fase 5: rotinas/procedures do dicionário (ss036)
    // (no Delphi, LoadProcedures vem antes de CreateView e LoadSequences)
    // -------------------------------------------------------------------------
    currentTable = null;
    currentStep = 'aplicação de procedures do dicionário';
    logger.info(`[Fase 5/7] Procedures do dicionário (ss036) — ${concurrency} sessões simultâneas`);
    const procOutcome = await applyCatalogProcedures(source, dest, {
      concurrency,
      createSession: createDestWorkerSession,
    });
    logger.info(
      `[Fase 5/7] Procedures: ${procOutcome.applied} aplicada(s), ${procOutcome.skipped} já existente(s), ` +
        `${procOutcome.failed} falha(s)`
    );
    // Efetivar procedures como checkpoint
    await commitCheckpoint(dest, 'Procedures (Fase 5/7)', inTransaction);

    // -------------------------------------------------------------------------
    // Fase 6: views do catálogo (ss009: status=0, view=1, viewtype 0/1)
    // -------------------------------------------------------------------------
    currentStep = 'criação de views do catálogo';
    logger.info(`[Fase 6/7] Views do catálogo (ss009) — ${concurrency} sessões simultâneas`);
    const viewsOutcome = await applyCatalogViews(source, dest, {
      concurrency,
      createSession: createDestWorkerSession,
    });
    logger.info(
      `[Fase 6/7] Views: ${viewsOutcome.created} criada(s), ${viewsOutcome.skipped} ignorada(s)`
    );
    // Efetivar views como checkpoint
    await commitCheckpoint(dest, 'Views (Fase 6/7)', inTransaction);

    // -------------------------------------------------------------------------
    // Fase 7: sequências do dicionário (ss006)
    // -------------------------------------------------------------------------
    currentStep = 'criação de sequências do dicionário';
    logger.info('[Fase 7/7] Sequências do dicionário (ss006)');
    const seqOutcome = await applyCatalogSequences(source, dest);
    logger.info(
      `[Fase 7/7] Sequências do dicionário: ${seqOutcome.created} criada(s), ${seqOutcome.skipped} ignorada(s)`
    );

    currentTable = null;
    currentStep = null;
    await dest.query('COMMIT');
    inTransaction = false;
    logger.success(
      `Transação confirmada (COMMIT): ${structures.length} tabela(s) aplicada(s) no banco destino`
    );
    return { success: true, results };
  } catch (error) {
    if (inTransaction) {
      try {
        await dest.query('ROLLBACK');
        logger.warn('Transação revertida (ROLLBACK) no banco destino');
      } catch {
        /* ignore */
      }
    }
    const errorMessage = toMessage(error);
    logger.error(`Falha ao aplicar ${currentStep ?? 'estrutura'}: ${errorMessage}`);

    if (currentTable) {
      const failedEntry: TableSyncResult = {
        table: currentTable,
        success: false,
        columnsCount: 0,
        indexesCount: 0,
        triggersCount: 0,
        constraintsCount: 0,
        error: errorMessage,
      };
      const idx = results.findIndex((r) => r.table === currentTable);
      if (idx >= 0) results[idx] = failedEntry;
      else results.push(failedEntry);
    }

    // Tudo foi revertido: nenhuma tabela deve ser reportada como aplicada
    for (const r of results) {
      r.success = false;
      if (!r.error) r.error = 'Transação revertida (rollback)';
    }

    return { success: false, error: errorMessage, results };
  } finally {
    try {
      await dest.end();
    } catch {
      /* ignore */
    }
    try {
      await source.end();
    } catch {
      /* ignore */
    }
  }
}

// ---------------------------------------------------------------------------
// Exportação de dados (tabelas com ss009.table_sys = 1 ou ss009.export = 1)
// ---------------------------------------------------------------------------

interface FlaggedTableRow {
  codtable: string;
  descricao: string | null;
  view: number;
}

interface ResolvedExportTable {
  codtable: string;
  description: string | null;
  table: string;
}

interface TableColumnMeta {
  name: string;
  nullable: boolean;
  identity: string;
  generated: string;
  defaultExpr: string | null;
}

type FlaggedTablesMode = 'table-sys-or-export' | 'export-only';

/**
 * Lê as tabelas marcadas em public.ss009 do banco fonte.
 * - 'table-sys-or-export' (padrão): table_sys = 1 OR export = 1 — usado para identificar
 *   tabelas de sistema a processar (estrutura, drop).
 * - 'export-only': export = 1 — usado exclusivamente para a exportação de dados.
 */
async function readFlaggedTables(
  source: Client,
  mode: FlaggedTablesMode = 'table-sys-or-export'
): Promise<FlaggedTableRow[]> {
  const reg = await source.query('SELECT to_regclass($1) AS reg', [qualified('ss009')]);
  if (reg.rows[0]?.reg == null) {
    throw new Error(
      `Tabela "${TARGET_SCHEMA}"."ss009" não encontrada no banco fonte; não é possível identificar as tabelas marcadas para exportação (table_sys=1 ou export=1).`
    );
  }
  const whereClause = mode === 'export-only' ? 'export = 1' : '(table_sys = 1 OR export = 1)';
  const { rows } = await source.query(
    `SELECT codtable AS "codtable",
            descricao AS "descricao",
            COALESCE("view", 0)::int AS "view"
       FROM ${qualified('ss009')}
      WHERE ${whereClause}
        AND status = 0
        AND COALESCE("view", 0) = 0
      ORDER BY codtable`
  );
  return rows as FlaggedTableRow[];
}

/**
 * Lê do dicionário (ss009 do banco fonte) somente as tabelas de sistema
 * (table_sys = 1), que devem ser processadas PRIMEIRO no destino.
 */
async function readSystemTablesFromDictionary(source: Client): Promise<FlaggedTableRow[]> {
  const reg = await source.query('SELECT to_regclass($1) AS reg', [qualified('ss009')]);
  if (reg.rows[0]?.reg == null) {
    throw new Error(
      `Tabela "${TARGET_SCHEMA}"."ss009" não encontrada no banco fonte; não é possível identificar as tabelas de sistema (table_sys=1).`
    );
  }
  const { rows } = await source.query(
    `SELECT codtable AS "codtable",
            descricao AS "descricao",
            COALESCE("view", 0)::int AS "view"
       FROM ${qualified('ss009')}
      WHERE table_sys = 1
        AND status = 0
        AND COALESCE("view", 0) = 0
      ORDER BY codtable`
  );
  return rows as FlaggedTableRow[];
}

/**
 * Lê do dicionário (ss009 do banco fonte) somente as tabelas de dados
 * (export = 1 E table_sys <> 1), que devem ser processadas DEPOIS das
 * tabelas de sistema.
 */
async function readDataOnlyTablesFromDictionary(source: Client): Promise<FlaggedTableRow[]> {
  const reg = await source.query('SELECT to_regclass($1) AS reg', [qualified('ss009')]);
  if (reg.rows[0]?.reg == null) {
    throw new Error(
      `Tabela "${TARGET_SCHEMA}"."ss009" não encontrada no banco fonte; não é possível identificar as tabelas de dados (export=1).`
    );
  }
  const { rows } = await source.query(
    `SELECT codtable AS "codtable",
            descricao AS "descricao",
            COALESCE("view", 0)::int AS "view"
       FROM ${qualified('ss009')}
      WHERE export = 1
        AND (table_sys IS NULL OR table_sys = 0)
        AND status = 0
        AND COALESCE("view", 0) = 0
      ORDER BY codtable`
  );
  return rows as FlaggedTableRow[];
}

/**
 * Processa um lote de tabelas pelo pipeline completo: leitura de estrutura
 * (com expansão de dependências), aplicação no destino, validação e exportação
 * de dados. Retorno consolidado do estágio.
 */
async function processTableStage(
  tableNames: string[] | undefined,
  stageName: string
): Promise<{
  success: boolean;
  message: string;
  error?: string;
  tablesProcessed: number;
  results: TableSyncResult[];
  data: DataExportResult | undefined;
}> {
  // Conectar ao destino para leitura de dependências (FKs, sequências, triggers)
  const destForDeps = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
  await destForDeps.connect();

  try {
    const snapshot = await readSourceStructures(tableNames, destForDeps);
    const outcome = await applyStructuresToDest(snapshot);
    if (!outcome.success) {
      try { await destForDeps.end(); } catch { /* ignore */ }
      return {
        success: false,
        message: `Estágio "${stageName}": erro na aplicação de estrutura (transação revertida)`,
        tablesProcessed: snapshot.structures.length,
        results: outcome.results,
        data: undefined,
      };
    }

    logger.success(
      `Estágio "${stageName}": ${snapshot.structures.length} tabela(s) e ${snapshot.sequences.length} sequência(s) processada(s)`
    );

    // Validação: verifica se as tabelas esperadas existem no destino
    const tablesValidated = await validateTablesExistInDestination(snapshot, destForDeps);
    if (!tablesValidated.success) {
      try { await destForDeps.end(); } catch { /* ignore */ }
      return {
        success: false,
        message: `Estágio "${stageName}": validação falhou - algumas tabelas não foram encontradas no destino após a aplicação de estrutura`,
        error: tablesValidated.error,
        tablesProcessed: snapshot.structures.length,
        results: outcome.results,
        data: undefined,
      };
    }

    // Exportação de dados
    const data = await runDataExportForStructures(snapshot, tableNames);
    logDataPhaseResult(data);
    if (!data.success) {
      try { await destForDeps.end(); } catch { /* ignore */ }
      return {
        success: false,
        message: `Estágio "${stageName}": estrutura aplicada com sucesso, mas falhou a exportação de dados`,
        error: data.error,
        tablesProcessed: snapshot.structures.length,
        results: outcome.results,
        data: undefined,
      };
    }

    try { await destForDeps.end(); } catch { /* ignore */ }

    return {
      success: true,
      message: `Estágio "${stageName}" concluído com sucesso`,
      tablesProcessed: snapshot.structures.length,
      results: outcome.results,
      data,
    };
  } catch (error) {
    try { await destForDeps.end(); } catch { /* ignore */ }
    const message = toMessage(error);
    logger.error(`Erro no estágio "${stageName}": ${message}`);
    return {
      success: false,
      message: `Erro no estágio "${stageName}"`,
      error: message,
      tablesProcessed: 0,
      results: [],
      data: undefined,
    };
  }
}

/**
 * Lê as tabelas marcadas para exportação de dados (apenas export=1) diretamente do banco
 * destino, a partir das tabelas de dicionário ss* já sincronizadas (Fase Dicionário).
 * Isso evita ler ss009 do banco fonte para determinar quais tabelas físicas exportar.
 * A exportação de dados considera somente registros com export=1 (não table_sys=1).
 */
async function readFlaggedTablesFromDest(dest: Client): Promise<FlaggedTableRow[]> {
  const reg = await dest.query('SELECT to_regclass($1) AS reg', [qualified('ss009')]);
  if (reg.rows[0]?.reg == null) {
    throw new Error(
      `Tabela "${TARGET_SCHEMA}"."ss009" não encontrada no banco destino; não é possível identificar as tabelas marcadas para exportação (export=1).`
    );
  }
  const { rows } = await dest.query(
    `SELECT codtable AS "codtable",
            descricao AS "descricao",
            COALESCE("view", 0)::int AS "view"
       FROM ${qualified('ss009')}
      WHERE export = 1
        AND status = 0
        AND COALESCE("view", 0) = 0
      ORDER BY codtable`
  );
  return rows as FlaggedTableRow[];
}

/**
 * Mapeia cada registro de ss009 (table_sys=1 ou export=1) para a tabela física do schema public.
 * Regra: nome exato em minúsculas ou prefixo seguido apenas de zeros e, opcionalmente, "1"
 * (ex.: A001 -> a0010000001, B00 -> b000000000).
 */
async function resolveFlaggedTables(
  allTables: SourceTable[],
  flagged: FlaggedTableRow[]
): Promise<{ resolved: ResolvedExportTable[]; unresolved: FlaggedTableRow[] }> {
  const tableNames = allTables.map((t) => t.name);
  const available = new Set(tableNames);
  const resolvedByTable = new Map<string, ResolvedExportTable>();
  const unresolved: FlaggedTableRow[] = [];

  for (const row of flagged) {
    const codtable = (row.codtable ?? '').trim();
    const lower = codtable.toLowerCase();
    let table: string | null = null;

    if (lower && available.has(lower)) {
      table = lower;
    } else if (lower) {
      const candidates = tableNames.filter(
        (name) => name.startsWith(lower) && /^0*1?$/.test(name.slice(lower.length))
      );
      if (candidates.length === 1) {
        table = candidates[0];
      } else if (candidates.length > 1) {
        logger.warn(
          `  Tabela "${codtable}" (table_sys=1 ou export=1) ignorada: mais de uma tabela física correspondente (${candidates.join(', ')})`
        );
        unresolved.push(row);
        continue;
      }
    }

    if (!table) {
      const viewNote = row.view ? ' (registro é uma view)' : '';
      logger.warn(
        `  Tabela "${codtable || '(vazio)'}" (table_sys=1 ou export=1) ignorada: nenhuma tabela física correspondente no schema "${TARGET_SCHEMA}"${viewNote}`
      );
      unresolved.push(row);
      continue;
    }

    if (resolvedByTable.has(table)) {
      logger.debug(
        `  ss009 "${codtable}" aponta para "${table}", já mapeada por "${resolvedByTable.get(table)?.codtable}"; duplicidade ignorada`
      );
      continue;
    }

    resolvedByTable.set(table, {
      codtable,
      description: row.descricao,
      table,
    });
  }

  return {
    resolved: Array.from(resolvedByTable.values()).sort((a, b) => a.table.localeCompare(b.table)),
    unresolved,
  };
}

async function readTableColumnMeta(client: Client, tableName: string): Promise<TableColumnMeta[]> {
  const { rows } = await client.query(
    `SELECT a.attname AS "name",
            NOT a.attnotnull AS "nullable",
            a.attidentity AS "identity",
            a.attgenerated AS "generated",
            pg_get_expr(d.adbin, d.adrelid) AS "defaultExpr"
       FROM pg_attribute a
       JOIN pg_class c ON c.oid = a.attrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
      WHERE n.nspname = $1
        AND c.relname = $2
        AND a.attnum > 0
        AND NOT a.attisdropped
      ORDER BY a.attnum`,
    [TARGET_SCHEMA, tableName]
  );
  return rows as TableColumnMeta[];
}

async function readSelectedFkEdges(
  source: Client,
  selected: Set<string>
): Promise<Array<{ child: string; parent: string }>> {
  const { rows } = await source.query(
    `SELECT c.relname AS "child", fc.relname AS "parent"
       FROM pg_constraint con
       JOIN pg_class c ON c.oid = con.conrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = $1
       JOIN pg_class fc ON fc.oid = con.confrelid
       JOIN pg_namespace fn ON fn.oid = fc.relnamespace AND fn.nspname = $1
      WHERE con.contype = 'f'`,
    [TARGET_SCHEMA]
  );
  return (rows as Array<{ child: string; parent: string }>).filter(
    (r) => selected.has(r.child) && selected.has(r.parent)
  );
}

/**
 * Ordena as tabelas para inserção (pais antes dos filhos) conforme as FKs.
 * Tabelas em ciclos são adicionadas ao final; constraints DEFERRABLE resolvem a ordem.
 */
function orderTablesForInsert(
  tables: string[],
  edges: Array<{ child: string; parent: string }>
): string[] {
  const selected = new Set(tables);
  const children = new Map<string, Set<string>>();
  const indegree = new Map<string, number>();
  for (const table of tables) {
    children.set(table, new Set());
    indegree.set(table, 0);
  }

  for (const edge of edges) {
    if (edge.child === edge.parent) continue;
    if (!selected.has(edge.child) || !selected.has(edge.parent)) continue;
    const list = children.get(edge.parent) as Set<string>;
    if (list.has(edge.child)) continue;
    list.add(edge.child);
    indegree.set(edge.child, (indegree.get(edge.child) ?? 0) + 1);
  }

  const queue = tables.filter((t) => (indegree.get(t) ?? 0) === 0).sort();
  const ordered: string[] = [];
  while (queue.length > 0) {
    const current = queue.shift() as string;
    ordered.push(current);
    const next = Array.from(children.get(current) ?? []).sort();
    for (const child of next) {
      const remaining = (indegree.get(child) ?? 0) - 1;
      indegree.set(child, remaining);
      if (remaining === 0) queue.push(child);
    }
    queue.sort();
  }

  if (ordered.length < tables.length) {
    const orderedSet = new Set(ordered);
    const cyclic = tables.filter((t) => !orderedSet.has(t)).sort();
    logger.debug(
      `  → Dependências cíclicas entre ${cyclic.length} tabela(s); ordem será resolvida pelas constraints DEFERRABLE`
    );
    ordered.push(...cyclic);
  }

  return ordered;
}

async function copyTableData(
  source: Client,
  dest: Client,
  tableName: string,
  columns: string[]
): Promise<number> {
  const columnList = columns.map(quoteIdent).join(', ');
  const sourceStream = source.query(
    copyTo(`COPY (SELECT ${columnList} FROM ${qualified(tableName)}) TO STDOUT`)
  );
  const destStream = dest.query(
    copyFrom(`COPY ${qualified(tableName)} (${columnList}) FROM STDIN`)
  );
  await pipeline(sourceStream, destStream);
  return typeof destStream.rowCount === 'number' ? destStream.rowCount : 0;
}

/**
 * Após copiar os dados, avança as sequências das colunas IDENTITY/serial e das colunas
 * com default nextval(...) para o maior valor existente na tabela destino.
 */
async function adjustSequencesForTable(dest: Client, tableName: string): Promise<void> {
  const meta = await readTableColumnMeta(dest, tableName);
  const { rows: ownedRows } = await dest.query(
    `SELECT a.attname AS "column",
            s.relname AS "sequence"
       FROM pg_attribute a
       JOIN pg_class c ON c.oid = a.attrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_depend dep
         ON dep.classid = 'pg_class'::regclass
        AND dep.refclassid = 'pg_class'::regclass
        AND dep.refobjid = c.oid
        AND dep.refobjsubid = a.attnum
        AND dep.deptype IN ('a', 'i')
       JOIN pg_class s ON s.oid = dep.objid AND s.relkind = 'S'
      WHERE n.nspname = $1
        AND c.relname = $2
        AND a.attnum > 0
        AND NOT a.attisdropped`,
    [TARGET_SCHEMA, tableName]
  );

  const targets = new Map<string, Set<string>>();
  const addTarget = (sequence: string, column: string): void => {
    const columns = targets.get(sequence) ?? new Set<string>();
    columns.add(column);
    targets.set(sequence, columns);
  };

  const ownedByColumn = new Map<string, string>();
  for (const row of ownedRows as Array<{ column: string; sequence: string }>) {
    ownedByColumn.set(row.column, row.sequence);
    addTarget(row.sequence, row.column);
  }
  for (const column of meta) {
    if (!column.defaultExpr) continue;
    if (column.identity === 'a' || column.identity === 'd') continue;
    for (const sequence of extractReferencedSequences(column.defaultExpr)) {
      if (!ownedByColumn.has(column.name)) addTarget(sequence, column.name);
    }
  }

  for (const [sequence, columns] of targets) {
    const exists = await dest.query('SELECT to_regclass($1) AS reg', [qualified(sequence)]);
    if (exists.rows[0]?.reg == null) {
      logger.debug(`  → Sequência "${sequence}" não existe no destino; ajuste ignorado`);
      continue;
    }
    let max: bigint | null = null;
    for (const column of columns) {
      const { rows } = await dest.query(
        `SELECT max(${quoteIdent(column)})::text AS "value" FROM ${qualified(tableName)}`
      );
      const value = rows[0]?.value as string | null | undefined;
      if (value == null) continue;
      let parsed: bigint;
      try {
        parsed = BigInt(value);
      } catch {
        continue;
      }
      if (max === null || parsed > max) max = parsed;
    }
    if (max === null) continue;
    await dest.query('SELECT setval($1::regclass, $2::bigint, true)', [
      qualified(sequence),
      max.toString(),
    ]);
    logger.debug(
      `  → Sequência "${sequence}" ajustada para ${max.toString()} (tabela "${tableName}")`
    );
  }
}

/**
 * Exporta os dados das tabelas marcadas com export=1 em public.ss009 do banco fonte
 * para o banco destino. As tabelas selecionadas têm os dados existentes substituídos
 * dentro de uma única transação no destino.
 */
export async function directExportDataFromSourceToDest(
  tableNames?: string[],
  options: DataExportOptions = {}
): Promise<DataExportResult> {
  let source: Client | null = null;
  let dest: Client | null = null;
  let inTransaction = false;
  let flaggedTables = 0;
  let resolvedTables = 0;
  let selectedTables = 0;
  let unresolvedTables = 0;
  let currentStep = 'preparação da exportação de dados';
  let currentTable: ResolvedExportTable | null = null;
  const results: TableDataResult[] = [];

  try {
    logger.info('Exportação de dados: conectando ao banco fonte');
    logger.info(
      `Exportação de dados: banco fonte: ${maskConnectionString(process.env.SUPABASE_SOURCE_URL)}`
    );
    source = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
    await source.connect();
    await source.query('BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY');

    let flagged: FlaggedTableRow[];
    let allTables: SourceTable[];
    if (options.flaggedFromDest) {
      // Ler ss009 do banco destino (dicionários já sincronizados na Fase Dicionário),
      // evitando ler do fonte apenas para descobrir quais tabelas físicas exportar.
      logger.info(
        'Exportação de dados: conectando ao banco destino para leitura de ss009 (dicionários sincronizados)'
      );
      dest = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
      await dest.connect();
      logger.info(
        'Exportação de dados: consultando registros com (export=1) em "public.ss009" do destino'
      );
      flagged = await readFlaggedTablesFromDest(dest);
      flaggedTables = flagged.length;
      allTables = await readSourceTables(dest);
    } else {
      logger.info(
        'Exportação de dados: consultando registros com (export=1) em "public.ss009" do fonte'
      );
      flagged = await readFlaggedTables(source, 'export-only');
      flaggedTables = flagged.length;
      allTables = await readSourceTables(source);
    }
    currentStep = 'resolução das tabelas marcadas com export=1';
    const { resolved, unresolved } = await resolveFlaggedTables(allTables, flagged);
    resolvedTables = resolved.length;
    unresolvedTables = unresolved.length;
    logger.info(
      `Tabelas com ss009.export=1: ${flagged.length} registro(s); ${resolved.length} tabela(s) física(s) resolvida(s); ${unresolved.length} ignorada(s) sem tabela física`
    );

    let selected = resolved;
    if (tableNames && tableNames.length > 0) {
      const wanted = Array.from(new Set(tableNames.map((n) => n.trim()).filter(Boolean)));
      const wantedSet = new Set(wanted);
      selected = resolved.filter((t) => wantedSet.has(t.table));
      if (options.warnUnselected) {
        const resolvedSet = new Set(resolved.map((t) => t.table));
        for (const name of wanted) {
          if (!resolvedSet.has(name)) {
            logger.warn(
              `  Tabela "${name}" solicitada no filtro não será exportada: não está marcada com export=1 em ss009 ou não foi resolvida`
            );
          }
        }
      }
      logger.info(
        `Filtro de dados: ${selected.length} de ${resolved.length} tabela(s) marcada(s) com export=1 selecionada(s)`
      );
    }
    selectedTables = selected.length;

    if (selected.length === 0) {
      await source.query('ROLLBACK');
      const message =
        'Nenhuma tabela marcada com export=1 em ss009 foi selecionada para exportação de dados';
      logger.warn(message);
      return {
        success: true,
        message,
        flaggedTables,
        resolvedTables,
        selectedTables: 0,
        copiedTables: 0,
        skippedTables: 0,
        unresolvedTables,
        rowsCopied: 0,
        results: [],
      };
    }

    logger.info(
      `Exportação de dados: banco destino: ${maskConnectionString(process.env.SUPABASE_DEST_URL)}`
    );
    dest = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
    await dest.connect();
    await dest.query('BEGIN');
    inTransaction = true;
    logger.info('Exportação de dados: transação iniciada no banco destino (BEGIN)');
    await dest.query('SET CONSTRAINTS ALL DEFERRED');

    const selectedSet = new Set(selected.map((t) => t.table));
    currentStep = 'ordenação das tabelas por dependências (FKs)';
    const edges = await readSelectedFkEdges(source, selectedSet);
    const orderedNames = orderTablesForInsert(
      selected.map((t) => t.table),
      edges
    );
    const infoByTable = new Map(selected.map((t) => [t.table, t]));
    const ordered: ResolvedExportTable[] = orderedNames
      .map((name) => infoByTable.get(name))
      .filter((item): item is ResolvedExportTable => Boolean(item));

    interface PlannedCopy {
      info: ResolvedExportTable;
      columns: string[];
    }
    const planned: PlannedCopy[] = [];
    for (const info of ordered) {
      currentTable = info;
      currentStep = `verificação da tabela "${info.table}" no destino`;
      if (!(await tableExists(dest, TARGET_SCHEMA, info.table))) {
        const reason = 'tabela não existe no banco destino (execute a sincronização de estrutura primeiro)';
        results.push({
          table: info.table,
          codtable: info.codtable,
          description: info.description,
          success: false,
          skipped: true,
          reason,
        });
        logger.warn(`  Tabela "${info.table}" (ss009 "${info.codtable}") ignorada: ${reason}`);
        continue;
      }

      const sourceColumns = await readTableColumnMeta(source, info.table);
      const destColumns = await readTableColumnMeta(dest, info.table);
      const copyColumns = sourceColumns
        .filter((c) => c.generated === '')
        .map((c) => c.name);
      if (copyColumns.length === 0) {
        throw new Error(`tabela "${info.table}" não possui colunas copiáveis na origem`);
      }

      const destByName = new Map(destColumns.map((c) => [c.name, c]));
      const missingInDest = copyColumns.filter((c) => !destByName.has(c));
      if (missingInDest.length > 0) {
        throw new Error(
          `tabela destino "${info.table}" não possui a(s) coluna(s) da origem: ${missingInDest.join(', ')}`
        );
      }
      const copySet = new Set(copyColumns);
      const blockingExtra = destColumns.filter(
        (c) =>
          !copySet.has(c.name) &&
          c.generated === '' &&
          c.identity === '' &&
          !c.nullable &&
          !c.defaultExpr
      );
      if (blockingExtra.length > 0) {
        throw new Error(
          `tabela destino "${info.table}" possui coluna(s) obrigatória(s) sem default ausente(s) na origem: ${blockingExtra
            .map((c) => c.name)
            .join(', ')}`
        );
      }

      planned.push({ info, columns: copyColumns });
    }

    currentTable = null;
    logger.info(
      `Exportação de dados: ${planned.length} tabela(s) pronta(s) para cópia; desativando triggers de usuário no destino`
    );
    // Triggers de usuário (auditoria, validações, funções auxiliares) não devem executar
    // durante a carga dos dados: a cópia precisa ser fiel aos dados da origem.
    for (const item of planned) {
      currentTable = item.info;
      currentStep = `desativação dos triggers de usuário da tabela "${item.info.table}" no destino`;
      await dest.query(`ALTER TABLE ${qualified(item.info.table)} DISABLE TRIGGER USER`);
    }
    logger.info(
      `Exportação de dados: triggers de usuário desativados em ${planned.length} tabela(s) do destino`
    );

    currentTable = null;
    logger.info(
      `Exportação de dados: removendo dados existentes no destino nas ${planned.length} tabela(s) selecionada(s)`
    );
    for (const item of [...planned].reverse()) {
      currentTable = item.info;
      currentStep = `remoção dos dados existentes da tabela "${item.info.table}"`;
      const { rows } = await dest.query(
        `SELECT EXISTS (SELECT 1 FROM ${qualified(item.info.table)} LIMIT 1) AS has_rows`
      );
      if (rows[0]?.has_rows) {
        await dest.query(`DELETE FROM ${qualified(item.info.table)}`);
        logger.info(`  → Dados existentes removidos de "${item.info.table}"`);
      } else {
        logger.debug(`  → Tabela "${item.info.table}" sem dados no destino`);
      }
    }

    logger.info(`[Fase Dados] Copiando ${planned.length} tabela(s) da origem para o destino`);
    let copiedTables = 0;
    let rowsCopied = 0;
    let position = 0;
    for (const item of planned) {
      position += 1;
      currentTable = item.info;
      currentStep = `cópia dos dados da tabela "${item.info.table}"`;
      logger.info(
        `[Dados ${position}/${planned.length}] Copiando "${item.info.table}" (ss009 "${item.info.codtable}")`
      );
      const startedAt = Date.now();
      const rows = await copyTableData(source, dest, item.info.table, item.columns);
      await adjustSequencesForTable(dest, item.info.table);
      copiedTables += 1;
      rowsCopied += rows;
      results.push({
        table: item.info.table,
        codtable: item.info.codtable,
        description: item.info.description,
        success: true,
        rowsCopied: rows,
      });
      logger.success(
        `  → "${item.info.table}": ${rows} linha(s) copiada(s) em ${Date.now() - startedAt}ms`
      );
    }

    currentTable = null;
    currentStep = 'validação das constraints diferidas no destino (SET CONSTRAINTS ALL IMMEDIATE)';
    logger.info('Exportação de dados: validando constraints diferidas (SET CONSTRAINTS ALL IMMEDIATE)');
    await dest.query('SET CONSTRAINTS ALL IMMEDIATE');

    logger.info(
      `Exportação de dados: reativando triggers de usuário no destino (${planned.length} tabela(s))`
    );
    for (const item of planned) {
      currentTable = item.info;
      currentStep = `reativação dos triggers de usuário da tabela "${item.info.table}" no destino`;
      await dest.query(`ALTER TABLE ${qualified(item.info.table)} ENABLE TRIGGER USER`);
    }
    logger.info(
      `Exportação de dados: triggers de usuário reativados em ${planned.length} tabela(s) do destino`
    );

    currentTable = null;
    currentStep = 'confirmação da transação de dados';
    await dest.query('COMMIT');
    inTransaction = false;
    logger.info('Exportação de dados: transação confirmada no banco destino (COMMIT)');
    try {
      await source.query('ROLLBACK');
    } catch {
      /* ignore */
    }

    const skippedTables = results.filter((r) => r.skipped).length;
    const message = `Exportação de dados concluída: ${copiedTables} tabela(s) copiada(s), ${rowsCopied} linha(s), ${skippedTables} ignorada(s) no destino, ${unresolvedTables} sem tabela física`;
    logger.success(message);
    return {
      success: true,
      message,
      flaggedTables,
      resolvedTables,
      selectedTables,
      copiedTables,
      skippedTables,
      unresolvedTables,
      rowsCopied,
      results,
    };
  } catch (error) {
    if (inTransaction && dest) {
      try {
        await dest.query('ROLLBACK');
        logger.warn('Exportação de dados: transação revertida no banco destino (ROLLBACK)');
      } catch {
        /* ignore */
      }
    }
    if (source) {
      try {
        await source.query('ROLLBACK');
      } catch {
        /* ignore */
      }
    }
    const errorMessage = toMessage(error);
    logger.error(`Falha ao exportar dados (${currentStep}): ${errorMessage}`);
    if (currentTable && !results.some((r) => r.table === currentTable?.table && r.success)) {
      results.push({
        table: currentTable.table,
        codtable: currentTable.codtable,
        description: currentTable.description,
        success: false,
        error: errorMessage,
      });
    }
    for (const result of results) {
      if (result.skipped) continue;
      result.success = false;
      if (!result.error) result.error = 'Transação de dados revertida (rollback)';
    }
    return {
      success: false,
      message: 'Erro na exportação de dados (transação revertida)',
      error: errorMessage,
      flaggedTables,
      resolvedTables,
      selectedTables,
      copiedTables: 0,
      skippedTables: results.filter((r) => r.skipped).length,
      unresolvedTables,
      rowsCopied: 0,
      results,
    };
  } finally {
    if (source) {
      try {
        await source.end();
        logger.debug('Exportação de dados: conexão com o banco fonte encerrada');
      } catch {
        /* ignore */
      }
    }
    if (dest) {
      try {
        await dest.end();
        logger.debug('Exportação de dados: conexão com o banco destino encerrada');
      } catch {
        /* ignore */
      }
    }
  }
}

// ---------------------------------------------------------------------------
// API pública (mantém os nomes usados pelo CLI)
// ---------------------------------------------------------------------------

function logDataPhaseResult(data: DataExportResult): void {
  logger.info(
    `Dados (ss009.export=1): ${data.copiedTables} tabela(s) copiada(s), ${data.rowsCopied} linha(s), ` +
      `${data.skippedTables} ignorada(s), ${data.unresolvedTables} sem tabela física`
  );
}

async function runDataExportForStructures(
  snapshot: SourceSnapshot,
  tableNames?: string[]
): Promise<DataExportResult> {
  // Identificar tabelas marcadas com export=1 no banco fonte (ss009)
  // Independente de o destino estar vazio ou não - dados vêm sempre da fonte
  const source = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
  await source.connect();
  try {
    const flaggedTablesResult = await readFlaggedTables(source, 'export-only');
    const flaggedTableNames = flaggedTablesResult.map((t) => t.codtable);

    if (flaggedTableNames.length === 0) {
      logger.warn('Exportação de dados: nenhuma tabela com ss009.export=1 encontrada no banco fonte');
      return {
        success: true,
        message: 'Fase de dados pulada: nenhuma tabela marcada com export=1 no banco fonte',
        copiedTables: 0,
        rowsCopied: 0,
        skippedTables: 0,
        unresolvedTables: 0,
        flaggedTables: 0,
        resolvedTables: 0,
        selectedTables: 0,
        results: [],
      };
    }

    // Quando há um conjunto de tabelas processadas no sync, exportar dados apenas
    // dessas tabelas, respeitando o filtro informado ao comando.
    // Não filtrar por codtable: a função resolve os codtables de ss009 para os
    // nomes físicos e espera receber nomes físicos no filtro.
    logger.info(
      `Exportação de dados: iniciando fase de dados (${flaggedTableNames.length} tabela(s) com ss009.export=1 do fonte)` +
        (tableNames && tableNames.length > 0 ? `, filtro: ${tableNames.join(', ')}` : '')
    );
    return directExportDataFromSourceToDest(tableNames, {
      warnUnselected: false,
      flaggedFromDest: false,
    });
  } finally {
    try { await source.end(); } catch { /* ignore */ }
  }
}

async function applySchema(
  tableNames: string[] | undefined,
  successMessage: string
): Promise<SyncResult> {
  let destForDeps: Client | null = null;
  try {
    // Quando há filtro explícito de tabelas, respeita a seleção do usuário
    // e processa em um único estágio (comportamento anterior).
    if (tableNames && tableNames.length > 0) {
      destForDeps = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
      await destForDeps.connect();

      const snapshot = await readSourceStructures(tableNames, destForDeps);
      const outcome = await applyStructuresToDest(snapshot);
      if (!outcome.success) {
        try { await destForDeps?.end(); } catch { /* ignore */ }
        return {
          success: false,
          message: 'Erro na sincronização direta banco-a-banco (transação revertida)',
          error: outcome.error,
          results: outcome.results,
        };
      }

      const tablesValidated = await validateTablesExistInDestination(snapshot, destForDeps);
      if (!tablesValidated.success) {
        try { await destForDeps?.end(); } catch { /* ignore */ }
        return {
          success: false,
          message: `${successMessage}: validação falhou - algumas tabelas não foram encontradas no destino após a aplicação de estrutura`,
          error: tablesValidated.error,
          tablesProcessed: snapshot.structures.length,
          results: outcome.results,
          data: undefined,
        };
      }

      const data = await runDataExportForStructures(snapshot, tableNames);
      logDataPhaseResult(data);
      if (!data.success) {
        try { await destForDeps?.end(); } catch { /* ignore */ }
        return {
          success: false,
          message: `${successMessage}: estrutura aplicada com sucesso, mas falhou a exportação de dados`,
          error: data.error,
          tablesProcessed: snapshot.structures.length,
          results: outcome.results,
          data: undefined,
        };
      }

      try { await destForDeps?.end(); } catch { /* ignore */ }

      return {
        success: true,
        message: successMessage,
        tablesProcessed: snapshot.structures.length,
        results: outcome.results,
        data: undefined,
      };
    }

    // ---------------------------------------------------------------
    // Sem filtro explícito: processamento em DOIS ESTÁGIOS
    //
    // Estágio 1: Todas as tabelas com ss009.table_sys = 1 (tabelas de
    //   sistema) e seus objetos dependentes são executadas inicialmente
    //   e exportadas para o destino.
    // Estágio 2: Após a finalização do estágio 1, os demais objetos
    //   (export = 1, table_sys <> 1) são criados no destino utilizando
    //   as tabelas de sistema já presentes no destino.
    // ---------------------------------------------------------------

    const sourceForFlagged = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
    await sourceForFlagged.connect();

    let systemTableNames: string[] = [];
    let dataOnlyTableNames: string[] = [];

    try {
      // 1a. Tabelas de sistema (table_sys = 1) — processadas primeiro
      const systemRows = await readSystemTablesFromDictionary(sourceForFlagged);
      const allTables = await readSourceTables(sourceForFlagged);
      const { resolved: systemResolved, unresolved: systemUnresolved } =
        await resolveFlaggedTables(
          allTables,
          systemRows.map((r) => ({ codtable: String(r.codtable ?? ''), descricao: null, view: 0 }))
        );
      systemTableNames = systemResolved.map((t) => t.table);
      logger.info(
        `Estágio 1/2 (sistema): ${systemRows.length} registro(s) com table_sys=1 em ss009, ` +
          `${systemResolved.length} tabela(s) física(s) resolvida(s), ${systemUnresolved.length} ignorada(s)`
      );

      // 1b. Tabelas de dados apenas (export = 1, table_sys <> 1) — processadas depois
      const dataRows = await readDataOnlyTablesFromDictionary(sourceForFlagged);
      const { resolved: dataResolved, unresolved: dataUnresolved } =
        await resolveFlaggedTables(
          allTables,
          dataRows.map((r) => ({ codtable: String(r.codtable ?? ''), descricao: null, view: 0 }))
        );
      dataOnlyTableNames = dataResolved.map((t) => t.table);
      logger.info(
        `Estágio 2/2 (dados): ${dataRows.length} registro(s) com export=1 (não-sistema) em ss009, ` +
          `${dataResolved.length} tabela(s) física(s) resolvida(s), ${dataUnresolved.length} ignorada(s)`
      );
    } finally {
      try { await sourceForFlagged.end(); } catch { /* ignore */ }
    }

    // ---------------------------------------------------------------
    // ESTÁGIO 1: Tabelas de sistema (table_sys = 1) + dependentes
    // ---------------------------------------------------------------
    if (systemTableNames.length > 0) {
      logger.info(
        `=== ESTÁGIO 1/2: aplicando ${systemTableNames.length} tabela(s) de sistema (table_sys=1) + dependentes ===`
      );
      const stage1 = await processTableStage(systemTableNames, 'tabelas de sistema');
      if (!stage1.success) {
        return {
          success: false,
          message: `${successMessage}: falha no estágio 1 (tabelas de sistema) - ${stage1.message}`,
          error: stage1.error,
          tablesProcessed: stage1.tablesProcessed,
          results: stage1.results,
          data: stage1.data,
        };
      }
      logger.success(`=== ESTÁGIO 1/2 concluído: ${stage1.tablesProcessed} tabela(s) de sistema processada(s) ===`);
    } else {
      logger.info('=== ESTÁGIO 1/2: nenhuma tabela de sistema (table_sys=1) encontrada; pulando ===');
    }

    // ---------------------------------------------------------------
    // ESTÁGIO 2: Tabelas de dados (export=1, não-sistema) usando as
    // tabelas de sistema já presentes no destino
    // ---------------------------------------------------------------
    if (dataOnlyTableNames.length > 0) {
      logger.info(
        `=== ESTÁGIO 2/2: aplicando ${dataOnlyTableNames.length} tabela(s) de dados (export=1, não-sistema) ===`
      );
      const stage2 = await processTableStage(dataOnlyTableNames, 'tabelas de dados');
      if (!stage2.success) {
        return {
          success: false,
          message: `${successMessage}: falha no estágio 2 (tabelas de dados) - ${stage2.message}`,
          error: stage2.error,
          tablesProcessed: stage2.tablesProcessed,
          results: stage2.results,
          data: stage2.data,
        };
      }
      logger.success(`=== ESTÁGIO 2/2 concluído: ${stage2.tablesProcessed} tabela(s) de dados processada(s) ===`);
    } else {
      logger.info('=== ESTÁGIO 2/2: nenhuma tabela de dados (export=1, não-sistema) encontrada; pulando ===');
    }

    logger.success(
      `${successMessage}: ${systemTableNames.length + dataOnlyTableNames.length} tabela(s) processada(s) em dois estágios`
    );

    return {
      success: true,
      message: successMessage,
      tablesProcessed: systemTableNames.length + dataOnlyTableNames.length,
      results: [],
      data: undefined,
    };
  } catch (error) {
    try { await destForDeps?.end(); } catch { /* ignore */ }
    const message = toMessage(error);
    logger.error(`Erro na sincronização direta banco-a-banco: ${message}`);
    return {
      success: false,
      message: 'Erro na sincronização direta banco-a-banco',
      error: message,
      results: [],
    };
  }
}

/**
 * Lê a estrutura (DDL) do banco fonte, aplica no banco destino e exporta os dados
 * das tabelas marcadas com export=1 em public.ss009.
 */
export async function directExportFromSourceToDest(tableNames?: string[]): Promise<SyncResult> {
  return applySchema(tableNames, 'Exportacao direta banco-a-banco concluida');
}

/**
 * Aplica no banco destino a estrutura do banco fonte (e dados com ss009.export=1),
 * opcionalmente filtrando por tabelas.
 */
export async function directImportFromSourceToDest(tableNames?: string[]): Promise<SyncResult> {
  return applySchema(tableNames, 'Importacao direta banco-a-banco concluida');
}

/**
 * Sincronização completa: lê a estrutura do banco fonte, aplica no banco destino
 * e exporta os dados das tabelas marcadas com export=1 em public.ss009.
 */
export async function directSyncFromSourceToDest(tableNames?: string[]): Promise<SyncResult> {
  let destForDeps: Client | null = null;
  try {
    logger.info('Iniciando sincronizacao direta banco-a-banco');

    // Fase 0: Identificar tabelas marcadas em ss009 (table_sys=1 ou export=1)
    // A lista completa de tabelas do banco é lida apenas para comparação/resolução de nomes físicos,
    // não para determinar o que será processado.
    let tablesToProcess: string[] | undefined = tableNames;
    if (!tableNames || tableNames.length === 0) {
      logger.info('Fase 0/3: Lendo ss009 do banco fonte para identificar tabelas marcadas para exportacao');
      const sourceForFlagged = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
      await sourceForFlagged.connect();
      try {
        const flagged = await readFlaggedTables(sourceForFlagged);
        const allTables = await readSourceTables(sourceForFlagged);
        const { resolved } = await resolveFlaggedTables(
          allTables,
          flagged.map((r) => ({ codtable: String(r.codtable ?? ''), descricao: null, view: 0 }))
        );
        tablesToProcess = resolved.map((t) => t.table);
        logger.info(
          `Fase 0/3 concluida: ${flagged.length} registro(s) em ss009, ${resolved.length} tabela(s) fisica(s) resolvida(s) para processamento`
        );
      } finally {
        try { await sourceForFlagged.end(); } catch { /* ignore */ }
      }
    }

    // Conectar ao destino para leitura de dependências (FKs, sequências, triggers)
    // que devem ser analisadas no banco destino, não no fonte.
    destForDeps = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
    await destForDeps.connect();

    logger.info('Fase 1/3: Lendo estrutura do banco fonte');
    const snapshot = await readSourceStructures(tablesToProcess, destForDeps);
    const structures = snapshot.structures;
    logger.success(
      `Fase 1/3 concluida: ${structures.length} tabela(s) e ${snapshot.sequences.length} sequência(s) lida(s) do banco fonte`
    );

    logger.info('Fase 2/3: Aplicando estrutura no banco destino');
    const outcome = await applyStructuresToDest(snapshot);
    if (!outcome.success) {
      try { await destForDeps?.end(); } catch { /* ignore */ }
      return {
        success: false,
        message: 'Erro na sincronizacao direta banco-a-banco (transacao revertida)',
        error: outcome.error,
        results: outcome.results,
      };
    }
    logger.success(
      `Fase 2/3 concluida: ${structures.length} tabela(s) e ${snapshot.sequences.length} sequência(s) aplicada(s) no banco destino`
    );

    logger.info('Fase 3/3: Exportando dados das tabelas com ss009.export=1');
    const data = await runDataExportForStructures(snapshot, tablesToProcess);
    logDataPhaseResult(data);
    if (!data.success) {
      try { await destForDeps?.end(); } catch { /* ignore */ }
      return {
        success: false,
        message: 'Sincronizacao direta banco-a-banco: estrutura aplicada, mas falhou a exportação de dados',
        error: data.error,
        tablesProcessed: structures.length,
        exportedTables: structures.length,
        importedTables: structures.length,
        results: outcome.results,
        data,
      };
    }
    logger.success(`Fase 3/3 concluida: exportação de dados concluída`);

    try { await destForDeps?.end(); } catch { /* ignore */ }

    return {
      success: true,
      message: 'Sincronizacao direta banco-a-banco concluida com sucesso',
      tablesProcessed: structures.length,
      exportedTables: structures.length,
      importedTables: structures.length,
      results: outcome.results,
      data,
    };
  } catch (error) {
    try { await destForDeps?.end(); } catch { /* ignore */ }
    const message = toMessage(error);
    logger.error(`Erro na sincronizacao direta banco-a-banco: ${message}`);
    return {
      success: false,
      message: 'Erro na sincronizacao direta banco-a-banco',
      error: message,
      results: [],
    };
  }
}

/**
 * Remove todas as tabelas, views e objetos de sequência do banco destino cujos
 * nomes existem no catálogo do destino (pg_*) E são confirmados como de sistema
 * na origem (ss009.table_sys = 1 ou ss009.export = 1).
 *
 * A ordem de remoção segue dependências para evitar erros de "não pode ser
 * removido porque outros objetos dependem dele":
 *
 * 1. Views dependentes (destino)
 * 2. Constraints FK que referenciam as tabelas alvo (destino)
 * 3. Tabelas (destino) — sequências OWNED BY são removidas automaticamente
 *
 * Cada objeto é removido em sua própria sessão, com retry para dependências
 * residuais. A remoção usa um pool de sessões independentes (padrão: 10
 * simultâneas, configurável por FLUENT_SYNC_CONCURRENCY).
 */
export async function directDropSystemObjects(
  dest: Client
): Promise<DropResult> {
  const result: DropResult = {
    success: true,
    message: 'Remoção dos objetos de sistema do catálogo (views, sequências, tabelas).',
    droppedTables: [],
    droppedViews: [],
    droppedConstraints: [],
    results: [],
  };
  const concurrency = getSyncConcurrency();

  // ------------------------------------------------------------------
  // 1. Coletar tabelas existentes no destino (catálogo pg_*)
  // ------------------------------------------------------------------
  const destTables = await dest.query(
    `SELECT c.relname AS name
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relkind = 'r'
        AND NOT c.relispartition
      ORDER BY c.relname`,
    [TARGET_SCHEMA]
  );

  const destTableNames = (destTables.rows as Array<{ name: string }>).map(
    (r) => r.name
  );

  if (destTableNames.length === 0) {
    result.message = 'Nenhuma tabela de sistema (prefixo ss*) encontrada no destino.';
    return result;
  }

  logger.info(
    `Drop sistema: ${destTableNames.length} tabela(s) de sistema (ss*) encontrada(s) no destino para remoção.`
  );

  const tablesToDrop = destTableNames.sort((a, b) => b.localeCompare(a));
  const tablesToDropSet = new Set(tablesToDrop);

  // ------------------------------------------------------------------
  // 2. Coletar views no destino com prefixo ss* (para dropar primeiro)
  // ------------------------------------------------------------------
  const destViews = await dest.query(
    `SELECT c.relname AS view_name,
            c.relkind AS relkind,
            pg_get_viewdef(c.oid) AS view_def
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relkind IN ('v', 'm')
        AND c.relname LIKE 'ss%'
      ORDER BY c.relname`,
    [TARGET_SCHEMA]
  );

  const viewNamesToDrop: string[] = [];

  for (const v of destViews.rows as Array<Record<string, unknown>>) {
    viewNamesToDrop.push(String(v['view_name']));
  }

  // Dropar views em passadas paralelas: views que dependem de outras views
  // falham na primeira passada e são tentadas novamente nas seguintes.
  let viewsRemaining = [...viewNamesToDrop];
  while (viewsRemaining.length > 0) {
    const viewItems = [...viewsRemaining];
    const viewRun = await runWithSessions(viewItems, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (viewName, client) => {
        const viewResult = await client.query(
          `SELECT c.relkind
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname = $1
              AND n.nspname = $2
              AND c.relkind IN ('v', 'm')`,
          [viewName, TARGET_SCHEMA]
        );
        if (viewResult.rows.length === 0) {
          return { outcome: 'gone' as const };
        }
        const relkind = String(viewResult.rows[0]['relkind']);
        if (relkind === 'm') {
          await client.query(`DROP MATERIALIZED VIEW IF EXISTS ${qualified(viewName)}`);
        } else {
          await client.query(`DROP VIEW IF EXISTS ${qualified(viewName)}`);
        }
        return { outcome: 'dropped' as const };
      },
    });

    const resolvedThisPass = new Set<string>();
    for (const r of viewRun) {
      const viewName = viewItems[r.index];
      if (r.ok) {
        resolvedThisPass.add(viewName);
        if (r.value?.outcome === 'dropped') {
          result.droppedViews.push(viewName);
          logger.info(`  View removida "${viewName}".`);
        }
      } else {
        logger.debug(`  View "${viewName}" adiada: ${toMessage(r.error)}`);
      }
    }
    if (resolvedThisPass.size === 0) {
      for (const viewName of viewsRemaining) {
        logger.warn(`  Falha ao remover view "${viewName}" (dependência não satisfeita ou erro de SQL).`);
      }
      break;
    }
    viewsRemaining = viewsRemaining.filter((v) => !resolvedThisPass.has(v));
  }

  // ------------------------------------------------------------------
  // 3. Coletar OIDs das tabelas existentes e sequências OWNED BY
  // ------------------------------------------------------------------
  const tableOids = new Map<string, number>();
  const tableOidRows = await dest.query(
    `SELECT c.relname, c.oid
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relkind IN ('r', 'p')
        AND c.relname = ANY($2::text[])`,
    [TARGET_SCHEMA, tablesToDrop]
  );
  for (const row of tableOidRows.rows as Array<Record<string, unknown>>) {
    tableOids.set(String(row['relname']), Number(row['oid']));
  }
  for (const tableName of tablesToDrop) {
    if (!tableOids.has(tableName)) {
      logger.debug(`  Tabela "${tableName}" já não existe no destino; ignorada.`);
    }
  }

  const orderedTables = Array.from(tableOids.keys()).sort();
  const targetOids = Array.from(tableOids.values());
  const failedTables: string[] = [];

  if (orderedTables.length === 0) {
    logger.info('Drop sistema: nenhuma tabela sinalizada existe no destino.');
  } else {
    logger.info(
      `Drop sistema: ${orderedTables.length} tabela(s) em remoção — ${concurrency} sessões simultâneas.`
    );

    // 3a. Sequências propriedade das tabelas (serão removidas com as tabelas)
    const ownedSequencesByTable = new Map<string, string[]>();
    const seqRows = await dest.query(
      `SELECT t.relname AS table_name, s.relname AS seqname
         FROM pg_depend d
         JOIN pg_class s ON s.oid = d.objid
         JOIN pg_class t ON t.oid = d.refobjid
        WHERE d.refobjid = ANY($1::oid[])
          AND d.deptype = 'a'
          AND s.relkind = 'S'`,
      [targetOids]
    );
    for (const row of seqRows.rows as Array<Record<string, unknown>>) {
      const tableName = String(row['table_name']);
      const seqName = String(row['seqname']);
      const list = ownedSequencesByTable.get(tableName) ?? [];
      list.push(seqName);
      ownedSequencesByTable.set(tableName, list);
    }

    // 4. Fase de FKs: remover todas as FKs que referenciam as tabelas alvo,
    // agrupadas por tabela filha para evitar conflitos entre sessões.
    const fkRows = await dest.query(
      `SELECT con.conname,
              child.relname AS child_table,
              parent.relname AS parent_table
         FROM pg_constraint con
         JOIN pg_class child ON child.oid = con.conrelid
         JOIN pg_class parent ON parent.oid = con.confrelid
         JOIN pg_namespace cn ON cn.oid = child.relnamespace
        WHERE con.contype = 'f'
          AND con.confrelid = ANY($1::oid[])
          AND cn.nspname = $2
        ORDER BY child.relname, con.conname`,
      [targetOids, TARGET_SCHEMA]
    );
    const fksByChild = new Map<string, string[]>();
    for (const row of fkRows.rows as Array<Record<string, unknown>>) {
      const childTable = String(row['child_table']);
      const conName = String(row['conname']);
      const list = fksByChild.get(childTable) ?? [];
      list.push(conName);
      fksByChild.set(childTable, list);
    }

    if (fksByChild.size > 0) {
      const fkItems = Array.from(fksByChild.entries()).map(([childTable, constraints]) => ({
        childTable,
        constraints,
      }));
      logger.info(
        `Drop sistema: removendo ${fkRows.rows.length} FK(s) em ${fkItems.length} tabela(s) — ${concurrency} sessões simultâneas.`
      );
      const fkRun = await runWithSessions(fkItems, {
        concurrency,
        createSession: createDestWorkerSession,
        stopOnError: false,
        handler: async (item, client) => {
          const dropped: string[] = [];
          const failed: Array<{ name: string; error: string }> = [];
          for (const conName of item.constraints) {
            try {
              await client.query(
                `ALTER TABLE ${qualified(item.childTable)} DROP CONSTRAINT IF EXISTS ${quoteIdent(conName)}`
              );
              dropped.push(conName);
            } catch (error) {
              failed.push({ name: conName, error: toMessage(error) });
            }
          }
          return { childTable: item.childTable, dropped, failed };
        },
      });
      for (const r of fkRun) {
        const item = fkItems[r.index];
        if (!r.ok || !r.value) {
          logger.warn(
            `  Falha ao remover constraints FK da tabela "${item.childTable}": ${toMessage(r.error)}`
          );
          continue;
        }
        for (const conName of r.value.dropped) {
          result.droppedConstraints.push(`${item.childTable}.${conName}`);
          logger.info(`  Constraint FK removida "${conName}" em "${item.childTable}".`);
        }
        for (const failure of r.value.failed) {
          logger.warn(`  Falha ao remover constraint FK "${failure.name}": ${failure.error}`);
        }
      }
    }

    // 5. Fase de tabelas: sem FKs entre as tabelas alvo (removidas acima),
    // todas podem ser removidas em paralelo; cada DROP TABLE elimina também
    // suas sequências OWNED BY e constraints próprias.
    const tableRun = await runWithSessions(orderedTables, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (tableName, client) => {
        await client.query(`DROP TABLE IF EXISTS ${qualified(tableName)}`);

        const droppedSequences: string[] = [];
        const sequenceWarnings: string[] = [];
        for (const seqName of ownedSequencesByTable.get(tableName) ?? []) {
          const seqStillExists = await client.query(
            `SELECT 1
               FROM pg_class c
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = $1
                AND c.relname = $2
                AND c.relkind = 'S'`,
            [TARGET_SCHEMA, seqName]
          );
          if (seqStillExists.rows.length === 0) {
            droppedSequences.push(seqName);
            continue;
          }
          try {
            await client.query(`DROP SEQUENCE IF EXISTS ${qualified(seqName)}`);
            droppedSequences.push(seqName);
          } catch (error) {
            sequenceWarnings.push(
              `Falha ao remover sequência "${seqName}": ${toMessage(error)}`
            );
          }
        }
        return { tableName, droppedSequences, sequenceWarnings };
      },
    });

    for (const r of tableRun) {
      const tableName = orderedTables[r.index];
      if (!r.ok || !r.value) {
        logger.warn(`  Falha ao remover tabela "${tableName}": ${toMessage(r.error)}`);
        failedTables.push(tableName);
        continue;
      }
      result.droppedTables.push(tableName);
      logger.info(`  Tabela removida "${tableName}".`);
      for (const seqName of r.value.droppedSequences) {
        result.droppedTables.push(seqName);
        logger.info(
          `  Sequência removida "${seqName}" (removida automaticamente com a tabela "${tableName}").`
        );
      }
      for (const warning of r.value.sequenceWarnings) {
        logger.warn(`  ${warning}`);
      }
    }
  }

  // ------------------------------------------------------------------
  // 5. Retry para tabelas que falharam por dependências (segunda passagem)
  // ------------------------------------------------------------------
  if (failedTables.length > 0) {
    logger.info(`Drop sistema: ${failedTables.length} tabela(s) pendentes de retry por dependências.`);
    const retryFailed: string[] = [];
    for (const tableName of failedTables) {
      const tableOidResult = await dest.query(
        `SELECT oid FROM pg_class WHERE relname = $1 AND relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $2)`,
        [tableName, TARGET_SCHEMA]
      );
      const tableOid = tableOidResult.rows?.[0]?.oid;
      if (!tableOid) continue; // já foi removida entrementes

      // Tentar remover views dependentes restantes
      const depViews = await dest.query(
        `SELECT c.relname, c.relkind
           FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = $1
            AND c.relkind IN ('v', 'm')
            AND pg_get_viewdef(c.oid) LIKE $2`,
        [TARGET_SCHEMA, `%${tableName}%`]
      );
      for (const v of depViews.rows as Array<Record<string, unknown>>) {
        const viewName = String(v['relname']);
        const relkind = String(v['relkind']);
        try {
          if (relkind === 'm') {
            await dest.query(`DROP MATERIALIZED VIEW IF EXISTS ${qualified(viewName)}`);
          } else {
            await dest.query(`DROP VIEW IF EXISTS ${qualified(viewName)}`);
          }
          result.droppedViews.push(viewName);
          logger.info(`  View removida (retry) "${viewName}".`);
        } catch (error) {
          logger.warn(`  Falha ao remover view (retry) "${viewName}": ${toMessage(error)}`);
        }
      }

      // Tentar remover FKs restantes que referenciam esta tabela
      const fkResult2 = await dest.query(
        `SELECT conname, conrelid FROM pg_constraint WHERE confrelid = $1 AND contype = 'f'`,
        [tableOid]
      );
      for (const fk of fkResult2.rows as Array<Record<string, unknown>>) {
        const conName = String(fk['conname']);
        const childOid = Number(fk['conrelid']);
        const childResult = await dest.query(
          `SELECT nspname || '.' || relname FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE c.oid = $1`,
          [childOid]
        );
        const childTableRow = childResult.rows?.[0] as Record<string, unknown> | undefined;
        const childTableFull =
          childTableRow
            ? String(
                childTableRow.nspname ||
                  childTableRow.relname ||
                  childTableRow['?column?'] ||
                  ''
              )
            : '';
        if (!childTableFull) continue;
        const childTable = childTableFull.split('.').pop() ?? childTableFull;
        try {
          await dest.query(`ALTER TABLE ${qualified(childTable)} DROP CONSTRAINT ${conName}`);
          result.droppedConstraints.push(`${childTable}.${conName}`);
          logger.info(`  Constraint FK removida (retry) "${conName}" em "${childTable}".`);
        } catch (error) {
          logger.warn(`  Falha ao remover constraint FK (retry) "${conName}": ${toMessage(error)}`);
        }
      }

      // Tentar remover a tabela novamente
      try {
        await dest.query(`DROP TABLE IF EXISTS ${qualified(tableName)}`);
        result.droppedTables.push(tableName);
        logger.info(`  Tabela removida (retry) "${tableName}".`);
      } catch (error) {
        logger.warn(`  Falha definitiva ao remover tabela "${tableName}": ${toMessage(error)}`);
        retryFailed.push(tableName);
      }
    }
    if (retryFailed.length > 0) {
      logger.warn(`Drop sistema: ${retryFailed.length} tabela(s) não puderam ser removidas (dependências externas).`);
    }
  }

  // ------------------------------------------------------------------
  // 6. Remover sequências órfãs com prefixo ss* (não OWNED BY tabela)
  // ------------------------------------------------------------------
  const orphanSeqRows = await dest.query(
    `SELECT s.relname AS name
       FROM pg_class s
       JOIN pg_namespace n ON n.oid = s.relnamespace
      WHERE n.nspname = $1
        AND s.relkind = 'S'
        AND s.relname LIKE 'ss%'
        AND NOT EXISTS (
          SELECT 1 FROM pg_depend d WHERE d.objid = s.oid AND d.deptype = 'a'
        )
      ORDER BY s.relname`,
    [TARGET_SCHEMA]
  );
  const orphanSequences = (orphanSeqRows.rows as Array<{ name: string }>).map(
    (r) => r.name
  );

  if (orphanSequences.length > 0) {
    const seqRun = await runWithSessions(orphanSequences, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (seqName, client) => {
        const exists = await client.query(
          `SELECT 1
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
              AND c.relname = $2
              AND c.relkind = 'S'`,
          [TARGET_SCHEMA, seqName]
        );
        if (exists.rows.length === 0) {
          return { object: seqName, type: 'sequence', success: true, reason: 'não existe' };
        }
        try {
          await client.query(`DROP SEQUENCE IF EXISTS ${qualified(seqName)}`);
          return { object: seqName, type: 'sequence', success: true };
        } catch (error) {
          return {
            object: seqName,
            type: 'sequence',
            success: false,
            reason: toMessage(error),
          };
        }
      },
    });
    for (const r of seqRun) {
      const seqName = orphanSequences[r.index];
      if (r.ok && r.value) {
        result.droppedTables.push(seqName);
        logger.info(`  Sequência removida "${seqName}".`);
      } else {
        logger.warn(`  Falha ao remover sequência "${seqName}": ${toMessage(r.error)}`);
      }
    }
  }

  // ------------------------------------------------------------------
  // 7. Remover procedures com prefixo ss*
  // ------------------------------------------------------------------
  const procRows = await dest.query(
    `SELECT p.proname AS name
       FROM pg_proc p
       JOIN pg_namespace n ON n.oid = p.pronamespace
      WHERE n.nspname = $1
        AND p.prokind = 'f'
        AND p.proname LIKE 'ss%'
      ORDER BY p.proname`,
    [TARGET_SCHEMA]
  );
  const proceduresToDrop = (procRows.rows as Array<{ name: string }>).map(
    (r) => r.name
  );

  if (proceduresToDrop.length > 0) {
    logger.info(
      `Drop sistema: removendo ${proceduresToDrop.length} procedure(s) — ${concurrency} sessão(ões) simultânea(s).`
    );
    const procRun = await runWithSessions(proceduresToDrop, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (procName, client) => {
        const exists = await client.query(
          `SELECT 1 FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = $1
              AND p.proname = $2`,
          [TARGET_SCHEMA, procName]
        );
        if (exists.rows.length === 0) {
          return { object: procName, type: 'procedure', success: true, reason: 'não existe' };
        }
        try {
          await client.query(`DROP FUNCTION IF EXISTS ${qualified(procName)} CASCADE`);
          return { object: procName, type: 'procedure', success: true };
        } catch (error) {
          return {
            object: procName,
            type: 'procedure',
            success: false,
            reason: toMessage(error),
          };
        }
      },
    });
    for (const r of procRun) {
      const procName = proceduresToDrop[r.index];
      if (r.ok && r.value) {
        result.droppedTables.push(procName);
        logger.info(`  Procedure removida "${procName}".`);
      } else {
        logger.warn(`  Falha ao remover procedure "${procName}": ${toMessage(r.error)}`);
      }
    }
  }

  // ------------------------------------------------------------------
  // 8. Retornar resumo
  // ------------------------------------------------------------------
  const totalDropped =
    result.droppedTables.length +
    result.droppedViews.length +
    result.droppedConstraints.length;
  result.message =
    `Drop sistema concluído: ${totalDropped} objeto(s) removido(s). ` +
    `(tabelas=${result.droppedTables.filter((t) => !t.includes('.')).length}, views=${result.droppedViews.length}, constraints=${result.droppedConstraints.length})`;

  return {
    success: true,
    message: result.message,
    droppedTables: result.droppedTables,
    droppedViews: result.droppedViews,
    droppedConstraints: result.droppedConstraints,
    results: result.results,
  };
}

/** Resultado da remoção abrangente de objetos de sistema (dicionário completo). */
export interface DropDictionaryResult {
  success: boolean;
  message: string;
  error?: string;
  droppedProcedures: string[];
  droppedViews: string[];
  droppedIndexes: string[];
  droppedConstraints: string[];
  droppedTables: string[];
  droppedSequences: string[];
  results: Array<{ object: string; type: string; success: boolean; reason?: string }>;
}

/**
 * Remove todos os objetos de sistema do banco destino com base nas tabelas de
 * dicionário (ss*), abrangendo todo o catálogo de sistema:
 *
 *   - Procedures / funções de trigger (ss036)
 *   - Views (ss009 com view=1)
 *   - Índices (ss013)
 *   - Constraints FK/UNIQUE/CHECK/PK (ss032)
 *   - Tabelas (ss009 com view=0)
 *   - Sequências (ss014)
 *
 * A ordem de remoção respeita dependências para evitar erros de "não pode ser
 * removido porque outros objetos dependem dele":
 *
 *   1. Procedures (funções de trigger)
 *   2. Views dependentes
 *   3. Índices
 *   4. Constraints FK
 *   5. Tabelas (elimina sequências OWNED BY e constraints próprias)
 *   6. Sequências órfãs restantes
 *
 * Cada objeto é removido em sua própria sessão, com retry para dependências
 * residuais. A remoção usa um pool de sessões independentes (padrão: 10
 * simultâneas, configurável por FLUENT_SYNC_CONCURRENCY).
 */
export async function directDropDictionaryObjects(
  dest: Client
): Promise<DropDictionaryResult> {
  const result: DropDictionaryResult = {
    success: true,
    message: 'Remoção de todos os objetos de sistema do dicionário (ss*).',
    droppedProcedures: [],
    droppedViews: [],
    droppedIndexes: [],
    droppedConstraints: [],
    droppedTables: [],
    droppedSequences: [],
    results: [],
  };
  const concurrency = getSyncConcurrency();

  // ------------------------------------------------------------------
  // 1. Coletar nomes físicos de todos os objetos de sistema no catálogo
  //    destino (pg_*), baseado unicamente no que existe no destino.
  // ------------------------------------------------------------------

  // ------------------------------------------------------------------
  // 1a. Remover procedures / funções de trigger do destino (pg_proc)
  // ------------------------------------------------------------------
  const procRows = await dest.query(
    `SELECT p.proname AS name
       FROM pg_proc p
       JOIN pg_namespace n ON n.oid = p.pronamespace
      WHERE n.nspname = $1
        AND p.prokind = 'f'
        AND p.proname NOT LIKE $$_$$ ESCAPE $$$$
      ORDER BY p.proname`,
    [TARGET_SCHEMA]
  );
  const dictProcedures = (procRows.rows as Array<{ name: string }>).map(
    (r) => String(r.name)
  );

  // Ler índices do destino (pg_index)
  const idxRows = await dest.query(
    `SELECT i.relname AS name, t.relname AS table_name
       FROM pg_index ix
       JOIN pg_class i ON i.oid = ix.indexrelid
       JOIN pg_class t ON t.oid = ix.indrelid
       JOIN pg_namespace n ON n.oid = t.relnamespace
      WHERE n.nspname = $1
      ORDER BY i.relname`,
    [TARGET_SCHEMA]
  );
  const dictIndexes = (idxRows.rows as Array<{
    name: string;
    table_name: string | null;
  }>).map((r) => ({ name: String(r.name), tableName: String(r.table_name ?? '') }));

  // Ler constraints do destino (pg_constraint)
  const conRows = await dest.query(
    `SELECT con.conname AS name, child.relname AS table_name
       FROM pg_constraint con
       JOIN pg_class child ON child.oid = con.conrelid
       JOIN pg_namespace n ON n.oid = child.relnamespace
      WHERE n.nspname = $1
      ORDER BY con.conname`,
    [TARGET_SCHEMA]
  );
  const dictConstraints = (conRows.rows as Array<{
    name: string;
    table_name: string | null;
  }>).map((r) => ({ name: String(r.name), tableName: String(r.table_name ?? '') }));

  // Ler sequências do destino (pg_class relkind='S')
  const seqRows = await dest.query(
    `SELECT c.relname AS name
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relkind = 'S'
      ORDER BY c.relname`,
    [TARGET_SCHEMA]
  );
  const dictSequences = (seqRows.rows as Array<{ name: string }>).map(
    (r) => String(r.name)
  );

  // ------------------------------------------------------------------
  // 1a. Remover procedures / funções de trigger (ss036)
  // ------------------------------------------------------------------
  if (dictProcedures.length > 0) {
    logger.info(
      `Drop dicionário: removendo ${dictProcedures.length} procedure(s) — ${concurrency} sessão(ões) simultânea(s).`
    );
    const procRun = await runWithSessions(dictProcedures, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (procName, client) => {
        // Verificar se existe antes de tentar remover
        const exists = await client.query(
          `SELECT 1 FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE n.nspname = $1
              AND p.proname = $2`,
          [TARGET_SCHEMA, procName]
        );
        if (exists.rows.length === 0) {
          return { object: procName, type: 'procedure', success: true, reason: 'não existe' };
        }
        try {
          await client.query(`DROP FUNCTION IF EXISTS ${qualified(procName)} CASCADE`);
          return { object: procName, type: 'procedure', success: true };
        } catch (error) {
          return {
            object: procName,
            type: 'procedure',
            success: false,
            reason: toMessage(error),
          };
        }
      },
    });
    for (const r of procRun) {
      const procName = dictProcedures[r.index];
      if (r.ok && r.value) {
        result.droppedProcedures.push(procName);
        result.results.push({
          object: procName,
          type: 'procedure',
          success: r.value.success,
          reason: r.value.reason,
        });
        if (r.value.success && !r.value.reason) {
          logger.info(`  Procedure removida "${procName}".`);
        } else if (!r.value.success) {
          logger.warn(
            `  Falha ao remover procedure "${procName}": ${r.value.reason ?? 'erro desconhecido'}`
          );
        }
      } else {
        logger.warn(`  Falha ao remover procedure "${procName}": ${toMessage(r.error)}`);
        result.results.push({
          object: procName,
          type: 'procedure',
          success: false,
          reason: r.error ? toMessage(r.error) : 'erro desconhecido',
        });
      }
    }
  }

  // ------------------------------------------------------------------
  // 1b. Remover views do destino (pg_class relkind IN ('v','m'))
  // ------------------------------------------------------------------
  const destViews = await dest.query(
    `SELECT c.relname AS view_name, c.relkind AS relkind
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relkind IN ('v', 'm')
      ORDER BY c.relname`,
    [TARGET_SCHEMA]
  );
  const systemViewNames = new Set(
    (destViews.rows as Array<{ view_name: string; relkind: string }>).map(
      (v) => v.view_name
    )
  );

  if (systemViewNames.size > 0) {
    let viewsRemaining = Array.from(systemViewNames);
    while (viewsRemaining.length > 0) {
      const viewItems = [...viewsRemaining];
      const viewRun = await runWithSessions(viewItems, {
        concurrency,
        createSession: createDestWorkerSession,
        stopOnError: false,
        handler: async (viewName, client) => {
          const exists = await client.query(
            `SELECT c.relkind
               FROM pg_class c
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE c.relname = $1
                AND n.nspname = $2
                AND c.relkind IN ('v', 'm')`,
            [viewName, TARGET_SCHEMA]
          );
          if (exists.rows.length === 0) {
            return { object: viewName, type: 'view', success: true, reason: 'não existe' };
          }
          const relkind = String(exists.rows[0]['relkind']);
          try {
            if (relkind === 'm') {
              await client.query(`DROP MATERIALIZED VIEW IF EXISTS ${qualified(viewName)}`);
            } else {
              await client.query(`DROP VIEW IF EXISTS ${qualified(viewName)}`);
            }
            return { object: viewName, type: 'view', success: true };
          } catch (error) {
            return {
              object: viewName,
              type: 'view',
              success: false,
              reason: toMessage(error),
            };
          }
        },
      });

      const resolvedThisPass = new Set<string>();
      for (const r of viewRun) {
        const viewName = viewItems[r.index];
        if (r.ok && r.value) {
          resolvedThisPass.add(viewName);
          if (r.value.success) {
            result.droppedViews.push(viewName);
            result.results.push({
              object: viewName,
              type: 'view',
              success: true,
              reason: r.value.reason,
            });
            if (!r.value.reason) {
              logger.info(`  View removida "${viewName}".`);
            }
          } else {
            logger.warn(
              `  Falha ao remover view "${viewName}": ${r.value.reason ?? 'erro desconhecido'}`
            );
            result.results.push({
              object: viewName,
              type: 'view',
              success: false,
              reason: r.value.reason,
            });
          }
        } else {
          logger.warn(`  View "${viewName}" adiada: ${toMessage(r.error)}`);
        }
      }
      if (resolvedThisPass.size === 0) {
        for (const viewName of viewsRemaining) {
          logger.warn(`  Falha ao remover view "${viewName}" (dependência não satisfeita).`);
        }
        break;
      }
      viewsRemaining = viewsRemaining.filter((v) => !resolvedThisPass.has(v));
    }
  }

  // ------------------------------------------------------------------
  // 2. Coletar OIDs de todas as tabelas existentes no destino
  // ------------------------------------------------------------------
  const allDestTables = await readSourceTables(dest);
  const orderedTables = allDestTables
    .map((t) => t.name)
    .sort()
    .filter((t) => t);

  const tableOidRows = await dest.query(
    `SELECT c.relname, c.oid
       FROM pg_class c
       JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1
        AND c.relkind IN ('r', 'p')
        AND c.relname = ANY($2::text[])`,
    [TARGET_SCHEMA, orderedTables]
  );
  const tableOids = new Map<string, number>();
  const targetOids: number[] = [];
  for (const row of tableOidRows.rows as Array<Record<string, unknown>>) {
    tableOids.set(String(row['relname']), Number(row['oid']));
    targetOids.push(Number(row['oid']));
  }

  // ------------------------------------------------------------------
  // 3. Remover índices do destino (pg_index) - antes das tabelas
  // ------------------------------------------------------------------
  const indexesToDrop: Array<{ name: string; tableName: string }> = [];
  if (targetOids.length > 0) {
    const idxRows = await dest.query(
      `SELECT i.relname AS index_name, t.relname AS table_name
         FROM pg_index ix
         JOIN pg_class i ON i.oid = ix.indexrelid
         JOIN pg_class t ON t.oid = ix.indrelid
         JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1
          AND ix.indrelid = ANY($2::oid[])
        ORDER BY i.relname`,
      [TARGET_SCHEMA, targetOids]
    );
    for (const row of idxRows.rows as Array<{ index_name: string; table_name: string }>) {
      indexesToDrop.push({ name: row.index_name, tableName: row.table_name });
    }
  } else {
    // Sem tabelas: remover índices avulsos do catálogo
    const orphanIdxRows = await dest.query(
      `SELECT i.relname AS index_name, t.relname AS table_name
         FROM pg_index ix
         JOIN pg_class i ON i.oid = ix.indexrelid
         JOIN pg_class t ON t.oid = ix.indrelid
         JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = $1
        ORDER BY i.relname`,
      [TARGET_SCHEMA]
    );
    for (const row of orphanIdxRows.rows as Array<{ index_name: string; table_name: string }>) {
      indexesToDrop.push({ name: row.index_name, tableName: row.table_name });
    }
  }

  if (indexesToDrop.length > 0) {
    logger.info(
      `Drop dicionário: removendo ${indexesToDrop.length} índice(s) — ${concurrency} sessão(ões) simultânea(s).`
    );
    const idxRun = await runWithSessions(indexesToDrop, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (item, client) => {
        try {
          await client.query(`DROP INDEX IF EXISTS ${qualified(item.name)}`);
          return { object: item.name, type: 'index', success: true };
        } catch (error) {
          return {
            object: item.name,
            type: 'index',
            success: false,
            reason: toMessage(error),
          };
        }
      },
    });
    for (const r of idxRun) {
      const item = indexesToDrop[r.index];
      if (r.ok && r.value) {
        result.droppedIndexes.push(item.name);
        result.results.push({
          object: item.name,
          type: 'index',
          success: r.value.success,
          reason: r.value.reason,
        });
        if (r.value.success && !r.value.reason) {
          logger.info(`  Índice removido "${item.name}".`);
        } else if (!r.value.success) {
          logger.warn(
            `  Falha ao remover índice "${item.name}": ${r.value.reason ?? 'erro desconhecido'}`
          );
        }
      } else {
        logger.warn(`  Falha ao remover índice "${item.name}": ${toMessage(r.error)}`);
        result.results.push({
          object: item.name,
          type: 'index',
          success: false,
          reason: r.error ? toMessage(r.error) : 'erro desconhecido',
        });
      }
    }
  }

  // ------------------------------------------------------------------
  // 4. Remover constraints FK do destino (pg_constraint)
  // ------------------------------------------------------------------
  if (targetOids.length > 0) {
    const fkRows = await dest.query(
      `SELECT con.conname,
              child.relname AS child_table
         FROM pg_constraint con
         JOIN pg_class child ON child.oid = con.conrelid
         JOIN pg_namespace cn ON cn.oid = child.relnamespace
        WHERE con.contype = 'f'
          AND con.confrelid = ANY($1::oid[])
          AND cn.nspname = $2`,
      [targetOids, TARGET_SCHEMA]
    );
    const fksByChild = new Map<string, string[]>();
    for (const row of fkRows.rows as Array<{ conname: string; child_table: string }>) {
      const list = fksByChild.get(row.child_table) ?? [];
      list.push(row.conname);
      fksByChild.set(row.child_table, list);
    }

    if (fksByChild.size > 0) {
      const fkItems = Array.from(fksByChild.entries()).map(([childTable, constraints]) => ({
        childTable,
        constraints,
      }));
      logger.info(
        `Drop dicionário: removendo ${fkRows.rows.length} FK(s) em ${fkItems.length} tabela(s) — ${concurrency} sessão(ões) simultânea(s).`
      );
      const fkRun = await runWithSessions(fkItems, {
        concurrency,
        createSession: createDestWorkerSession,
        stopOnError: false,
        handler: async (item, client) => {
          const dropped: string[] = [];
          const failed: Array<{ name: string; error: string }> = [];
          for (const conName of item.constraints) {
            try {
              await client.query(
                `ALTER TABLE ${qualified(item.childTable)} DROP CONSTRAINT IF EXISTS ${quoteIdent(conName)}`
              );
              dropped.push(conName);
            } catch (error) {
              failed.push({ name: conName, error: toMessage(error) });
            }
          }
          return { childTable: item.childTable, dropped, failed };
        },
      });
      for (const r of fkRun) {
        const item = fkItems[r.index];
        if (!r.ok || !r.value) {
          logger.warn(
            `  Falha ao remover constraints FK da tabela "${item.childTable}": ${toMessage(r.error)}`
          );
          continue;
        }
        for (const conName of r.value.dropped) {
          result.droppedConstraints.push(`${item.childTable}.${conName}`);
          result.results.push({
            object: `${item.childTable}.${conName}`,
            type: 'constraint',
            success: true,
          });
          logger.info(`  Constraint FK removida "${conName}" em "${item.childTable}".`);
        }
        for (const failure of r.value.failed) {
          logger.warn(`  Falha ao remover constraint FK "${failure.name}": ${failure.error}`);
          result.results.push({
            object: `${item.childTable}.${failure.name}`,
            type: 'constraint',
            success: false,
            reason: failure.error,
          });
        }
      }
    }
  }

  // ------------------------------------------------------------------
  // 5. Remover tabelas do destino (pg_class relkind IN ('r','p'))
  // ------------------------------------------------------------------
  if (orderedTables.length > 0) {
    logger.info(
      `Drop dicionário: removendo ${orderedTables.length} tabela(s) — ${concurrency} sessão(ões) simultânea(s).`
    );
    const tableRun = await runWithSessions(orderedTables, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (tableName, client) => {
        await client.query(`DROP TABLE IF EXISTS ${qualified(tableName)}`);
        return { tableName };
      },
    });
    const failedTables: string[] = [];
    for (const r of tableRun) {
      const tableName = orderedTables[r.index];
      if (!r.ok || !r.value) {
        logger.warn(`  Falha ao remover tabela "${tableName}": ${toMessage(r.error)}`);
        failedTables.push(tableName);
        continue;
      }
      result.droppedTables.push(tableName);
      result.results.push({
        object: tableName,
        type: 'table',
        success: true,
      });
      logger.info(`  Tabela removida "${tableName}".`);
    }

    // Retry para tabelas que falharam por dependências
    if (failedTables.length > 0) {
      logger.info(
        `Drop dicionário: ${failedTables.length} tabela(s) pendentes de retry por dependências.`
      );
      const retryFailed: string[] = [];
      for (const tableName of failedTables) {
        const tableOidResult = await dest.query(
          `SELECT oid FROM pg_class WHERE relname = $1 AND relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = $2)`,
          [tableName, TARGET_SCHEMA]
        );
        const tableOid = tableOidResult.rows?.[0]?.oid;
        if (!tableOid) continue;

        // Tentar remover views dependentes restantes
        const depViews = await dest.query(
          `SELECT c.relname, c.relkind
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
              AND c.relkind IN ('v', 'm')
              AND pg_get_viewdef(c.oid) LIKE $2`,
          [TARGET_SCHEMA, `%${tableName}%`]
        );
        for (const v of depViews.rows as Array<{ relname: string; relkind: string }>) {
          const viewName = String(v.relname);
          const relkind = String(v.relkind);
          try {
            if (relkind === 'm') {
              await dest.query(`DROP MATERIALIZED VIEW IF EXISTS ${qualified(viewName)}`);
            } else {
              await dest.query(`DROP VIEW IF EXISTS ${qualified(viewName)}`);
            }
            result.droppedViews.push(viewName);
            result.results.push({
              object: viewName,
              type: 'view',
              success: true,
            });
            logger.info(`  View removida (retry) "${viewName}".`);
          } catch (error) {
            logger.warn(`  Falha ao remover view (retry) "${viewName}": ${toMessage(error)}`);
          }
        }

        // Tentar remover FKs restantes
        const fkResult2 = await dest.query(
          `SELECT conname, conrelid FROM pg_constraint WHERE confrelid = $1 AND contype = 'f'`,
          [tableOid]
        );
        for (const fk of fkResult2.rows as Array<{ conname: string; conrelid: number }>) {
          const conName = String(fk.conname);
          const childOid = Number(fk.conrelid);
          const childResult = await dest.query(
            `SELECT nspname || '.' || relname
               FROM pg_class c
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE c.oid = $1`,
            [childOid]
          );
          const childTableRow = childResult.rows?.[0] as
            | Record<string, unknown>
            | undefined;
          const childTableFull = childTableRow
            ? String(
                childTableRow.nspname ||
                  childTableRow.relname ||
                  childTableRow['?column?'] ||
                  ''
              )
            : '';
          if (!childTableFull) continue;
          const childTable = childTableFull.split('.').pop() ?? childTableFull;
          try {
            await dest.query(`ALTER TABLE ${qualified(childTable)} DROP CONSTRAINT ${conName}`);
            result.droppedConstraints.push(`${childTable}.${conName}`);
            result.results.push({
              object: `${childTable}.${conName}`,
              type: 'constraint',
              success: true,
            });
            logger.info(`  Constraint FK removida (retry) "${conName}" em "${childTable}".`);
          } catch (error) {
            logger.warn(
              `  Falha ao remover constraint FK (retry) "${conName}": ${toMessage(error)}`
            );
          }
        }

        // Tentar remover a tabela novamente
        try {
          await dest.query(`DROP TABLE IF EXISTS ${qualified(tableName)}`);
          result.droppedTables.push(tableName);
          result.results.push({
            object: tableName,
            type: 'table',
            success: true,
          });
          logger.info(`  Tabela removida (retry) "${tableName}".`);
        } catch (error) {
          logger.warn(`  Falha definitiva ao remover tabela "${tableName}": ${toMessage(error)}`);
          retryFailed.push(tableName);
        }
      }
      if (retryFailed.length > 0) {
        logger.warn(
          `Drop dicionário: ${retryFailed.length} tabela(s) não puderam ser removidas (dependências externas).`
        );
      }
    }
  }

  // ------------------------------------------------------------------
  // 6. Remover sequências do destino (pg_class relkind = 'S')
  // ------------------------------------------------------------------
  if (dictSequences.length > 0) {
    const seqNames = dictSequences;
    const seqRun = await runWithSessions(seqNames, {
      concurrency,
      createSession: createDestWorkerSession,
      stopOnError: false,
      handler: async (seqName, client) => {
        const exists = await client.query(
          `SELECT 1
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1
              AND c.relname = $2
              AND c.relkind = 'S'`,
          [TARGET_SCHEMA, seqName]
        );
        if (exists.rows.length === 0) {
          return { object: seqName, type: 'sequence', success: true, reason: 'não existe' };
        }
        try {
          await client.query(`DROP SEQUENCE IF EXISTS ${qualified(seqName)}`);
          return { object: seqName, type: 'sequence', success: true };
        } catch (error) {
          return {
            object: seqName,
            type: 'sequence',
            success: false,
            reason: toMessage(error),
          };
        }
      },
    });
    for (const r of seqRun) {
      const seqName = seqNames[r.index];
      if (r.ok && r.value) {
        result.droppedSequences.push(seqName);
        result.results.push({
          object: seqName,
          type: 'sequence',
          success: r.value.success,
          reason: r.value.reason,
        });
        if (r.value.success && !r.value.reason) {
          logger.info(`  Sequência removida "${seqName}".`);
        } else if (!r.value.success) {
          logger.warn(
            `  Falha ao remover sequência "${seqName}": ${r.value.reason ?? 'erro desconhecido'}`
          );
        }
      } else {
        logger.warn(`  Falha ao remover sequência "${seqName}": ${toMessage(r.error)}`);
        result.results.push({
          object: seqName,
          type: 'sequence',
          success: false,
          reason: r.error ? toMessage(r.error) : 'erro desconhecido',
        });
      }
    }
  }

  // ------------------------------------------------------------------
  // 7. Resumo
  // ------------------------------------------------------------------
  const totalDropped =
    result.droppedProcedures.length +
    result.droppedViews.length +
    result.droppedIndexes.length +
    result.droppedConstraints.length +
    result.droppedTables.length +
    result.droppedSequences.length;
  const totalFailed = result.results.filter((r) => !r.success).length;

  result.message =
    `Drop dicionário concluído: ${totalDropped} objeto(s) removido(s), ${totalFailed} falha(ões). ` +
    `(procedures=${result.droppedProcedures.length}, views=${result.droppedViews.length}, ` +
    `índices=${result.droppedIndexes.length}, constraints=${result.droppedConstraints.length}, ` +
    `tabelas=${result.droppedTables.length}, sequências=${result.droppedSequences.length})`;

  if (totalFailed > 0) {
    result.success = false;
    const failures = result.results.filter((r) => !r.success);
    const failureMessages = failures.map((f) => `${f.object} (${f.reason ?? 'erro desconhecido'})`);
    result.error = `${totalFailed} objeto(s) com falha: ${failureMessages.join('; ')}`;
    result.message += ` — ${totalFailed} objeto(s) com falha.`;
  }

  return result;
}

// ============================================================================
// De/para: dicionário (ss*) x catálogo PostgreSQL (pg_*)
// ============================================================================

/** Uma linha do dicionário (ss*) e sua correspondência no catálogo (pg_*). */
export interface ObjReconcileEntry {
  /** Nome/código no dicionário (ex.: ss009.codtable = "A001") */
  dictName: string;
  /** Nome físico resolvido no catálogo destino (ex.: "a0010000001") */
  physicalName: string;
  /** Existe no dicionário fonte */
  inDict: boolean;
  /** Existe no catálogo destino */
  inCatalog: boolean;
  /** 'present' | 'missing-in-catalog' | 'orphan-in-catalog' */
  status: 'present' | 'missing-in-catalog' | 'orphan-in-catalog';
  /** Observação legível */
  note: string;
}

/** Coluna do dicionário (ss012) vs coluna física (pg_attribute/pg_columns). */
export interface ColumnReconcileEntry extends ObjReconcileEntry {
  dictType: string | null;
  catalogType: string | null;
  dictNullable: boolean | null;
  catalogNullable: boolean | null;
  typeMatch: boolean;
  nullableMatch: boolean;
}

/** Relatório de uma tabela: ss009 x pg_tables, mais ss012/ss013/ss032/ss036 x pg_*. */
export interface TableReconcileReport {
  codtable: string;
  dictName: string;
  physicalName: string;
  inDict: boolean;
  inCatalog: boolean;
  commentMatch: boolean;
  dictComment: string | null;
  catalogComment: string | null;
  status: 'present' | 'missing-in-catalog' | 'orphan-in-catalog';
  note: string;
  columns: ColumnReconcileEntry[];
  indexes: ObjReconcileEntry[];
  constraints: ObjReconcileEntry[];
  triggers: ObjReconcileEntry[];
}

/** Resultado completo do de/para dicionário ↔ catálogo. */
export interface DictionaryReconcileResult {
  success: boolean;
  message: string;
  tables: TableReconcileReport[];
  sequences: ObjReconcileEntry[];
  summary: {
    tablesInDict: number;
    tablesInCatalog: number;
    tablesMatched: number;
    tablesMissingInCatalog: number;
    tablesOrphanInCatalog: number;
    columnsInDict: number;
    columnsInCatalog: number;
    columnsMatched: number;
    columnsMissingInCatalog: number;
    indexesInDict: number;
    indexesInCatalog: number;
    indexesMatched: number;
    constraintsInDict: number;
    constraintsInCatalog: number;
    constraintsMatched: number;
    triggersInDict: number;
    triggersInCatalog: number;
    triggersMatched: number;
    sequencesInDict: number;
    sequencesInCatalog: number;
    sequencesMatched: number;
  };
}

/**
 * Faz o de/para (cross-reference) de cada objeto do banco com o dicionário:
 *
 *   ss009  x pg_tables     (tabelas)
 *   ss012  x pg_columns    (colunas)
 *   ss013  x pg_index      (índices)
 *   ss032  x pg_constraint (constraints)
 *   ss036  x pg_trigger    (triggers)
 *   ss014  x pg_sequence   (sequências)
 *
 * O dicionário é lido da ORIGEM (ss*). O catálogo é lido do DESTINO (pg_*).
 * Os nomes físicos são resolvidos a partir de ss009 (codtable -> nome físico,
 * modo 0 por padrão), exatamente como em `resolveFlaggedTables`.
 *
 * Tabelas órfãs no destino são aquelas com prefixo `ss*` que não aparecem no
 * dicionário (ss009).
 */
export async function reconcileDictionary(
  source: Client,
  dest: Client
): Promise<DictionaryReconcileResult> {
  const result: DictionaryReconcileResult = {
    success: true,
    message: 'De/para dicionário (ss*) x catálogo (pg_*) concluído.',
    tables: [],
    sequences: [],
    summary: {
      tablesInDict: 0,
      tablesInCatalog: 0,
      tablesMatched: 0,
      tablesMissingInCatalog: 0,
      tablesOrphanInCatalog: 0,
      columnsInDict: 0,
      columnsInCatalog: 0,
      columnsMatched: 0,
      columnsMissingInCatalog: 0,
      indexesInDict: 0,
      indexesInCatalog: 0,
      indexesMatched: 0,
      constraintsInDict: 0,
      constraintsInCatalog: 0,
      constraintsMatched: 0,
      triggersInDict: 0,
      triggersInCatalog: 0,
      triggersMatched: 0,
      sequencesInDict: 0,
      sequencesInCatalog: 0,
      sequencesMatched: 0,
    },
  };

  // ------------------------------------------------------------------
  // 1. Ler ss009 da ORIGEM (tabelas do dicionário)
  // ------------------------------------------------------------------
  const ss009Rows = await source.query(
    `SELECT codtable,
              descript AS comment,
              table_sys,
              export,
              status,
              COALESCE("view", 0) AS view
         FROM public.ss009
        WHERE (table_sys = 1 OR export = 1)
          AND status = 0
          AND COALESCE("view", 0) = 0
          AND codtable IS NOT NULL
        ORDER BY codtable`
  );
  const dictTables = (ss009Rows.rows as Array<{
    codtable: string;
    comment: string | null;
    table_sys: number;
    export: number;
    status: number;
    view: number;
  }>).map((r) => ({
    codtable: String(r.codtable ?? ''),
    comment: r.comment ?? null,
  }));

  result.summary.tablesInDict = dictTables.length;

  // ------------------------------------------------------------------
  // 2. Ler catálogo destino: todas as tabelas físicas (pg_tables)
  // ------------------------------------------------------------------
  const allDestTables = await readSourceTables(dest);
  const destTableByName = new Map(allDestTables.map((t) => [t.name, t]));

  // ------------------------------------------------------------------
  // 3. Resolver nomes físicos: codtable (ss009) -> nome físico (modo 0)
  // ------------------------------------------------------------------
  const flaggedRows = dictTables.map((t) => ({
    codtable: t.codtable,
    descricao: t.comment,
    view: 0,
  }));
  const { resolved, unresolved } = await resolveFlaggedTables(
    allDestTables,
    flaggedRows
  );

  for (const u of unresolved) {
    result.tables.push({
      codtable: u.codtable ?? '',
      dictName: u.codtable ?? '',
      physicalName: '',
      inDict: true,
      inCatalog: false,
      commentMatch: false,
      dictComment: null,
      catalogComment: null,
      status: 'missing-in-catalog',
      columns: [],
      indexes: [],
      constraints: [],
      triggers: [],
      note: 'Não há tabela física correspondente no catálogo destino.',
    });
    result.summary.tablesMissingInCatalog++;
  }

  // Índice rápido: codtable -> nome físico
  const codtableToPhysical = new Map(resolved.map((r) => [r.codtable, r.table]));

  // ------------------------------------------------------------------
  // 4. Tabelas órfãs no destino (prefixo ss* que não estão em ss009)
  // ------------------------------------------------------------------
  const dictPhysicalNames = new Set(resolved.map((r) => r.table));
  for (const t of allDestTables) {
    if (t.name.startsWith('ss') && !dictPhysicalNames.has(t.name)) {
      result.tables.push({
        codtable: '',
        dictName: '',
        physicalName: t.name,
        inDict: false,
        inCatalog: true,
        commentMatch: false,
        dictComment: null,
        catalogComment: t.comment,
        status: 'orphan-in-catalog',
        columns: [],
        indexes: [],
        constraints: [],
        triggers: [],
        note: 'Tabela física no destino sem registro correspondente em ss009 (órfã).',
      });
      result.summary.tablesOrphanInCatalog++;
    }
  }

  // ------------------------------------------------------------------
  // 5. Para cada tabela resolvida: comparar nível tabela, coluna, índice,
  //    constraint e trigger (ss* x pg_*)
  // ------------------------------------------------------------------
  for (const r of resolved) {
    const codtable = r.codtable;
    const physicalName = r.table;
    const dictRow = dictTables.find((d) => d.codtable === codtable);
    const destTable = destTableByName.get(physicalName);

    const inCatalog = destTable != null;
    const commentMatch =
      inCatalog && (destTable?.comment ?? null) === (dictRow?.comment ?? null);

    result.summary.tablesInCatalog += inCatalog ? 1 : 0;
    if (inCatalog) result.summary.tablesMatched++;
    else result.summary.tablesMissingInCatalog++;

    const report: TableReconcileReport = {
      codtable,
      dictName: codtable,
      physicalName,
      inDict: true,
      inCatalog,
      commentMatch,
      dictComment: dictRow?.comment ?? null,
      catalogComment: destTable?.comment ?? null,
      status: inCatalog ? 'present' : 'missing-in-catalog',
      columns: [],
      indexes: [],
      constraints: [],
      triggers: [],
      note: inCatalog
        ? commentMatch
          ? 'Tabela e comentário conferem com o dicionário.'
          : 'Tabela existe no catálogo; comentário diverge do dicionário.'
        : 'Tabela do dicionário não encontrada no catálogo destino.',
    };

    // ----- 5a. Colunas: ss012 x pg_columns -----
    const ss012Rows = await source.query(
      `SELECT c.columnname AS name,
              CASE WHEN c.primarykey = 1 THEN 'integer' ELSE 'varchar' END AS dataType,
              CASE WHEN c.allownull = 0 THEN false ELSE true END AS nullable,
              c.default_ AS defaultExpr
         FROM public.ss012 c
        WHERE c.codtable = $1
          AND c.status = 0
        ORDER BY c.columnname`,
      [codtable]
    );
    const dictColumns = (ss012Rows.rows as Array<{
      name: string;
      dataType: string;
      nullable: boolean;
      defaultExpr: string | null;
    }>).map((c) => ({
      name: String(c.name),
      dataType: c.dataType,
      nullable: c.nullable,
      defaultExpr: c.defaultExpr ?? null,
    }));
    result.summary.columnsInDict += dictColumns.length;

    const catalogColumns = inCatalog
      ? await readColumns(dest, physicalName)
      : [];
    result.summary.columnsInCatalog += catalogColumns.length;

    const dictColByName = new Map(dictColumns.map((c) => [c.name, c]));
    const catalogColByName = new Map(
      catalogColumns.map((c) => [c.name, c])
    );

    const allColNames = new Set([...dictColByName.keys(), ...catalogColByName.keys()]);
    for (const colName of allColNames) {
      const d = dictColByName.get(colName);
      const c = catalogColByName.get(colName);
      const inDict = !!d;
      const inCatalogCol = !!c;
      const typeMatch = inDict && inCatalogCol ? d.dataType === c.dataType : false;
      const nullableMatch =
        inDict && inCatalogCol ? d.nullable === c.nullable : false;

      if (inDict && inCatalogCol) result.summary.columnsMatched++;
      else if (inDict && !inCatalogCol) result.summary.columnsMissingInCatalog++;

      report.columns.push({
        dictName: colName,
        physicalName: colName,
        inDict,
        inCatalog: inCatalogCol,
        status: inDict && inCatalogCol ? 'present' : inDict ? 'missing-in-catalog' : 'orphan-in-catalog',
        dictType: d?.dataType ?? null,
        catalogType: c?.dataType ?? null,
        dictNullable: d?.nullable ?? null,
        catalogNullable: c?.nullable ?? null,
        typeMatch,
        nullableMatch,
        note: (() => {
          if (!inDict) return 'Coluna física sem correspondente em ss012 (órfã).';
          if (!inCatalogCol) return 'Coluna do dicionário ausente no catálogo.';
          if (!typeMatch || !nullableMatch)
            return 'Coluna confere presença, mas tipo ou nulidade divergem.';
          return 'Coluna confere com o dicionário.';
        })(),
      });
    }
    report.columns.sort((a, b) => a.dictName.localeCompare(b.dictName));

    // ----- 5b. Índices: ss013 x pg_index -----
    const ss013Rows = await source.query(
      `SELECT c.index_ AS name,
              c.fields AS column_names,
              c.descript AS description,
              CASE WHEN c.tipo = 4 THEN 'UNIQUE' ELSE 'INDEX' END AS kind
         FROM public.ss013 c
        WHERE c.codtable = $1
          AND c.mostrar = 1
        ORDER BY c.index_`,
      [codtable]
    );
    const dictIndexes = (ss013Rows.rows as Array<{
      name: string;
      column_names: string;
      description: string | null;
      kind: string;
    }>).map((i) => ({
      name: String(i.name),
      columnNames: String(i.column_names ?? ''),
      description: i.description ?? null,
      kind: i.kind,
    }));
    result.summary.indexesInDict += dictIndexes.length;

    const catalogIndexes = inCatalog
      ? await readIndexes(dest, physicalName)
      : [];
    result.summary.indexesInCatalog += catalogIndexes.length;

    const dictIdxByName = new Map(dictIndexes.map((i) => [i.name, i]));
    const catalogIdxByName = new Map(
      catalogIndexes.map((i) => [i.name, i])
    );
    const allIdxNames = new Set([...dictIdxByName.keys(), ...catalogIdxByName.keys()]);
    for (const idxName of allIdxNames) {
      const d = dictIdxByName.get(idxName);
      const c = catalogIdxByName.get(idxName);
      const inDict = !!d;
      const inCatalogIdx = !!c;
      if (inDict && inCatalogIdx) result.summary.indexesMatched++;

      report.indexes.push({
        dictName: idxName,
        physicalName: idxName,
        inDict,
        inCatalog: inCatalogIdx,
        status: inDict && inCatalogIdx ? 'present' : inDict ? 'missing-in-catalog' : 'orphan-in-catalog',
        note: (() => {
          if (!inDict) return 'Índice físico sem correspondente em ss013 (órfã).';
          if (!inCatalogIdx) return 'Índice do dicionário ausente no catálogo.';
          return 'Índice confere com o dicionário.';
        })(),
      });
    }
    report.indexes.sort((a, b) => a.dictName.localeCompare(b.dictName));

    // ----- 5c. Constraints: ss032 x pg_constraint -----
    const ss032Rows = await source.query(
      `SELECT c.constname AS name,
              CASE WHEN c.tipo = 1 THEN 'FOREIGN KEY'
                   WHEN c.tipo = 2 THEN 'UNIQUE'
                   WHEN c.tipo = 3 THEN 'CHECK'
                   ELSE 'PRIMARY KEY' END AS kind,
              c.fktable AS referencedTable,
              c.fields AS fkfields
         FROM public.ss032 c
        WHERE c.codtable = $1
          AND c.status = 1
        ORDER BY c.constname`,
      [codtable]
    );
    const dictConstraints = (ss032Rows.rows as Array<{
      name: string;
      kind: string;
      referencedTable: string | null;
      fkfields: string | null;
    }>).map((c) => ({
      name: String(c.name),
      kind: c.kind,
      referencedTable: c.referencedTable ?? null,
      fkfields: c.fkfields ?? null,
    }));
    result.summary.constraintsInDict += dictConstraints.length;

    const catalogConstraints = inCatalog
      ? await readConstraints(dest, physicalName)
      : [];
    result.summary.constraintsInCatalog += catalogConstraints.length;

    const dictConByName = new Map(dictConstraints.map((c) => [c.name, c]));
    const catalogConByName = new Map(
      catalogConstraints.map((c) => [c.name, c])
    );
    const allConNames = new Set([...dictConByName.keys(), ...catalogConByName.keys()]);
    for (const conName of allConNames) {
      const d = dictConByName.get(conName);
      const c = catalogConByName.get(conName);
      const inDict = !!d;
      const inCatalogCon = !!c;
      if (inDict && inCatalogCon) result.summary.constraintsMatched++;

      report.constraints.push({
        dictName: conName,
        physicalName: conName,
        inDict,
        inCatalog: inCatalogCon,
        status: inDict && inCatalogCon ? 'present' : inDict ? 'missing-in-catalog' : 'orphan-in-catalog',
        note: (() => {
          if (!inDict) return 'Constraint física sem correspondente em ss032 (órfã).';
          if (!inCatalogCon) return 'Constraint do dicionário ausente no catálogo.';
          return 'Constraint confere com o dicionário.';
        })(),
      });
    }
    report.constraints.sort((a, b) => a.dictName.localeCompare(b.dictName));

    // ----- 5d. Triggers: ss036 x pg_trigger -----
    const ss036Rows = await source.query(
      `SELECT t.rotina AS name,
              t.descri AS description
         FROM public.ss036 t
        WHERE t.codtable = $1
          AND t.status = 1
        ORDER BY t.rotina`,
      [codtable]
    );
    const dictTriggers = (ss036Rows.rows as Array<{
      name: string;
      description: string | null;
    }>).map((t) => ({
      name: String(t.name),
      description: t.description ?? null,
    }));
    result.summary.triggersInDict += dictTriggers.length;

    const catalogTriggers = inCatalog
      ? await readTriggers(dest, physicalName)
      : [];
    result.summary.triggersInCatalog += catalogTriggers.length;

    const dictTrByName = new Map(dictTriggers.map((t) => [t.name, t]));
    const catalogTrByName = new Map(
      catalogTriggers.map((t) => [t.name, t])
    );
    const allTrNames = new Set([...dictTrByName.keys(), ...catalogTrByName.keys()]);
    for (const trName of allTrNames) {
      const d = dictTrByName.get(trName);
      const c = catalogTrByName.get(trName);
      const inDict = !!d;
      const inCatalogTr = !!c;
      if (inDict && inCatalogTr) result.summary.triggersMatched++;

      report.triggers.push({
        dictName: trName,
        physicalName: trName,
        inDict,
        inCatalog: inCatalogTr,
        status: inDict && inCatalogTr ? 'present' : inDict ? 'missing-in-catalog' : 'orphan-in-catalog',
        note: (() => {
          if (!inDict) return 'Trigger físico sem correspondente em ss036 (órfã).';
          if (!inCatalogTr) return 'Trigger do dicionário ausente no catálogo.';
          return 'Trigger confere com o dicionário.';
        })(),
      });
    }
    report.triggers.sort((a, b) => a.dictName.localeCompare(b.dictName));

    result.tables.push(report);
  }

  result.tables.sort((a, b) => a.physicalName.localeCompare(b.physicalName));

  // ------------------------------------------------------------------
  // 6. Sequências: ss014 x pg_sequence
  // ------------------------------------------------------------------
  const ss014Rows = await source.query(
    `SELECT s.nome_sequence AS name,
              s.tipo_sequence AS type,
              s.codtable_ownership AS owned_by_table,
              s.codcolumn_ownership AS owned_by_column
         FROM public.ss014 s
        WHERE s.status = 0
        ORDER BY s.nome_sequence`
  );
  const dictSequences = (ss014Rows.rows as Array<{
    name: string;
    type: string | null;
    owned_by_table: string | null;
    owned_by_column: string | null;
  }>).map((s) => ({
    name: String(s.name),
    type: s.type ?? null,
    ownedByTable: s.owned_by_table ?? null,
    ownedByColumn: s.owned_by_column ?? null,
  }));
  result.summary.sequencesInDict = dictSequences.length;

  const catalogSequences = await readSequences(dest);
  result.summary.sequencesInCatalog = catalogSequences.length;

  const dictSeqByName = new Map(dictSequences.map((s) => [s.name, s]));
  const catalogSeqByName = new Map(catalogSequences.map((s) => [s.name, s]));
  const allSeqNames = new Set([...dictSeqByName.keys(), ...catalogSeqByName.keys()]);
  for (const seqName of allSeqNames) {
    const d = dictSeqByName.get(seqName);
    const c = catalogSeqByName.get(seqName);
    const inDict = !!d;
    const inCatalogSeq = !!c;
    if (inDict && inCatalogSeq) result.summary.sequencesMatched++;

    result.sequences.push({
      dictName: seqName,
      physicalName: seqName,
      inDict,
      inCatalog: inCatalogSeq,
      status: inDict && inCatalogSeq ? 'present' : inDict ? 'missing-in-catalog' : 'orphan-in-catalog',
      note: (() => {
        if (!inDict) return 'Sequência física sem correspondente em ss014 (órfã).';
        if (!inCatalogSeq) return 'Sequência do dicionário ausente no catálogo.';
        return 'Sequência confere com o dicionário.';
      })(),
    });
  }
  result.sequences.sort((a, b) => a.dictName.localeCompare(b.dictName));

  // ------------------------------------------------------------------
  // 7. Resumo
  // ------------------------------------------------------------------
  const nTables = result.tables.length;
  const nMissing = result.tables.filter((t) => t.status === 'missing-in-catalog').length;
  const nOrphan = result.tables.filter((t) => t.status === 'orphan-in-catalog').length;
  const nMatched = nTables - nMissing - nOrphan;

  result.summary.tablesInDict = dictTables.length;
  result.summary.tablesInCatalog = nMatched + nMissing; // presentes no catálogo (matched + missing não contam como catálogo... )
  result.summary.tablesMatched = nMatched;
  result.summary.tablesMissingInCatalog = nMissing;
  result.summary.tablesOrphanInCatalog = nOrphan;

  const totalIssues =
    nMissing + nOrphan +
    result.summary.columnsMissingInCatalog +
    (result.tables.reduce((acc, t) => acc + t.columns.filter((c) => c.status === 'orphan-in-catalog').length, 0)) +
    result.summary.indexesInDict - result.summary.indexesMatched +
    result.summary.constraintsInDict - result.summary.constraintsMatched +
    result.summary.triggersInDict - result.summary.triggersMatched +
    result.summary.sequencesInDict - result.summary.sequencesMatched;

  result.message =
    `De/para dicionário↔catálogo: ${nTables} tabela(s) do dicionário, ${nMatched} conferem, ${nMissing} ausente(s) no catálogo, ${nOrphan} órfã(s) no catálogo; ${totalIssues} divergência(ões) no total.`;

  if (totalIssues > 0) {
    result.success = false;
  }

  return result;
}

/**
 * Imprime o relatório do de/para dicionário ↔ catálogo de forma legível.
 */
export function printDictionaryReconcile(result: DictionaryReconcileResult): void {
  logger.info(`═══ De/para dicionário (ss*) x catálogo (pg_*) ═══`);
  logger.info(result.message);
  logger.info(
    `Tabelas: ${result.summary.tablesInDict} no dicionário | ` +
    `${result.summary.tablesMatched} conferem | ` +
    `${result.summary.tablesMissingInCatalog} ausente(s) no catálogo | ` +
    `${result.summary.tablesOrphanInCatalog} órfã(s) no catálogo`
  );
  logger.info(
    `Colunas: ${result.summary.columnsInDict} no dicionário | ${result.summary.columnsMatched} conferem | ${result.summary.columnsMissingInCatalog} ausente(s)`
  );
  logger.info(
    `Índices: ${result.summary.indexesInDict} no dicionário | ${result.summary.indexesMatched} conferem`
  );
  logger.info(
    `Constraints: ${result.summary.constraintsInDict} no dicionário | ${result.summary.constraintsMatched} conferem`
  );
  logger.info(
    `Triggers: ${result.summary.triggersInDict} no dicionário | ${result.summary.triggersMatched} conferem`
  );
  logger.info(
    `Sequências: ${result.summary.sequencesInDict} no dicionário | ${result.summary.sequencesMatched} conferem`
  );

  for (const t of result.tables) {
    const flag = t.status === 'present' ? '✓' : t.status === 'missing-in-catalog' ? '✗' : '○';
    logger.info(
      `  ${flag} ${t.physicalName || t.dictName} (ss009 ${t.codtable}) — ${t.note}`
    );
    for (const c of t.columns) {
      if (c.status !== 'present') {
        logger.info(
          `      coluna ${c.dictName}: ${c.status === 'missing-in-catalog' ? '✗ ausente no catálogo' : '○ órfã no catálogo'}`
        );
      }
    }
    for (const i of t.indexes) {
      if (i.status !== 'present') {
        logger.info(
          `      índice ${i.dictName}: ${i.status === 'missing-in-catalog' ? '✗ ausente no catálogo' : '○ órfã no catálogo'}`
        );
      }
    }
    for (const c of t.constraints) {
      if (c.status !== 'present') {
        logger.info(
          `      constraint ${c.dictName}: ${c.status === 'missing-in-catalog' ? '✗ ausente no catálogo' : '○ órfã no catálogo'}`
        );
      }
    }
    for (const tr of t.triggers) {
      if (tr.status !== 'present') {
        logger.info(
          `      trigger ${tr.dictName}: ${tr.status === 'missing-in-catalog' ? '✗ ausente no catálogo' : '○ órfã no catálogo'}`
        );
      }
    }
  }
  for (const s of result.sequences) {
    if (s.status !== 'present') {
      logger.info(
        `  sequência ${s.dictName}: ${s.status === 'missing-in-catalog' ? '✗ ausente no catálogo' : '○ órfã no catálogo'} (${s.note})`
      );
    }
  }
  logger.info('═════════════════════════════════════════════════════════════');
}
