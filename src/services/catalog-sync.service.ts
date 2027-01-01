import { Client } from 'pg';
import { logger } from './logger';
import { runWithSessions, getSyncConcurrency } from './async-pool';

const SCHEMA = 'public';

export interface CatalogApplyOptions {
  /** Número de sessões simultâneas (padrão: FLUENT_SYNC_CONCURRENCY ou 10). */
  concurrency?: number;
  /** Fábrica de sessões independentes conectadas ao banco destino. */
  createSession?: () => Promise<Client>;
}

function quoteIdent(identifier: string): string {
  return `"${identifier.replace(/"/g, '""')}"`;
}

function qualified(tableName: string): string {
  return `${quoteIdent(SCHEMA)}.${quoteIdent(tableName)}`;
}

function quoteLiteral(value: string): string {
  return `'${value.replace(/'/g, "''")}'`;
}

function toMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * Executa `fn` dentro de um SAVEPOINT do cliente informado (que deve estar em
 * transação). Se `fn` lançar erro, faz ROLLBACK TO SAVEPOINT para que a
 * transação principal não fique abortada e retorna ok=false.
 */
async function runInSavepoint<T>(
  client: Client,
  name: string,
  fn: () => Promise<T>
): Promise<{ ok: true; value: T } | { ok: false; error: unknown }> {
  const sp = quoteIdent(`sp_${name}`);
  await client.query(`SAVEPOINT ${sp}`);
  try {
    const value = await fn();
    await client.query(`RELEASE SAVEPOINT ${sp}`);
    return { ok: true, value };
  } catch (error) {
    try {
      await client.query(`ROLLBACK TO SAVEPOINT ${sp}`);
      await client.query(`RELEASE SAVEPOINT ${sp}`);
    } catch {
      /* ignore */
    }
    return { ok: false, error };
  }
}

// ---------------------------------------------------------------------------
// Configuração de empresa/filial (sufixos dos nomes físicos)
// ---------------------------------------------------------------------------
/**
 * Código da empresa usado para compor nomes físicos nos modos 1 e 2.
 * Default "0000" (valor real observado no banco fonte: a090000001 etc.).
 */
export function getCompanyCode(): string {
  return (process.env.FLUENT_COMPANY_CODE ?? '0000').trim();
}

/**
 * Máscara da filial (StrZero(Code, 3)) usada para compor nomes físicos no modo 2.
 * Default "001".
 */
export function getBranchMasked(): string {
  return (process.env.FLUENT_BRANCH_MASKED ?? '001').trim();
}

/**
 * Nome físico de um objeto do dicionário conforme o `modo` (0/1/2), espelhando
 * uImportCatalogApi.pas (CreateView / LoadSequences / LoadProcedures):
 *   modo 0 -> lower(nome)
 *   modo 1 -> lower(nome) + Company.Code + '000'
 *   modo 2 -> lower(nome) + Company.Code + Branch.BranchMasked
 */
export function physicalNameByModo(nome: string, modo: number): string {
  const base = (nome ?? '').toLowerCase();
  if (modo === 1) return base + getCompanyCode() + '000';
  if (modo === 2) return base + getCompanyCode() + getBranchMasked();
  return base;
}

function physicalSequenceName(seqname: string, modo: number): string {
  return `${physicalNameByModo(seqname, modo)}seq`;
}

/**
 * Converte o startvalue (inteiro, numérico/decimal ou texto) para bigint,
 * aceitando valores como "1", "1.0000" ou "10.9" (trunca a parte fracionária).
 */
export function parseSequenceStart(raw: unknown): bigint {
  const text = String(raw ?? '').trim();
  if (!text) return 1n;
  if (/^[+-]?\d+$/.test(text)) return BigInt(text);
  const numeric = Number(text);
  if (Number.isFinite(numeric)) return BigInt(Math.trunc(numeric));
  return 1n;
}

/** Sentinela de erro de compilação traduzida do Delphi (error_compile='<#$%^>'). */
const ERROR_COMPILE = '<#$%^>';

interface TranslateContext {
  modo: number;
  companyCode: string;
  branchMasked: string;
  /** codtable (upper) -> nome físico (tabela/view) para traduzir [(alias)] */
  tableAliasToPhysical: Map<string, string>;
  /** rotina (upper) -> nome físico (rotina) para traduzir ALIAS####??? */
  procAliasToPhysical: Map<string, string>;
}

/**
 * Traduz os marcadores do DDL Delphi para nomes físicos no destino:
 *   `ALIAS####???` -> nome físico da rotina referenciada
 *   `???`          -> Branch.CodeSQL (somente modo 2)
 *   `####`         -> Company.Code
 *   `[(ALIAS)]`    -> nome físico da tabela
 *
 * Retorna error=true quando alguma rotina referenciada não pôde ser resolvida
 * (o texto recebe ERROR_COMPILE, como no Delphi).
 */
export function translateMacros(sql: string, ctx: TranslateContext): { sql: string; error: boolean } {
  let result = sql ?? '';
  let error = false;

  // 1) ALIAS####??? / ALIAS####000 -> nome físico da rotina referenciada
  result = result.replace(/([A-Za-z_][A-Za-z0-9_]*)####(?:\?\?\?|000)/gi, (_match, alias: string) => {
    const physical = ctx.procAliasToPhysical.get(alias.toUpperCase());
    if (physical == null) {
      error = true;
      return alias + ERROR_COMPILE;
    }
    return physical;
  });

  // 2) ??? -> Branch.CodeSQL (apenas modo exclusivo/filial = 2)
  if (ctx.modo === 2) {
    result = result.replace(/\?\?\?/g, ctx.branchMasked);
  }

  // 3) #### -> Company.Code (o que restou; ####??? já foi tratado)
  result = result.replace(/####/g, ctx.companyCode);

  // 4) [(ALIAS)] -> nome físico da tabela
  result = result.replace(/\[\(([^)]+)\)\]/gi, (match, alias: string) => {
    const physical = ctx.tableAliasToPhysical.get(alias.toUpperCase());
    return physical ?? match;
  });

  return { sql: result, error };
}

/** Aplica `fn` somente aos trechos de SQL fora de literais entre aspas simples. */
function mapOutsideSqlLiterals(sql: string, fn: (segment: string) => string): string {
  let out = '';
  let i = 0;
  while (i < sql.length) {
    if (sql[i] === "'") {
      let j = i + 1;
      let closed = false;
      while (j < sql.length) {
        if (sql[j] === "'") {
          if (sql[j + 1] === "'") {
            j += 2;
            continue;
          }
          j += 1;
          closed = true;
          break;
        }
        j += 1;
      }
      out += sql.slice(i, j);
      i = j;
      if (!closed) break;
    } else {
      let j = sql.indexOf("'", i);
      if (j < 0) j = sql.length;
      out += fn(sql.slice(i, j));
      i = j;
    }
  }
  return out;
}

/**
 * Tradução do `viewsql` de ss009 alinhada com `s_parser(company, branch)` usado
 * por `TSysUtils.Translate` no Delphi (`CreateView`):
 *   - a filial (`branch_`) é 0 para views padrão/compartilhadas e o código da
 *     filial para views exclusivas (modo 2);
 *   - `???` sempre vira a filial formatada ("000" ou a máscara configurada);
 *   - chamadas `ALIAS####???` / `ALIAS####000` seguidas de `(` são resolvidas
 *     pelo `modo` da rotina em ss036;
 *   - `[(ALIAS)]` é resolvido pelo `modo` da tabela em ss009;
 *   - `####` vira o código da empresa;
 *   - literais entre aspas simples não são alterados.
 *
 * Retorna `error=true` quando uma rotina ou tabela marcada não existe no
 * dicionário (equivalente ao `raise` de `s_parser_transpile`).
 */
export function translateViewSql(
  sql: string,
  ctx: {
    viewModo: number;
    companyCode: string;
    branchMasked: string;
    tableInfo: Map<string, AliasInfo>;
    procInfo: Map<string, AliasInfo>;
  }
): { sql: string; error: boolean } {
  const branchCode = ctx.viewModo === 2 ? ctx.branchMasked : '000';
  let error = false;

  const normalize = (token: string, modo: number): string => {
    const base = token.toLowerCase();
    if (modo === 1) return base + ctx.companyCode + '000';
    if (modo === 2) return base + ctx.companyCode + branchCode;
    return base;
  };

  const translateSegment = (segment: string): string => {
    let result = segment;

    // Chamadas de rotina marcadas: ALIAS####??? ou ALIAS####000 antes de "(".
    result = result.replace(
      /([A-Za-z_][A-Za-z0-9_]*)####(?:\?\?\?|000)(?=\s*\()/gi,
      (match, alias: string) => {
        const info = ctx.procInfo.get(alias.toUpperCase());
        if (!info) {
          error = true;
          return match;
        }
        return normalize(alias, info.modo);
      }
    );

    // ??? -> filial formatada; #### -> empresa.
    result = result.replace(/\?\?\?/g, branchCode);
    result = result.replace(/####/g, ctx.companyCode);

    // [(ALIAS)] -> nome físico da tabela.
    result = result.replace(/\[\(([^)]+)\)\]/g, (match, alias: string) => {
      const info = ctx.tableInfo.get(alias.trim().toUpperCase());
      if (!info) {
        error = true;
        return match;
      }
      return normalize(alias.trim(), info.modo);
    });

    return result;
  };

  const translated = mapOutsideSqlLiterals(sql ?? '', translateSegment);
  return { sql: translated, error };
}

function findMarkedTableAliases(sql: string): string[] {
  const aliases: string[] = [];
  const re = /\[\(([^)]+)\)\]/g;
  let match: RegExpExecArray | null;
  while ((match = re.exec(sql)) !== null) {
    const alias = match[1].trim().toUpperCase();
    if (alias && !aliases.includes(alias)) aliases.push(alias);
  }
  return aliases;
}

function findExclusiveTableReferences(sql: string, tableInfo: Map<string, AliasInfo>): string[] {
  const exclusive: string[] = [];
  for (const alias of findMarkedTableAliases(sql)) {
    const info = tableInfo.get(alias);
    if (info && info.modo === 2) exclusive.push(alias);
  }
  return exclusive;
}

// ---------------------------------------------------------------------------
// Metadados do catálogo usados para montar os mapas de tradução
// ---------------------------------------------------------------------------
interface AliasInfo {
  physical: string;
  modo: number;
}

async function readTableAliasInfo(source: Client): Promise<Map<string, AliasInfo>> {
  const { rows } = await source.query(
    `SELECT codtable, modo FROM ${qualified('ss009')} WHERE codtable IS NOT NULL`
  );
  const map = new Map<string, AliasInfo>();
  for (const row of rows as Array<{ codtable: string; modo: number | null }>) {
    const codtable = (row.codtable ?? '').trim();
    if (!codtable) continue;
    const modo = Number(row.modo ?? 0);
    map.set(codtable.toUpperCase(), { physical: physicalNameByModo(codtable, modo), modo });
  }
  return map;
}

async function readProcAliasInfo(source: Client): Promise<Map<string, AliasInfo>> {
  const { rows } = await source.query(
    `SELECT rotina, modo FROM ${qualified('ss036')} WHERE rotina IS NOT NULL`
  );
  const map = new Map<string, AliasInfo>();
  for (const row of rows as Array<{ rotina: string; modo: number | null }>) {
    const rotina = (row.rotina ?? '').trim();
    if (!rotina) continue;
    const modo = Number(row.modo ?? 0);
    map.set(rotina.toUpperCase(), { physical: physicalNameByModo(rotina, modo), modo });
  }
  return map;
}

function toPhysicalMap(info: Map<string, AliasInfo>): Map<string, string> {
  const map = new Map<string, string>();
  for (const [key, value] of info) map.set(key, value.physical);
  return map;
}

function toProcAliasMap(info: Map<string, AliasInfo>): Map<string, string> {
  return toPhysicalMap(info);
}

// ---------------------------------------------------------------------------
// Fase 1: sincronização do conteúdo do dicionário (ss* com stamp_)
// ---------------------------------------------------------------------------
export interface DictionarySyncOutcome {
  inserted: number;
  updated: number;
  kept: number;
  /** Tabelas ss* com stamp_ que não existem no destino (serão sincronizadas após criadas) */
  missingInDest: string[];
  /** Tabelas ss* com stamp_ sem PK utilizável (não sincronizadas) */
  noPrimaryKey: string[];
}

async function listStampTables(source: Client): Promise<string[]> {
  const { rows } = await source.query(
    `SELECT t.table_name
       FROM information_schema.tables t
       JOIN information_schema.columns c
         ON c.table_schema = t.table_schema
        AND c.table_name = t.table_name
        AND c.column_name = 'stamp_'
      WHERE t.table_schema = $1
        AND t.table_type = 'BASE TABLE'
        AND t.table_name LIKE 'ss%'
      ORDER BY t.table_name`,
    [SCHEMA]
  );
  return (rows as Array<{ table_name: string }>).map((r) => r.table_name);
}

async function readPrimaryKeyColumns(client: Client, tableName: string): Promise<string[]> {
  const { rows } = await client.query(
    `SELECT a.attname AS column_name
       FROM pg_index ix
       JOIN pg_class c ON c.oid = ix.indrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(ix.indkey)
      WHERE n.nspname = $1
        AND c.relname = $2
        AND ix.indisprimary
      ORDER BY array_position(ix.indkey, a.attnum)`,
    [SCHEMA, tableName]
  );
  return (rows as Array<{ column_name: string }>).map((r) => r.column_name);
}

/**
 * Sincroniza o conteúdo das tabelas do dicionário (`ss*`) que possuem `stamp_`
 * da fonte para o destino, comparando o carimbo por PK:
 *   - registro ausente no destino -> INSERT (preservando o stamp_ da fonte)
 *   - stamp_ fonte > stamp_ destino -> UPDATE
 *   - stamp_ destino >= stamp_ fonte -> mantém o registro do destino
 *
 * Quando `onlyTables` é informado, sincroniza apenas esse subconjunto
 * (usado para tentar de novo tabelas que ainda não existiam no destino).
 */
export async function syncDictionaryByStamp(
  source: Client,
  dest: Client,
  onlyTables?: Set<string>
): Promise<DictionarySyncOutcome> {
  const outcome: DictionarySyncOutcome = {
    inserted: 0,
    updated: 0,
    kept: 0,
    missingInDest: [],
    noPrimaryKey: [],
  };

  const tables = (await listStampTables(source)).filter((t) => !onlyTables || onlyTables.has(t));
  if (tables.length === 0) return outcome;

  logger.info(`Sincronização do dicionário por stamp_ em ${tables.length} tabela(s) ss*.`);

  const syncTable = async (tableName: string): Promise<void> => {
    const destExists = await dest.query('SELECT to_regclass($1) AS reg', [qualified(tableName)]);
    if (destExists.rows[0]?.reg == null) {
      outcome.missingInDest.push(tableName);
      return;
    }

    const pk = await readPrimaryKeyColumns(source, tableName);
    if (pk.length === 0) {
      outcome.noPrimaryKey.push(tableName);
      logger.warn(`  Tabela "${tableName}" tem stamp_ mas não possui PK; sincronização ignorada.`);
      return;
    }

    const { rows: srcRows } = await source.query(`SELECT * FROM ${qualified(tableName)}`);
    if (srcRows.length === 0) return;

    const columnNames = Object.keys(srcRows[0]);
    const pkSet = new Set(pk);
    const nonPkCols = columnNames.filter((c) => !pkSet.has(c));

    // Somente linhas com PK completa participam da sincronização
    const rowsWithKey = (srcRows as Array<Record<string, unknown>>).filter((row) =>
      pk.every((c) => row[c] !== null && row[c] !== undefined)
    );
    if (rowsWithKey.length === 0) return;

    const allColsSql = columnNames.map(quoteIdent).join(', ');
    const pkColsSql = pk.map(quoteIdent).join(', ');
    const updateSetSql = nonPkCols
      .map((c) => `${quoteIdent(c)} = EXCLUDED.${quoteIdent(c)}`)
      .join(', ');
    const conflictSql =
      updateSetSql.length > 0
        ? `ON CONFLICT (${pkColsSql}) DO UPDATE SET ${updateSetSql} WHERE EXCLUDED."stamp_" > ${quoteIdent(tableName)}."stamp_"`
        : `ON CONFLICT (${pkColsSql}) DO NOTHING`;

    // Lote de linhas por INSERT multi-linha (evita 1 round-trip por registro)
    const rowsPerBatch = Math.max(1, Math.min(500, Math.floor(60000 / columnNames.length)));
    const rowPlaceholders = (rowIndex: number): string => {
      const offset = rowIndex * columnNames.length;
      return `(${columnNames.map((_, i) => `$${offset + i + 1}`).join(', ')})`;
    };

    const savepointResult = await runInSavepoint(dest, `dict_${tableName}`, async () => {
      let tableInserted = 0;
      let tableUpdated = 0;

      for (let offset = 0; offset < rowsWithKey.length; offset += rowsPerBatch) {
        const batch = rowsWithKey.slice(offset, offset + rowsPerBatch);
        const params: unknown[] = [];
        const valuesSql: string[] = [];
        for (let rowIndex = 0; rowIndex < batch.length; rowIndex += 1) {
          const row = batch[rowIndex];
          valuesSql.push(rowPlaceholders(rowIndex));
          for (const col of columnNames) params.push(row[col]);
        }

        const sql =
          `INSERT INTO ${qualified(tableName)} (${allColsSql}) VALUES ${valuesSql.join(', ')} ` +
          `${conflictSql} RETURNING (xmax = 0) AS inserted`;

        const { rows: affected } = await dest.query(sql, params);
        for (const affectedRow of affected as Array<{ inserted: boolean }>) {
          if (affectedRow.inserted) tableInserted += 1;
          else tableUpdated += 1;
        }
      }

      return {
        tableInserted,
        tableUpdated,
        tableKept: rowsWithKey.length - tableInserted - tableUpdated,
      };
    });

    if (!savepointResult.ok) {
      throw savepointResult.error;
    }

    outcome.inserted += savepointResult.value.tableInserted;
    outcome.updated += savepointResult.value.tableUpdated;
    outcome.kept += savepointResult.value.tableKept;

    logger.info(
      `  Dicionário "${tableName}" (PK: ${pk.join(', ')}): ${rowsWithKey.length} registro(s), ` +
        `${savepointResult.value.tableInserted} inserido(s), ${savepointResult.value.tableUpdated} atualizado(s).`
    );
  };

  const failedTables: string[] = [];
  for (const tableName of tables) {
    try {
      await syncTable(tableName);
    } catch (error) {
      failedTables.push(tableName);
      logger.warn(`  Falha ao sincronizar o dicionário "${tableName}": ${toMessage(error)}`);
    }
  }
  // Segunda tentativa para tabelas que falharam (possível dependência de FK)
  for (const tableName of failedTables) {
    try {
      await syncTable(tableName);
    } catch (error) {
      logger.warn(`  Falha definitiva ao sincronizar o dicionário "${tableName}": ${toMessage(error)}`);
    }
  }

  return outcome;
}

// ---------------------------------------------------------------------------
// Fase 2: views (ss009.view=1, status=0)
// ---------------------------------------------------------------------------
async function objectExists(client: Client, name: string): Promise<boolean> {
  const { rows } = await client.query('SELECT to_regclass($1) AS reg', [qualified(name)]);
  return rows[0]?.reg != null;
}

export async function applyCatalogViews(
  source: Client,
  dest: Client,
  options: CatalogApplyOptions = {}
): Promise<{ created: number; skipped: number }> {
  const { rows } = await source.query(
    `SELECT codtable, descricao, modo, viewtype, viewsql
       FROM ${qualified('ss009')}
      WHERE status = 0
        AND "view" = 1
        AND codtable IS NOT NULL
      ORDER BY modo, codtable`
  );

  const tableInfo = await readTableAliasInfo(source);
  const procInfo = await readProcAliasInfo(source);
  const company = getCompanyCode();
  const branch = getBranchMasked();

  let created = 0;
  let skipped = 0;

  interface PendingView {
    viewName: string;
    modo: number;
    isMaterialized: boolean;
    sql: string;
    descricao: string | null;
  }

  const pending: PendingView[] = [];

  for (const row of rows as Array<Record<string, unknown>>) {
    const codtable = String(row['codtable'] ?? '').trim();
    const viewsql = row['viewsql'] == null ? '' : String(row['viewsql']);
    const modo = Number(row['modo'] ?? 0);
    const viewtype = Number(row['viewtype'] ?? 0);
    if (!codtable) continue;

    if (!viewsql.trim()) {
      logger.warn(`  View "${codtable}" ignorada: viewsql vazio.`);
      skipped += 1;
      continue;
    }

    const viewName = physicalNameByModo(codtable, modo);
    if (await objectExists(dest, viewName)) {
      skipped += 1;
      continue;
    }

    // Validação de exclusividade (CreateView): views compartilhadas/padrão não
    // podem referenciar tabelas exclusivas (modo 2).
    if (modo !== 2) {
      const exclusiveTables = findExclusiveTableReferences(viewsql, tableInfo);
      if (exclusiveTables.length > 0) {
        logger.warn(
          `  View "${viewName}" (${modo === 1 ? 'compartilhada' : 'padrão'}) não pode referenciar ` +
            `tabela(s) exclusiva(s): ${exclusiveTables.join(', ')}.`
        );
        skipped += 1;
        continue;
      }
    }

    const translated = translateViewSql(viewsql, {
      viewModo: modo,
      companyCode: company,
      branchMasked: branch,
      tableInfo,
      procInfo,
    });
    if (translated.error) {
      logger.warn(
        `  View "${viewName}" ignorada: rotina ou tabela referenciada não localizada no dicionário.`
      );
      skipped += 1;
      continue;
    }

    pending.push({
      viewName,
      modo,
      isMaterialized: viewtype === 1,
      sql: translated.sql,
      descricao: row['descricao'] == null ? null : String(row['descricao']),
    });
  }

  // Várias passadas: views podem depender de outras views criadas depois delas
  // (a ordem do catálogo não é topológica). Repetimos até não haver progresso.
  const parallelViews =
    Boolean(options.createSession) && getSyncConcurrency(options.concurrency) > 1;
  let remaining = pending;
  let pass = 0;
  while (remaining.length > 0 && pass < 10) {
    pass += 1;
    const next: PendingView[] = [];

    if (parallelViews && options.createSession) {
      // Criação das views desta passada em sessões independentes (autocommit).
      // Views que dependem de outras ainda não criadas falham e são tentadas
      // novamente na próxima passada.
      const run = await runWithSessions(remaining, {
        concurrency: options.concurrency,
        createSession: options.createSession,
        stopOnError: false,
        handler: async (view, client) => {
          const kindSql = view.isMaterialized ? 'MATERIALIZED VIEW' : 'VIEW';
          await client.query(`CREATE ${kindSql} ${qualified(view.viewName)} AS ${view.sql}`);
          if (view.descricao) {
            try {
              await client.query(
                `COMMENT ON ${kindSql} ${qualified(view.viewName)} IS ${quoteLiteral(view.descricao)}`
              );
            } catch (error) {
              logger.debug(
                `  Comentário da view "${view.viewName}" não aplicado: ${toMessage(error)}`
              );
            }
          }
        },
      });
      for (const result of run) {
        const view = remaining[result.index];
        if (!result.ok) {
          next.push(view);
          logger.debug(
            `  View "${view.viewName}" adiada (passada ${pass}): ${toMessage(result.error)}`
          );
          continue;
        }
        created += 1;
        logger.info(
          `  View ${view.isMaterialized ? 'materializada ' : ''}"${view.viewName}" criada (modo ${view.modo}).`
        );
      }
    } else {
      for (const view of remaining) {
        const kindSql = view.isMaterialized ? 'MATERIALIZED VIEW' : 'VIEW';
        const createResult = await runInSavepoint(dest, `view_${view.viewName}`, async () => {
          await dest.query(`CREATE ${kindSql} ${qualified(view.viewName)} AS ${view.sql}`);
        });
        if (!createResult.ok) {
          next.push(view);
          logger.debug(
            `  View "${view.viewName}" adiada (passada ${pass}): ${toMessage(createResult.error)}`
          );
          continue;
        }

        created += 1;
        logger.info(`  View ${view.isMaterialized ? 'materializada ' : ''}"${view.viewName}" criada (modo ${view.modo}).`);

        if (view.descricao) {
          const commentKind = view.isMaterialized ? 'MATERIALIZED VIEW' : 'VIEW';
          const descricao = view.descricao;
          await runInSavepoint(dest, `comment_${view.viewName}`, async () => {
            await dest.query(
              `COMMENT ON ${commentKind} ${qualified(view.viewName)} IS ${quoteLiteral(descricao)}`
            );
          });
        }
      }
    }

    if (next.length === remaining.length) {
      // Sem progresso nesta passada: registrar os erros e encerrar
      for (const view of next) {
        skipped += 1;
        logger.warn(`  Falha ao criar view "${view.viewName}" (dependência não satisfeita ou erro de SQL).`);
      }
      remaining = [];
      break;
    }
    remaining = next;
  }

  if (remaining.length > 0 && pass >= 10) {
    for (const view of remaining) {
      skipped += 1;
      logger.warn(`  Falha ao criar view "${view.viewName}" após ${pass} passadas.`);
    }
  }

  return { created, skipped };
}

// ---------------------------------------------------------------------------
// Fase 3: sequências do dicionário (ss006)
// ---------------------------------------------------------------------------
export async function applyCatalogSequences(
  source: Client,
  dest: Client
): Promise<{ created: number; skipped: number }> {
  const { rows } = await source.query(
    `SELECT seqname, modo, increment_, startvalue, rotina, descri
       FROM ${qualified('ss006')}
      ORDER BY seqname`
  );

  const sequences = rows as Array<Record<string, unknown>>;
  let created = 0;
  let skipped = 0;
  if (sequences.length === 0) return { created, skipped };

  const procInfo = await readProcAliasInfo(source);

  for (const row of sequences) {
    const seqname = String(row['seqname'] ?? '').trim();
    if (!seqname) continue;
    const modo = Number(row['modo'] ?? 0);
    const physical = physicalSequenceName(seqname, modo);

    if (await objectExists(dest, physical)) {
      skipped += 1;
      continue;
    }

    const incrementRaw = Number(row['increment_'] ?? 1);
    const increment = Number.isFinite(incrementRaw) && incrementRaw > 0 ? Math.trunc(incrementRaw) : 1;

    let startRaw: unknown = row['startvalue'];
    const rotina = row['rotina'] == null ? '' : String(row['rotina']).trim();
    if (rotina) {
      // LoadSequences (uImportCatalogApi.pas:5541-5551): o nome da rotina usa o
      // `modo` de ss036 e a filial da linha de ss006 (000 quando a sequência é
      // padrão/compartilhada; BranchMasked quando a sequência é exclusiva).
      const proc = procInfo.get(rotina.toUpperCase());
      if (!proc) {
        logger.warn(
          `  Sequência "${seqname}": rotina "${rotina}" não localizada em ss036; usando startvalue (${String(startRaw)}).`
        );
      } else {
        let procPhysical = rotina.toLowerCase();
        if (proc.modo > 0) {
          procPhysical += getCompanyCode();
          if (proc.modo === 1) procPhysical += '000';
          else if (proc.modo === 2) procPhysical += modo === 2 ? getBranchMasked() : '000';
        }
        try {
          const { rows: valueRows } = await source.query(
            `SELECT ${quoteIdent(procPhysical)}() AS value`
          );
          const value = valueRows[0]?.value;
          if (value != null) startRaw = value;
        } catch (error) {
          logger.warn(
            `  Sequência "${seqname}": falha ao executar ${procPhysical}(); usando startvalue (${toMessage(error)}).`
          );
        }
      }
    }

    const start = parseSequenceStart(startRaw);

    const createResult = await runInSavepoint(dest, `seq_${physical}`, async () => {
      await dest.query(
        `CREATE SEQUENCE ${qualified(physical)} INCREMENT BY ${increment} START WITH ${start.toString()}`
      );
    });
    if (!createResult.ok) {
      skipped += 1;
      logger.warn(`  Falha ao criar sequência "${physical}": ${toMessage(createResult.error)}`);
      continue;
    }
    created += 1;
    logger.info(`  Sequência "${physical}" criada (modo ${modo}, increment ${increment}, start ${start.toString()}).`);
  }

  return { created, skipped };
}

// ---------------------------------------------------------------------------
// Fase 4: procedures/funções do dicionário (ss036)
// ---------------------------------------------------------------------------
interface CatalogProcedure {
  rotina: string;
  modo: number;
  tipo: number;
  stmt: string | null;
}

async function readCatalogProcedures(source: Client): Promise<CatalogProcedure[]> {
  // SelectProcedures (uImportCatalogApi.pas:2003-2012)
  const { rows } = await source.query(
    `SELECT rotina, modo, tipo, stmt
       FROM ${qualified('ss036')}
      WHERE tipo <> 2
     UNION
     SELECT r.rotina, t.modo, r.tipo, r.stmt
       FROM ${qualified('ss036')} r
       JOIN ${qualified('ss009')} t ON t.codtable = r.codtable
      WHERE r.tipo = 2`
  );
  return (rows as Array<Record<string, unknown>>).map((row) => ({
    rotina: String(row['rotina'] ?? '').trim(),
    modo: Number(row['modo'] ?? 0),
    tipo: Number(row['tipo'] ?? 0),
    stmt: row['stmt'] == null ? null : String(row['stmt']),
  }));
}

async function functionExists(dest: Client, name: string): Promise<boolean> {
  const { rows } = await dest.query(
    `SELECT 1
       FROM pg_proc p
       JOIN pg_namespace n ON n.oid = p.pronamespace
      WHERE n.nspname = $1
        AND lower(p.proname) = lower($2)
      LIMIT 1`,
    [SCHEMA, name]
  );
  return rows.length > 0;
}

export async function applyCatalogProcedures(
  source: Client,
  dest: Client,
  options: CatalogApplyOptions = {}
): Promise<{ applied: number; skipped: number; failed: number }> {
  const procedures = await readCatalogProcedures(source);
  let applied = 0;
  let skipped = 0;
  let failed = 0;
  const toApply: Array<{ physical: string; rotina: string; modo: number; sql: string }> = [];

  const tableInfo = await readTableAliasInfo(source);
  const tableAliases = toPhysicalMap(tableInfo);
  const procInfo = await readProcAliasInfo(source);
  const procAliases = toProcAliasMap(procInfo);
  const company = getCompanyCode();
  const branch = getBranchMasked();

  // Aplica em ordem determinística; rotinas já existentes no destino são ignoradas
  // (equivalente ao Locate em mcsysprocedures/mcsysviews/mcsysaggregates).
  const ordered = [...procedures].sort((a, b) => a.rotina.localeCompare(b.rotina));

  for (const proc of ordered) {
    const { rotina, modo, stmt } = proc;
    if (!rotina) continue;

    if (!stmt || !stmt.trim()) {
      skipped += 1;
      continue;
    }

    const physical = physicalNameByModo(rotina, modo);

    if (await functionExists(dest, physical)) {
      skipped += 1;
      continue;
    }

    // Validação das referências ALIAS####??? / ALIAS####000 (ProcPrepare: 2145-2219)
    let invalidReference = false;
    const refRe = /([A-Za-z_][A-Za-z0-9_]*)####(?:\?\?\?|000)/gi;
    let match: RegExpExecArray | null;
    while ((match = refRe.exec(stmt)) !== null) {
      const alias = match[1].toUpperCase();
      const refInfo = procInfo.get(alias);
      if (!refInfo) {
        logger.warn(
          `  Rotina "${rotina}" referencia "${match[1]}" não localizada em ss036; não aplicada.`
        );
        invalidReference = true;
        break;
      }
      if (alias !== rotina.toUpperCase()) {
        if (modo === 0 && refInfo.modo > 0) {
          logger.warn(
            `  Rotina "${rotina}" (padrão) não pode referenciar "${match[1]}" (${refInfo.modo === 1 ? 'compartilhada' : 'exclusiva'}).`
          );
          invalidReference = true;
          break;
        }
        if (modo === 1 && refInfo.modo === 2) {
          logger.warn(
            `  Rotina "${rotina}" (compartilhada) não pode referenciar "${match[1]}" (exclusiva).`
          );
          invalidReference = true;
          break;
        }
      }
    }
    if (invalidReference) {
      failed += 1;
      continue;
    }

    // Validação de exclusividade de tabelas (ApplyProcedure: 2372-2398):
    // rotinas compartilhadas (modo 1) não podem referenciar tabelas exclusivas
    // (ss009.modo = 2). Rotinas padrão (modo 0) também não têm filial definida
    // para resolver o nome físico de uma tabela exclusiva.
    if (modo !== 2) {
      const exclusiveTables = findExclusiveTableReferences(stmt, tableInfo);
      if (exclusiveTables.length > 0) {
        const label = modo === 1 ? 'compartilhada' : 'padrão';
        const plural = exclusiveTables.length > 1 ? 'são exclusivas e não podem ser referenciadas' : 'é exclusiva e não pode ser referenciada';
        logger.warn(
          `  Rotina "${rotina}" (${label}) não aplicada: ${
            exclusiveTables.length > 1 ? 'as tabelas ' : 'a tabela '
          }${exclusiveTables.join(', ')} ${plural} por rotina ${label}.`
        );
        failed += 1;
        continue;
      }
    }

    if (modo === 1 && stmt.includes('???')) {
      logger.warn(`  Rotina "${rotina}" (compartilhada) tem referência a rotina por filial (???).`);
    }

    const translated = translateMacros(stmt, {
      modo,
      companyCode: company,
      branchMasked: branch,
      tableAliasToPhysical: tableAliases,
      procAliasToPhysical: procAliases,
    });

    if (translated.error || translated.sql.includes(ERROR_COMPILE)) {
      logger.warn(`  Rotina "${rotina}" não aplicada: referência inválida permaneceu no DDL.`);
      failed += 1;
      continue;
    }

    // Normaliza tabs como o Delphi (ProcTranslate:2293) e executa o DDL.
    const sqlToRun = translated.sql.replace(/\t/g, '   ');
    toApply.push({ physical, rotina, modo, sql: sqlToRun });
  }

  const parallelProcedures =
    Boolean(options.createSession) && getSyncConcurrency(options.concurrency) > 1;
  if (parallelProcedures && options.createSession) {
    logger.info(
      `  Aplicando ${toApply.length} rotina(s) em ${getSyncConcurrency(options.concurrency)} sessões simultâneas`
    );
    const run = await runWithSessions(toApply, {
      concurrency: options.concurrency,
      createSession: options.createSession,
      stopOnError: false,
      handler: async (item, client) => {
        await client.query(item.sql);
      },
    });
    for (const result of run) {
      const item = toApply[result.index];
      if (!result.ok) {
        failed += 1;
        logger.warn(`  Falha ao aplicar rotina "${item.physical}": ${toMessage(result.error)}`);
        continue;
      }
      applied += 1;
      logger.info(`  Rotina "${item.physical}" aplicada (modo ${item.modo}).`);
    }
  } else {
    for (const item of toApply) {
      const applyResult = await runInSavepoint(dest, `proc_${item.physical}`, async () => {
        await dest.query(item.sql);
      });
      if (!applyResult.ok) {
        failed += 1;
        logger.warn(`  Falha ao aplicar rotina "${item.physical}": ${toMessage(applyResult.error)}`);
        continue;
      }
      applied += 1;
      logger.info(`  Rotina "${item.physical}" aplicada (modo ${item.modo}).`);
    }
  }

  return { applied, skipped, failed };
}
