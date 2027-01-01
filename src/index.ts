import * as path from 'path';
import { config as loadEnv } from 'dotenv';

// Carrega o .env da raiz do projeto mesmo se o CLI for executado de outro diretório
loadEnv({ path: path.resolve(__dirname, '..', '.env') });
// Fallback: .env do diretório atual (dotenv não sobrescreve variáveis já definidas)
loadEnv();

import {
  handler,
  directExportFromSourceToDest,
  directImportFromSourceToDest,
  directSyncFromSourceToDest,
  directExportDataFromSourceToDest,
  directDropSystemObjects,
  testPostgresConnection,
  maskConnectionString,
} from './services/initialize-database';
import type {
  ConnectionEnvVar,
  SyncResult,
  TableSyncResult,
  DataExportResult,
  DropResult,
} from './services/initialize-database';
import type { DropDictionaryResult } from './services/postgres-sync.service';
import {
  setupSupabaseConfiguration,
  addSupabaseConfiguration,
  removeSupabaseConfiguration,
  listSupabaseConfigurations,
  getSupabaseConfiguration,
} from './services/supabase-config.service';
import { logger } from './services/logger';
import { PrismaClient } from '@prisma/client';
import { Client } from 'pg';
import {
  getConnectionConfig,
  reconcileDictionary,
  printDictionaryReconcile,
  directDropDictionaryObjects,
} from './services/postgres-sync.service';

let prismaInstance: PrismaClient | null = null;

// Lazy: comandos de sync (pg) e de configuração via arquivo não dependem de DB_URL
function getPrisma(): PrismaClient {
  if (!prismaInstance) {
    prismaInstance = new PrismaClient();
  }
  return prismaInstance;
}

function parseTableNames(arg?: string): string[] | undefined {
  if (!arg) return undefined;
  const names = arg
    .split(',')
    .map((name) => name.trim())
    .filter(Boolean);
  return names.length > 0 ? names : undefined;
}

function printTableResults(results: TableSyncResult[]): void {
  for (const r of results) {
    if (r.success) {
      logger.success(
        `  ✅ ${r.table} (${r.columnsCount} colunas, ${r.indexesCount} índices, ${r.triggersCount} triggers, ${r.constraintsCount} constraints)`
      );
    } else {
      logger.error(`  ❌ ${r.table}: ${r.error ?? 'erro desconhecido'}`);
    }
  }
}

function printDataSummary(data?: DataExportResult): void {
  if (!data) return;
  logger.info(
    `Dados (ss009.table_sys=1 ou export=1): ${data.copiedTables} tabela(s) copiada(s), ${data.rowsCopied} linha(s), ` +
      `${data.skippedTables} ignorada(s), ${data.unresolvedTables} sem tabela física ` +
      `(marcadas: ${data.flaggedTables}, resolvidas: ${data.resolvedTables}, selecionadas: ${data.selectedTables})`
  );
}

/**
 * Reporta falha de uma operação de sync no console/log e ajusta o exit code.
 * @returns true se a operação teve sucesso
 */
function ensureSuccess(result: SyncResult): boolean {
  if (result.success) return true;
  logger.error(`❌ ${result.message}`);
  if (result.error) logger.error(`📝 ${result.error}`);
  process.exitCode = 1;
  return false;
}

async function resetLocalDatabase(): Promise<void> {
  const prisma = getPrisma();
  logger.info('Banco local: removendo schema public (DROP SCHEMA IF EXISTS public CASCADE)');
  await prisma.$executeRawUnsafe('DROP SCHEMA IF EXISTS public CASCADE');
  logger.info('Banco local: recriando schema public (CREATE SCHEMA public)');
  await prisma.$executeRawUnsafe('CREATE SCHEMA public');
  logger.success('Banco local: schema public recriado');
}

const startedAt = Date.now();

async function main() {
  let args = process.argv.slice(2);
  const command = args[0];
  
  // Tratar flag --data antes de processar nomes de tabela
  let dataFlag = true; // default: inclui dados
  // Remover a flag --data=yes ou --data=no dos args, se presente
  // Isso evita que a flag seja confundida com nome de tabela
  const dataArg = args.find((arg) => arg === '--data=yes' || arg === '--data=no');
  if (dataArg) {
    dataFlag = dataArg === '--data=yes';
    // Filtrar a flag de dados, mantendo o comando e demais args
    args = [command, ...args.slice(1).filter((arg) => arg !== dataArg)];
  }

  logger.info('=== Fluent Database Sync - Supabase Integration ===');
  logger.info(`Comando: ${command ?? '(nenhum)'} | Arquivo de log: ${logger.logFilePath()}`);
  logger.info(`Modo dados: ${dataFlag ? 'com dados' : 'apenas estrutura'}`);

  switch (command) {
    case 'export': {
      logger.info('Exportação local: iniciando');
      const exportResult = await import('./services/export-structure').then((m) =>
        m.exportCurrentStructure()
      );
      logger.success(`Exportação local: ${exportResult.message}`);
      // Nota: exportação de estrutura direta não implementada -
      // use o fluxo principal de sincronização
      logger.info('Use --command sync:supabase para sincronização completa');
      break;
    }

    case 'export:supabase': {
      const tableNames = parseTableNames(args[1]);
      logger.info('Exportação: aplicando a estrutura do banco fonte no banco destino');
      if (tableNames) logger.info(`Filtro de tabelas: ${tableNames.join(', ')}`);
      const result = await directExportFromSourceToDest(tableNames);
      if (ensureSuccess(result)) {
        logger.success(`Exportação: ${result.message}`);
        logger.info(`Tabelas processadas: ${result.tablesProcessed ?? 0}`);
      }
      printTableResults(result.results);
      // Se --data=yes, também exportar dados das tabelas com ss009.export=1
      if (dataFlag) {
        const data = await directExportDataFromSourceToDest(tableNames);
        printDataSummary(data);
        if (data.success) {
          logger.success(`Exportação de dados: ${data.message}`);
        } else {
          logger.error(`❌ ${data.message}`);
          if (data.error) logger.error(`📝 ${data.error}`);
          process.exitCode = 1;
        }
      } else {
        logger.info('Modo: apenas estrutura (dados não exportados use --data=yes)');
      }
      break;
    }

    case 'export:data':
    case 'export:data:supabase': {
      const tableNames = parseTableNames(args[1]);
      logger.info('Exportação de dados: exportando dados das tabelas com (table_sys=1 ou export=1) em ss009');
      if (tableNames) logger.info(`Filtro de tabelas: ${tableNames.join(', ')}`);
      const data = await directExportDataFromSourceToDest(tableNames, { warnUnselected: true });
      printDataSummary(data);
      if (data.success) {
        logger.success(`Exportação de dados: ${data.message}`);
      } else {
        logger.error(`❌ ${data.message}`);
        if (data.error) logger.error(`📝 ${data.error}`);
        process.exitCode = 1;
      }
      break;
    }

    case 'export:and:import:supabase': {
      logger.info('Export & Import: executando sincronização completa (fonte -> destino)');
      const tableNames = parseTableNames(args[1]);
      if (tableNames) logger.info(`Filtro de tabelas: ${tableNames.join(', ')}`);
      const result = await directSyncFromSourceToDest(tableNames);
      if (ensureSuccess(result)) {
        logger.success(`Export & Import: ${result.message}`);
        logger.info(
          `Tabelas exportadas: ${result.exportedTables ?? 0} | importadas: ${result.importedTables ?? 0}`
        );
      }
      printTableResults(result.results);
      printDataSummary(result.data);
      break;
    }

    case 'import:supabase': {
      const tableNames = parseTableNames(args[1]);
      logger.info('Importação: aplicando a estrutura do banco fonte no banco destino');
      if (tableNames) {
        logger.info(`Filtro de tabelas: ${tableNames.join(', ')}`);
      }
      const result = await directImportFromSourceToDest(tableNames);
      if (ensureSuccess(result)) {
        logger.success(`Importação: ${result.message}`);
        logger.info(`Tabelas processadas: ${result.tablesProcessed ?? 0}`);
      }
      printTableResults(result.results);
      printDataSummary(result.data);
      break;
    }

    case 'sync:supabase': {
      const tableNames = parseTableNames(args[1]);
      logger.info('Sincronização: executando fluxo completo (fonte -> destino)');
      if (tableNames) {
        logger.info(`Filtro de tabelas: ${tableNames.join(', ')}`);
      }
      const result = await directSyncFromSourceToDest(tableNames);
      if (ensureSuccess(result)) {
        logger.success(`Sincronização completa: ${result.message}`);
        logger.info(
          `Tabelas exportadas: ${result.exportedTables ?? 0} | importadas: ${result.importedTables ?? 0}`
        );
      }
      printTableResults(result.results);
      printDataSummary(result.data);
      break;
    }

    case 'drop:system:supabase': {
      logger.info('Remoção: removendo objetos de sistema do catálogo (views, sequências, procedimentos)');
      if (!process.env.SUPABASE_SOURCE_URL || !process.env.SUPABASE_DEST_URL) {
        logger.error('É necessário configurar as variáveis SUPABASE_SOURCE_URL e SUPABASE_DEST_URL no .env.');
        process.exitCode = 1;
        break;
      }
      const dest = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
      const source = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
      await Promise.all([source.connect(), dest.connect()]);
      const dropResult = await directDropSystemObjects(source, dest);
      if (dropResult.success) {
        logger.success(`Remoção de objetos de sistema concluída: ${dropResult.message}`);
        logger.info(`Views removidas: ${dropResult.droppedViews.length}, Tabelas removidas: ${dropResult.droppedTables.length}, Constraints FK removidas: ${dropResult.droppedConstraints.length}`);
      } else {
        logger.error(`❌ Falha ao remover objetos de sistema: ${dropResult.error ?? 'sem erro detalhado'}`);
        process.exitCode = 1;
      }
      try { await source.end(); } catch { /* ignore */ }
      try { await dest.end(); } catch { /* ignore */ }
      break;
    }

    case 'drop:dictionary:supabase': {
      logger.info('Remoção: removendo TODOS os objetos de sistema do dicionário (procedures, views, índices, constraints, tabelas, sequências)');
      if (!process.env.SUPABASE_SOURCE_URL || !process.env.SUPABASE_DEST_URL) {
        logger.error('É necessário configurar as variáveis SUPABASE_SOURCE_URL e SUPABASE_DEST_URL no .env.');
        process.exitCode = 1;
        break;
      }
      const dest = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
      const source = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
      await Promise.all([source.connect(), dest.connect()]);
      const dropResult = await directDropDictionaryObjects(source, dest);
      if (dropResult.success) {
        logger.success(`Remoção de objetos de sistema do dicionário concluída: ${dropResult.message}`);
        logger.info(`Procedures removidas: ${dropResult.droppedProcedures.length}, Views removidas: ${dropResult.droppedViews.length}, Índices removidos: ${dropResult.droppedIndexes.length}, Constraints removidas: ${dropResult.droppedConstraints.length}, Tabelas removidas: ${dropResult.droppedTables.length}, Sequências removidas: ${dropResult.droppedSequences.length}`);
      } else {
        logger.error(`❌ Falha ao remover objetos de sistema do dicionário: ${dropResult.error ?? 'sem erro detalhado'}`);
        process.exitCode = 1;
      }
      try { await source.end(); } catch { /* ignore */ }
      try { await dest.end(); } catch { /* ignore */ }
      break;
    }

    case 'reconcile:dictionary': {
      logger.info('De/para: cruzando dicionário (ss*) com catálogo (pg_*) do destino');
      if (!process.env.SUPABASE_SOURCE_URL || !process.env.SUPABASE_DEST_URL) {
        logger.error('É necessário configurar as variáveis SUPABASE_SOURCE_URL e SUPABASE_DEST_URL no .env.');
        process.exitCode = 1;
        break;
      }
      const dest = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
      const source = new Client(getConnectionConfig('SUPABASE_SOURCE_URL'));
      await Promise.all([source.connect(), dest.connect()]);
      try {
        const recon = await reconcileDictionary(source, dest);
        printDictionaryReconcile(recon);
        if (!recon.success) {
          process.exitCode = 1;
        }
      } finally {
        try { await source.end(); } catch { /* ignore */ }
        try { await dest.end(); } catch { /* ignore */ }
      }
      break;
    }

    case 'drop:database': {
      logger.info('Remoção de banco: removendo todos os objetos do banco destino (tables, triggers, procedures, views) com CASCADE');
      if (!process.env.SUPABASE_DEST_URL) {
        logger.error('É necessário configurar a variável SUPABASE_DEST_URL no .env.');
        process.exitCode = 1;
        break;
      }
      const dest = new Client(getConnectionConfig('SUPABASE_DEST_URL'));
      await dest.connect();
      try {
        // Executa DROP SCHEMA public CASCADE para remover todos os objetos
        await dest.query('DROP SCHEMA public CASCADE');
        await dest.query('CREATE SCHEMA public');
        logger.success('Remoção de banco concluída: todos os objetos foram removidos e o schema foi recriado');
      } catch (error) {
        logger.error(`❌ Falha ao remover objetos do banco: ${(error as Error).message}`);
        process.exitCode = 1;
      }
      try { await dest.end(); } catch { /* ignore */ }
      break;
    }

    case 'init': {
      logger.info('Inicialização: preparando banco de dados local (prisma db push)');
      const result = await handler();
      logger.info(`Resposta: ${result.body}`);
      break;
    }

    case 'status': {
      logger.info('Status: consultando banco local (Prisma)');
      const prisma = getPrisma();
      const count = await prisma.tableDefinition.count();
      logger.info(`Tabelas no banco: ${count}`);
      const tables = await prisma.tableDefinition.findMany({
        take: 5,
        include: { fields: true },
      });
      tables.forEach((t) => {
        logger.info(`  - ${t.name}: ${t.fields.length} campos`);
      });
      break;
    }

    case 'reset': {
      logger.warn('Reset: removendo o schema public do banco local (DB_URL) — operação destrutiva');
      await resetLocalDatabase();
      logger.success('Banco reiniciado');
      break;
    }

    case 'reset-and-init': {
      logger.warn('Reset: removendo o schema public do banco local (DB_URL) — operação destrutiva');
      await resetLocalDatabase();
      logger.info('Inicialização: recriando schema do Prisma após o reset');
      const initResult = await handler();
      logger.info(`Resultado: ${initResult.body}`);
      break;
    }

    case 'check:supabase': {
      logger.info('Verificação: testando conexões dos bancos configurados');
      const envVars: ConnectionEnvVar[] = ['SUPABASE_SOURCE_URL', 'SUPABASE_DEST_URL'];

      for (const envVar of envVars) {
        const label = envVar === 'SUPABASE_SOURCE_URL' ? 'Fonte' : 'Destino';
        const rawValue = process.env[envVar];

        if (!rawValue || !rawValue.trim()) {
          logger.warn(`${label}: ${envVar} não configurada`);
          process.exitCode = 1;
          continue;
        }

        const masked = maskConnectionString(rawValue);
        logger.info(`Testando conexão ${label}: ${masked}`);
        const test = await testPostgresConnection(envVar);
        if (test.ok) {
          logger.success(`${label}: conexão OK (${masked})`);
        } else {
          logger.error(`${label}: ${test.error ?? 'falha na conexão'} (${masked})`);
          process.exitCode = 1;
        }
      }
      break;
    }

    // === COMANDOS DE CONFIGURAÇÃO SUPABASE ===

    case 'supabase:config:setup': {
      logger.info('Setup: verificando tabela de configurações Supabase');
      await setupSupabaseConfiguration();
      break;
    }

    case 'supabase:config:add': {
      if (!args[1] || !args[2] || !args[3]) {
        logger.error(
          'Utilização: node dist/index.js supabase:config:add <nome> <url_fonte> <url_destino>'
        );
        process.exitCode = 1;
        break;
      }
      logger.info('Configuração Supabase: adicionando nova configuração');
      await addSupabaseConfiguration(args[1], args[2], args[3]);
      break;
    }

    case 'supabase:config:remove': {
      if (!args[1]) {
        logger.error('Especifique o nome da configuração a remover');
        process.exitCode = 1;
        break;
      }
      logger.info('Configuração Supabase: removendo configuração');
      await removeSupabaseConfiguration(args[1]);
      break;
    }

    case 'supabase:config:list': {
      logger.info('Configuração Supabase: listando configurações');
      await listSupabaseConfigurations();
      break;
    }

    case 'supabase:config:get': {
      if (!args[1]) {
        logger.error('Especifique o nome da configuração');
        process.exitCode = 1;
        break;
      }
      logger.info('Configuração Supabase: consultando configuração');
      await getSupabaseConfiguration(args[1]);
      break;
    }

    default: {
      logger.info('Comandos disponíveis:');
      logger.info('  node dist/index.js export                       - Exportar metadados locais (Prisma) para export/structure.json');
      logger.info('  node dist/index.js export:supabase [t1,t2]      - Aplicar estrutura do banco fonte no destino e exportar dados das tabelas com ss009.table_sys=1 ou export=1 (padrão: com dados; --data=no para somente estrutura)');
      logger.info('  node dist/index.js export:data [t1,t2]          - Exportar somente os dados das tabelas com ss009.table_sys=1 ou export=1 (filtro opcional; alias: export:data:supabase)');
      logger.info('  node dist/index.js import:supabase [t1,t2]      - Aplicar estrutura do fonte no destino e exportar dados (filtro opcional de tabelas)');
      logger.info('  node dist/index.js sync:supabase [t1,t2]        - Sincronização completa fonte -> destino (estrutura + dados; filtro opcional; dependências incluídas automaticamente)');
      logger.info('  node dist/index.js drop:system:supabase          - Remove objetos de sistema do destino marcados com ss009.table_sys=1 ou export=1 (views, sequências, tabelas)');
      logger.info('  node dist/index.js drop:dictionary:supabase      - Remove TODOS os objetos de sistema do dicionário (procedures, views, índices, constraints, tabelas, sequências)');
      logger.info('  node dist/index.js reconcile:dictionary          - De/para: cruza dicionário (ss009/ss012/ss013/ss032/ss036/ss014) com catálogo (pg_tables/columns/index/constraint/trigger/sequence)');
      logger.info('  node dist/index.js drop:database                 - Remove todos os objetos do banco destino (tables, triggers, procedures, views) com CASCADE');
      logger.info('  node dist/index.js export:and:import:supabase   - Alias para sincronização completa');
      logger.info('  node dist/index.js check:supabase               - Validar e testar conexões fonte/destino');
      logger.info('  node dist/index.js init                         - Inicializar banco local (prisma db push)');
      logger.info('  node dist/index.js status                       - Mostrar status atual do banco local');
      logger.info('  node dist/index.js reset                        - Resetar schema public do banco local');
      logger.info('  node dist/index.js reset-and-init               - Resetar e inicializar o banco local');
      logger.info('');
      logger.info('  === COMANDOS DE CONFIGURAÇÃO ===');
      logger.info('  node dist/index.js supabase:config:setup        - Verificar/criar tabela de config e listar configurações');
      logger.info('  node dist/index.js supabase:config:add <nome> <url_fonte> <url_destino> - Adicionar config');
      logger.info('  node dist/index.js supabase:config:remove <nome> - Remover config');
      logger.info('  node dist/index.js supabase:config:list         - Listar configurações salvas');
      logger.info('  node dist/index.js supabase:config:get <nome>   - Obter configuração e testar conexões');
      break;
    }
  }
}

main()
  .catch((e) => {
    const message = e instanceof Error ? e.message : String(e);
    logger.error(`Erro fatal: ${message}`);
    if (e instanceof Error && e.stack) logger.debug(e.stack);
    process.exitCode = 1;
  })
  .finally(async () => {
    if (prismaInstance) {
      try {
        await prismaInstance.$disconnect();
        logger.debug('Conexão Prisma encerrada');
      } catch {
        /* ignore */
      }
    }
    const elapsedMs = Date.now() - startedAt;
    logger.info(
      `Execução finalizada em ${elapsedMs}ms (exit code ${process.exitCode ?? 0}) | Log: ${logger.logFilePath()}`
    );
  });
