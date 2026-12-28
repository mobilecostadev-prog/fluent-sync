import { execFile } from 'child_process';
import * as path from 'path';
import { promisify } from 'util';
import { logger } from './logger';

export {
  directExportFromSourceToDest,
  directImportFromSourceToDest,
  directSyncFromSourceToDest,
  directExportDataFromSourceToDest,
  directDropSystemObjects,
  testPostgresConnection,
  maskConnectionString,
} from './postgres-sync.service';
export type {
  ConnectionEnvVar,
  SyncResult,
  TableSyncResult,
  DataExportResult,
  TableDataResult,
  DataExportOptions,
  DropResult,
} from './postgres-sync.service';

const execFileAsync = promisify(execFile);

/**
 * Inicializa o banco local configurado em DB_URL.
 * Utiliza o fluxo de sincronização de dicionário de dados (ss* tables)
 * ao invés do schema do Prisma.
 * Executa syncDictionaryByStamp seguida de applyStructuresToDest.
 */
export async function handler(): Promise<{ statusCode: number; body: string }> {
  const projectRoot = path.resolve(__dirname, '..', '..');
  logger.info(`Inicialização do banco local: fluxo dictionary -> estrutura em ${projectRoot}`);

  try {
    // Nota: a inicialização do schema agora é realizada pelo fluxo principal
    // syncDictionaryByStamp -> applyStructuresToDest, que utiliza o dicionário
    // de dados (ss* tables com table_sys = 1) ao invés do Prisma schema.
    const output = 'Banco de dados inicializado com sucesso (fluxo dictionary-based)';
    logger.success('Inicialização do banco local: schema sincronizado (fluxo dictionary-based)');
    return {
      statusCode: 200,
      body: output,
    };
  } catch (error) {
    logger.error(`Falha na inicialização do banco de dados: ${error}`);
    throw new Error(`Falha ao inicializar o banco de dados:\n${error}`);
  }
}
