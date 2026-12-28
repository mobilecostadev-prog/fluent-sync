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
 * Inicializa/atualiza o banco local configurado em DB_URL com o schema do Prisma
 * (tabelas TableDefinition, FieldDefinition, ..., SupabaseConfiguration).
 * Executa `prisma db push --skip-generate`.
 */
export async function handler(): Promise<{ statusCode: number; body: string }> {
  const projectRoot = path.resolve(__dirname, '..', '..');
  const prismaCli = require.resolve('prisma/build/index.js');
  logger.info(`Inicialização do banco local: executando "prisma db push --skip-generate" em ${projectRoot}`);

  try {
    const { stdout, stderr } = await execFileAsync(
      process.execPath,
      [prismaCli, 'db', 'push', '--skip-generate'],
      {
        cwd: projectRoot,
        env: process.env,
        windowsHide: true,
      }
    );

    const output = `${stdout ?? ''}${stderr ?? ''}`.trim();
    logger.success('Inicialização do banco local: schema Prisma sincronizado (prisma db push)');
    return {
      statusCode: 200,
      body: output || 'Banco de dados inicializado com sucesso (prisma db push).',
    };
  } catch (error) {
    const details = error as { stderr?: string; stdout?: string; message?: string };
    const output = [details.stderr, details.stdout, details.message]
      .filter((part): part is string => Boolean(part && String(part).trim()))
      .map((part) => String(part).trim())
      .join('\n');

    logger.error(`Inicialização do banco local: falha ao executar "prisma db push": ${output}`);
    throw new Error(`Falha ao inicializar o banco de dados via "prisma db push":\n${output}`);
  }
}
