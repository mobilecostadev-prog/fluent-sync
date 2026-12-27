import { PrismaClient } from '@prisma/client';
import { maskConnectionString, testConnectionUrl } from './postgres-sync.service';
import { logger } from './logger';

let prismaInstance: PrismaClient | null = null;

// Criação tardia: comandos que não usam Prisma (ex.: sync via pg) funcionam mesmo sem DB_URL
function getPrisma(): PrismaClient {
  if (!prismaInstance) {
    prismaInstance = new PrismaClient();
  }
  return prismaInstance;
}

function toMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function isPostgresUrl(value: string): boolean {
  try {
    const url = new URL(value.trim().replace(/^["']|["']$/g, ''));
    return url.protocol === 'postgres:' || url.protocol === 'postgresql:';
  } catch {
    return false;
  }
}

async function configurationTableExists(): Promise<boolean> {
  const rows = await getPrisma().$queryRaw<
    Array<{ reg: string | null }>
  >`SELECT to_regclass('"SupabaseConfiguration"')::text AS reg`;
  return Boolean(rows[0]?.reg);
}

/**
 * Verifica se a tabela de configurações existe (criada pelo Prisma) e lista as configurações salvas.
 */
async function setupSupabaseConfiguration(): Promise<void> {
  logger.info('Configuração Supabase: verificando tabela "SupabaseConfiguration" no banco local (DB_URL)');

  if (!(await configurationTableExists())) {
    const message =
      'A tabela "SupabaseConfiguration" não existe no banco local (DB_URL). ' +
      'Execute "npm run prisma:push" (ou "npx prisma db push") para criar as tabelas do Prisma e tente novamente.';
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }

  logger.success('Configuração Supabase: tabela "SupabaseConfiguration" encontrada');

  logger.info('Configuração Supabase: listando configurações salvas');
  const configs = await getPrisma().supabaseConfiguration.findMany({
    orderBy: { name: 'asc' },
  });
  logger.info(`Configuração Supabase: ${configs.length} configuração(ões) salva(s)`);

  configs.forEach((cfg, index) => {
    logger.info(`  ${index + 1}. ${cfg.name}`);
    logger.info(`     Fonte: ${maskConnectionString(cfg.source_url)}`);
    logger.info(`     Destino: ${maskConnectionString(cfg.destination_url)}`);
  });

  if (configs.length === 0) {
    logger.info('Nenhuma configuração salva ainda.');
    logger.info(
      'Use o comando "supabase:config:add <nome> <url_fonte> <url_destino>" para adicionar uma nova configuração.'
    );
  }
}

/**
 * Adicionar nova configuração do Supabase
 * @param name Nome da configuração
 * @param sourceUrl URL do banco fonte
 * @param destUrl URL do banco destino
 */
async function addSupabaseConfiguration(
  name: string,
  sourceUrl: string,
  destUrl: string
): Promise<void> {
  logger.info(`Configuração Supabase: adicionando configuração "${name}"`);
  logger.debug('Configuração Supabase: validando nome e URLs de conexão');

  const trimmedName = name.trim();
  if (!trimmedName) {
    const message = 'O nome da configuração é obrigatório.';
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }
  if (!sourceUrl || !destUrl) {
    const message = 'URLs de conexão são obrigatórias';
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }
  if (!isPostgresUrl(sourceUrl)) {
    const message = 'URL de origem inválida. Use o formato postgresql://usuario:senha@host:porta/banco';
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }
  if (!isPostgresUrl(destUrl)) {
    const message = 'URL de destino inválida. Use o formato postgresql://usuario:senha@host:porta/banco';
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }

  try {
    logger.info('Configuração Supabase: gravando no banco local (Prisma)');
    const config = await getPrisma().supabaseConfiguration.create({
      data: {
        name: trimmedName,
        source_url: sourceUrl.trim(),
        destination_url: destUrl.trim(),
      },
    });

    logger.success('Configuração salva com sucesso!');
    logger.info(`   Nome: ${config.name}`);
    logger.info(`   Fonte: ${maskConnectionString(config.source_url)}`);
    logger.info(`   Destino: ${maskConnectionString(config.destination_url)}`);
  } catch (error: unknown) {
    if ((error as { code?: string }).code === 'P2002') {
      const message = `Já existe uma configuração com o nome "${trimmedName}".`;
      logger.error(`Configuração Supabase: ${message}`);
      throw new Error(message);
    }
    const message = `Erro ao salvar configuração: ${toMessage(error)}`;
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }
}

/**
 * Remover configuração do Supabase
 * @param name Nome da configuração a remover
 */
async function removeSupabaseConfiguration(name: string): Promise<void> {
  logger.info(`Configuração Supabase: removendo configuração "${name}"`);
  try {
    const config = await getPrisma().supabaseConfiguration.delete({
      where: { name },
    });

    logger.success('Configuração removida com sucesso!');
    logger.info(`   Nome: ${config.name}`);
  } catch (error: unknown) {
    if ((error as { code?: string }).code === 'P2025') {
      const message = `Configuração "${name}" não encontrada.`;
      logger.error(`Configuração Supabase: ${message}`);
      throw new Error(message);
    }
    const message = `Erro ao remover configuração: ${toMessage(error)}`;
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }
}

/**
 * Listar todas as configurações salvas
 */
async function listSupabaseConfigurations(): Promise<void> {
  logger.info('Configuração Supabase: listando configurações salvas');
  const configs = await getPrisma().supabaseConfiguration.findMany({
    orderBy: { name: 'asc' },
  });

  logger.info(`Configuração Supabase: ${configs.length} configuração(ões) encontrada(s)`);

  if (configs.length === 0) {
    logger.info('Nenhuma configuração salva.');
    return;
  }

  configs.forEach((cfg, index) => {
    logger.info(`  ${index + 1}. ${cfg.name}`);
    logger.info(`     Fonte: ${maskConnectionString(cfg.source_url)}`);
    logger.info(`     Destino: ${maskConnectionString(cfg.destination_url)}`);
  });
}

/**
 * Obter configuração específica + testar conexões (senhas mascaradas no output)
 * @param name Nome da configuração
 */
async function getSupabaseConfiguration(name: string): Promise<void> {
  logger.info(`Configuração Supabase: consultando configuração "${name}"`);
  const config = await getPrisma().supabaseConfiguration.findUnique({
    where: { name },
  });

  if (!config) {
    const message = `Configuração "${name}" não encontrada`;
    logger.error(`Configuração Supabase: ${message}`);
    throw new Error(message);
  }

  logger.info(`Configuração: ${config.name}`);
  logger.info(`   Fonte: ${maskConnectionString(config.source_url)}`);
  logger.info(`   Destino: ${maskConnectionString(config.destination_url)}`);

  logger.info('Configuração Supabase: testando conexão com a fonte');
  const sourceTest = await testConnectionUrl(config.source_url);
  if (sourceTest.ok) {
    logger.success('   Conexão source: OK');
  } else {
    logger.error(`   Conexão source: ${sourceTest.error ?? 'falha na conexão'}`);
    process.exitCode = 1;
  }

  logger.info('Configuração Supabase: testando conexão com o destino');
  const destTest = await testConnectionUrl(config.destination_url);
  if (destTest.ok) {
    logger.success('   Conexão destino: OK');
  } else {
    logger.error(`   Conexão destino: ${destTest.error ?? 'falha na conexão'}`);
    process.exitCode = 1;
  }
}

export {
  setupSupabaseConfiguration,
  addSupabaseConfiguration,
  removeSupabaseConfiguration,
  listSupabaseConfigurations,
  getSupabaseConfiguration,
};
