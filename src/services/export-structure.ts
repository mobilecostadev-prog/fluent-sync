import { logger } from './logger';

// Tipos auxiliares para validação de estrutura de metadados.
// NOTA: este arquivo é um placeholder. A exportação/importação real de estrutura
// é feita pelo fluxo principal (postgres-sync.service.ts), que lê o dicionário
// de dados (ss* tables) diretamente do banco fonte.

type FieldDefinition = {
  name: string;
  dataType: string;
  nullable: boolean;
  defaultExpr?: string | null;
  identity?: string;
  generated?: string;
};

type IndexDefinition = {
  name: string;
  column_names: string[];
};

type TriggerDefinition = {
  name: string;
  functionName: string;
  language: string;
  functionDefinition: string;
};

type ConstraintDefinition = {
  name: string;
  type: 'PRIMARY KEY' | 'FOREIGN KEY' | 'UNIQUE' | 'CHECK';
  definition?: string;
  referencedTable?: string;
};

type TableStructure = {
  name: string;
  comment?: string | null;
  fields: FieldDefinition[];
  indexes: IndexDefinition[];
  triggers: TriggerDefinition[];
  constraints: ConstraintDefinition[];
};

/**
 * Exporta a estrutura de metadados local.
 * Placeholder: a exportação real é realizada pelo fluxo principal de sincronização
 * (postgres-sync.service.ts), que lê o dicionário de dados (ss* tables) do banco fonte.
 */
export async function exportCurrentStructure() {
  logger.info(
    'Exportação de estrutura: não implementada diretamente — use o fluxo principal de sincronização'
  );
  return {
    success: false,
    message:
      'Exportação direta não implementada — use o fluxo principal de sincronização (sync:supabase)',
  };
}

/**
 * Lê e valida uma estrutura de metadados informada em JSON.
 * Aceita o formato TableStructure definido acima.
 */
export async function importAndInitializeStructure(
  jsonData: any
): Promise<{ success: boolean; message: string; tables: TableStructure[] }> {
  logger.info('Validação de estrutura: lendo dados informados');

  const tables: TableStructure[] = jsonData?.tables || [];

  logger.info(`Validação de estrutura: ${tables.length} tabela(s) lida(s)`);

  const validatedTables: TableStructure[] = [];
  for (const table of tables) {
    if (table?.name && table?.fields) {
      validatedTables.push(table);
      logger.debug(`Tabela "${table.name}" validada com sucesso`);
    } else {
      logger.warn('Tabela inválida: nome ou fields ausentes');
    }
  }

  logger.success(
    `Validação de estrutura: ${validatedTables.length} tabela(s) válida(s)`
  );

  return {
    success: validatedTables.length > 0,
    message: `${validatedTables.length} tabela(s) validada(s)`,
    tables: validatedTables,
  };
}
