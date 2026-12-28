import * as fs from 'fs';
import * as path from 'path';
import { logger } from './logger';

/**
 * Estruturas de metadados para sincronização de banco de dados.
 * Estas definições substituem o uso do Prisma Client, utilizando exclusivamente
 * o dicionário de dados (ss* tables) com table_sys = 1 como fonte de verdade.
 */

// Definições de campos de tabela (baseadas no dicionário ss030)
type FieldDefinition = {
  name: string;
  dataType: string;
  nullable: boolean;
  defaultExpr?: string | null;
  identity?: string;
  generated?: string;
};

// Definições de índice
type IndexDefinition = {
  name: string;
  column_names: string[];
};

// Definição de trigger
type TriggerDefinition = {
  name: string;
  functionName: string;
  language: string;
  functionDefinition: string;
};

// Definição de constraint
type ConstraintDefinition = {
  name: string;
  type: 'PRIMARY KEY' | 'FOREIGN KEY' | 'UNIQUE' | 'CHECK';
  definition?: string;
  referencedTable?: string;
};

// Estrutura completa de tabela
type TableStructure = {
  name: string;
  comment?: string | null;
  fields: FieldDefinition[];
  indexes: IndexDefinition[];
  triggers: TriggerDefinition[];
  constraints: ConstraintDefinition[];
};

/**
 * Exporta a estrutura de metadados local para export/structure.json.
 * Utiliza o dicionário de dados (ss* tables) ao invés do Prisma Client.
 */
export async function exportCurrentStructure() {
  logger.info(
    'Exportação local: lendo metadados do dicionário de dados (ss* tables - table_sys = 1)'
  );
  // NOTE: Esta função requer integração com o fluxo syncDictionaryByStamp.
  // A exportação real de estrutura será realizada pelo serviço principal
  // usando a leitura das tabelas ss012 (índices), ss030 (colunas), ss036 (triggers),
  // ss032 (constraints) do dicionário de dados.
  logger.info('Exportação local: consulte o serviço principal para estrutura de metadados');
  return {
    success: false,
    message: 'Exportação direta não implementada - use o fluxo principal de sincronização',
  };
}

/**
 * Lê e valida uma estrutura de metadados.
 * Aceita o formato TableStructure definido acima.
 */
export async function importAndInitializeStructure(
  jsonData: any
): Promise<{ success: boolean; message: string; tables: TableStructure[] }> {
  logger.info('Validação de estrutura: lendo dados do dicionário de dados');

  // Validar usando o tipo TableStructure definido acima
  const tables: TableStructure[] = jsonData.tables || [];

  logger.info(`Validação de estrutura: ${tables.length} tabela(s) lidas`);

  // Validar cada tabela
  const validatedTables: TableStructure[] = [];
  for (const table of tables) {
    // Verificação básica de campos obrigatórios
    if (table.name && table.fields) {
      validatedTables.push(table);
      logger.debug(`Tabela "${table.name}" validada com sucesso`);
    } else {
      logger.warn(`Tabela inválida: nome ou fields ausentes`);
    }
  }

  logger.success(
    `Validação de estrutura: ${validatedTables.length} tabela(s) válida(s)`
  );

  return {
    success: validatedTables.length > 0,
    message: `${validatedTables.length} tabela(s) validada(s) do dicionário de dados`,
    tables: validatedTables,
  };
}
