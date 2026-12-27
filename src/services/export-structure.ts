import { PrismaClient } from '@prisma/client';
import * as fs from 'fs';
import * as path from 'path';
import { z } from 'zod';
import { logger } from './logger';

let prismaInstance: PrismaClient | null = null;

function getPrisma(): PrismaClient {
  if (!prismaInstance) {
    prismaInstance = new PrismaClient();
  }
  return prismaInstance;
}

const FieldDefinitionSchema = z.object({
  name: z.string(),
  type: z.string(),
  nullable: z.boolean().default(false),
  default: z.any().optional(),
  isPrimaryKey: z.boolean().default(false),
  isUnique: z.boolean().default(false),
  size: z.number().nullable().optional(),
  precision: z.number().nullable().optional(),
  comment: z.string().nullable().optional(),
  order: z.number().default(0),
});

const IndexDefinitionSchema = z.object({
  name: z.string(),
  columns: z.array(z.string()),
  isUnique: z.boolean().default(false),
  condition: z.string().nullable().optional(),
});

const TriggerDefinitionSchema = z.object({
  name: z.string(),
  kind: z.string(),
  statement: z.string(),
  timing: z.enum(['BEFORE', 'AFTER']),
});

const ConstraintDefinitionSchema = z.object({
  name: z.string(),
  type: z.enum(['PRIMARY KEY', 'FOREIGN KEY', 'UNIQUE', 'CHECK']),
  columns: z.array(z.string()),
  referencedTable: z.string().nullable().optional(),
  onUpdate: z.enum(['CASCADE', 'SET NULL', 'NO ACTION']).nullable().optional(),
  onDelete: z.enum(['CASCADE', 'SET NULL', 'NO ACTION']).nullable().optional(),
});

const TableStructureSchema = z.object({
  name: z.string(),
  comment: z.string().nullable().optional(),
  fields: z.array(FieldDefinitionSchema),
  indexes: z.array(IndexDefinitionSchema),
  triggers: z.array(TriggerDefinitionSchema),
  constraints: z.array(ConstraintDefinitionSchema),
});

/**
 * Exporta a estrutura de metadados local (tabelas do Prisma) para export/structure.json.
 */
export async function exportCurrentStructure() {
  logger.info('Exportação local: lendo metadados via Prisma (tabelas, campos, índices, triggers e constraints)');
  const tables = await getPrisma().tableDefinition.findMany({
    include: {
      fields: true,
      indexes: true,
      triggers: true,
      constraints: true,
    },
  });
  logger.info(`Exportação local: ${tables.length} tabela(s) de metadados encontrada(s)`);

  const exportable: any[] = [];

  for (const table of tables) {
    logger.debug(`Exportação local: processando tabela "${table.name}"`);
    const tableData: any = {
      name: table.name,
      comment: table.comment,
      fields: [],
      indexes: [],
      triggers: [],
      constraints: [],
    };

    for (const field of table.fields) {
      tableData.fields.push({
        name: field.name,
        type: field.type,
        nullable: field.nullable,
        default: field.default,
        isPrimaryKey: field.isPrimaryKey,
        isUnique: field.isUnique,
        size: field.size,
        precision: field.precision,
        comment: field.comment,
        order: field.order,
      });
    }

    for (const idx of table.indexes) {
      tableData.indexes.push({
        name: idx.name,
        columns: idx.columns,
        isUnique: idx.isUnique,
        condition: idx.condition,
      });
    }

    for (const trg of table.triggers) {
      tableData.triggers.push({
        name: trg.name,
        kind: trg.kind,
        statement: trg.statement,
        timing: trg.timing,
      });
    }

    for (const con of table.constraints) {
      tableData.constraints.push({
        name: con.name,
        type: con.type,
        columns: con.columns,
        referencedTable: con.referencedTable,
        onUpdate: con.onUpdate,
        onDelete: con.onDelete,
      });
    }

    exportable.push(tableData);
  }

  const exportPath = path.join(process.cwd(), 'export', 'structure.json');
  logger.info(`Exportação local: gravando arquivo ${exportPath}`);
  fs.mkdirSync(path.dirname(exportPath), { recursive: true });
  fs.writeFileSync(exportPath, JSON.stringify(exportable, null, 2));
  logger.success(`Exportação local: arquivo gravado com ${exportable.length} tabela(s)`);

  return {
    success: true,
    message: 'Estrutura exportada com sucesso',
    path: exportPath,
    tables: exportable.length,
  };
}

/**
 * Lê e valida um arquivo exportado por exportCurrentStructure().
 * Aceita tanto um array de tabelas (formato gerado pelo export) quanto { tables: [...] }.
 */
export async function importAndInitializeStructure(jsonPath: string) {
  logger.info(`Validação de estrutura: lendo arquivo ${jsonPath}`);
  const rawData = fs.readFileSync(jsonPath, 'utf-8');
  logger.debug(`Validação de estrutura: ${rawData.length} byte(s) lido(s); interpretando JSON`);
  const structure = JSON.parse(rawData);

  const list = Array.isArray(structure) ? structure : structure?.tables;
  if (!Array.isArray(list)) {
    logger.error('Validação de estrutura: formato inválido');
    throw new Error(
      'Formato inválido: esperado um array de tabelas ou um objeto { "tables": [...] }.'
    );
  }

  logger.info(`Validação de estrutura: validando ${list.length} tabela(s) com Zod`);
  const validated = z.array(TableStructureSchema).parse(list);
  logger.success(`Validação de estrutura: ${validated.length} tabela(s) válida(s)`);

  return { success: true, message: 'Validado', tables: validated };
}
