import { Client } from 'pg';

/**
 * Execução assíncrona com um pool de sessões independentes (conexões) ao banco.
 *
 * Cada worker abre sua própria sessão usando `createSession`, retira o próximo
 * item da fila e executa o handler. Isso permite que operações independentes
 * (tabelas, índices, FKs, triggers, procedures, views) sejam aplicadas em
 * paralelo, reduzindo drasticamente o tempo total quando o banco destino tem
 * latência alta (ex.: Supabase remoto).
 */

export interface SessionPoolOptions<T, R> {
  /** Número máximo de sessões simultâneas. Padrão: FLUENT_SYNC_CONCURRENCY ou 10. */
  concurrency?: number;
  /** Fábrica de uma nova sessão já conectada. */
  createSession: () => Promise<Client>;
  /** Handler executado para cada item em uma sessão exclusiva do worker. */
  handler: (item: T, client: Client, index: number) => Promise<R>;
  /** Quando true, para de agendar novos itens após o primeiro erro. */
  stopOnError?: boolean;
}

export interface SessionTaskResult<R> {
  index: number;
  ok: boolean;
  value?: R;
  error?: unknown;
}

const DEFAULT_CONCURRENCY = 10;

export function getSyncConcurrency(override?: number): number {
  const raw =
    override !== undefined && Number.isFinite(override)
      ? override
      : Number(process.env.FLUENT_SYNC_CONCURRENCY ?? DEFAULT_CONCURRENCY);
  if (!Number.isFinite(raw) || raw < 1) return DEFAULT_CONCURRENCY;
  return Math.floor(raw);
}

/**
 * Executa `handler` para todos os itens usando até `concurrency` sessões em
 * paralelo. Os resultados são retornados na ordem original dos itens.
 * Itens não executados por causa de `stopOnError` também recebem resultado
 * `ok: false`.
 */
export async function runWithSessions<T, R>(
  items: T[],
  options: SessionPoolOptions<T, R>
): Promise<SessionTaskResult<R>[]> {
  if (items.length === 0) return [];

  const concurrency = Math.max(
    1,
    Math.min(getSyncConcurrency(options.concurrency), items.length)
  );
  const results: Array<SessionTaskResult<R> | undefined> = new Array(items.length);
  let nextIndex = 0;
  let aborted = false;

  const worker = async (): Promise<void> => {
    const client = await options.createSession();
    try {
      for (;;) {
        if (aborted) return;
        const index = nextIndex;
        nextIndex += 1;
        if (index >= items.length) return;
        try {
          const value = await options.handler(items[index], client, index);
          results[index] = { index, ok: true, value };
        } catch (error) {
          results[index] = { index, ok: false, error };
          if (options.stopOnError) aborted = true;
        }
      }
    } finally {
      try {
        await client.end();
      } catch {
        /* ignore */
      }
    }
  };

  await Promise.all(Array.from({ length: concurrency }, () => worker()));

  return results.map((result, index) => {
    if (result) return result;
    return {
      index,
      ok: false,
      error: new Error('Tarefa não executada: interrompida após erro em outra sessão'),
    };
  });
}

/**
 * Executa `fn` dentro de uma transação na sessão informada. Em caso de erro
 * faz ROLLBACK e repassa o erro.
 */
export async function runInTransaction<T>(client: Client, fn: () => Promise<T>): Promise<T> {
  await client.query('BEGIN');
  try {
    const value = await fn();
    await client.query('COMMIT');
    return value;
  } catch (error) {
    try {
      await client.query('ROLLBACK');
    } catch {
      /* ignore */
    }
    throw error;
  }
}
