import * as fs from 'fs';
import * as path from 'path';

export type LogLevel = 'DEBUG' | 'INFO' | 'SUCCESS' | 'WARN' | 'ERROR';

const LEVEL_PRIORITY: Record<LogLevel, number> = {
  DEBUG: 10,
  INFO: 20,
  SUCCESS: 20,
  WARN: 30,
  ERROR: 40,
};

function resolveLogDir(): string {
  const configured = (process.env.FLUENT_SYNC_LOG_DIR ?? '').trim();
  if (configured) {
    return path.isAbsolute(configured) ? configured : path.resolve(process.cwd(), configured);
  }
  // src/services e dist/services estão ambos a dois níveis da raiz do projeto
  return path.resolve(__dirname, '..', '..', 'logs');
}

function minPriority(): number {
  const configured = (process.env.FLUENT_SYNC_LOG_LEVEL ?? 'info').trim().toLowerCase();
  switch (configured) {
    case 'debug':
      return LEVEL_PRIORITY.DEBUG;
    case 'warn':
      return LEVEL_PRIORITY.WARN;
    case 'error':
      return LEVEL_PRIORITY.ERROR;
    case 'silent':
    case 'off':
      return Infinity;
    default:
      return LEVEL_PRIORITY.INFO;
  }
}

function pad(value: number, size = 2): string {
  return String(value).padStart(size, '0');
}

function dateStamp(date: Date): string {
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}`;
}

function formatTimestamp(date: Date): string {
  return (
    `${dateStamp(date)} ` +
    `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}.${pad(date.getMilliseconds(), 3)}`
  );
}

export function getLogDir(): string {
  return resolveLogDir();
}

/**
 * Caminho do arquivo de log do dia (um arquivo por dia, com append).
 */
export function getLogFilePath(date: Date = new Date()): string {
  return path.join(resolveLogDir(), `fluent-sync-${dateStamp(date)}.log`);
}

let fileWriteErrorLogged = false;

function appendToFile(line: string): void {
  try {
    fs.mkdirSync(resolveLogDir(), { recursive: true });
    fs.appendFileSync(getLogFilePath(), line + '\n', 'utf8');
  } catch (error) {
    if (!fileWriteErrorLogged) {
      fileWriteErrorLogged = true;
      console.error(
        `[logger] Falha ao gravar log em ${resolveLogDir()}: ${error instanceof Error ? error.message : String(error)}`
      );
    }
  }
}

function log(level: LogLevel, message: string): void {
  if (LEVEL_PRIORITY[level] < minPriority()) return;

  const line = `[${formatTimestamp(new Date())}] [${level}] ${message}`;
  appendToFile(line);

  if (level === 'WARN' || level === 'ERROR') {
    console.error(line);
  } else {
    console.log(line);
  }
}

export const logger = {
  debug: (message: string): void => log('DEBUG', message),
  info: (message: string): void => log('INFO', message),
  success: (message: string): void => log('SUCCESS', message),
  warn: (message: string): void => log('WARN', message),
  error: (message: string): void => log('ERROR', message),
  logFilePath: (): string => getLogFilePath(),
};
