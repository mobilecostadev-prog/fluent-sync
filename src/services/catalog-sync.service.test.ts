import {
  translateMacros,
  translateViewSql,
  physicalNameByModo,
  parseSequenceStart,
} from './catalog-sync.service';

const companyCode = '0000';
const branchMasked = '001';

const makeCtx = (overrides: Partial<Parameters<typeof translateMacros>[1]> = {}) => ({
  modo: 0,
  companyCode,
  branchMasked,
  tableAliasToPhysical: new Map<string, string>([['A001', 'a0010000001']]),
  procAliasToPhysical: new Map<string, string>([['ROTINA_X', 'rotina_x']]),
  ...overrides,
});

const makeViewCtx = (overrides: Partial<Parameters<typeof translateViewSql>[1]> = {}) => ({
  viewModo: 0,
  companyCode,
  branchMasked,
  tableInfo: new Map<string, { physical: string; modo: number }>([
    ['A001', { physical: 'a0010000001', modo: 0 }],
  ]),
  procInfo: new Map<string, { physical: string; modo: number }>([
    ['ROTINA_X', { physical: 'rotina_x', modo: 0 }],
  ]),
  ...overrides,
});

describe('physicalNameByModo', () => {
  it('modo 0 retorna lower(nome)', () => {
    expect(physicalNameByModo('A001', 0)).toBe('a001');
  });

  it('modo 1 retorna lower(nome) + companyCode + 000', () => {
    expect(physicalNameByModo('A001', 1)).toBe('a0010000000');
  });

  it('modo 2 retorna lower(nome) + companyCode + branchMasked', () => {
    expect(physicalNameByModo('A001', 2)).toBe('a0010000001');
  });

  it('nome vazio em modo 0 retorna string vazia', () => {
    expect(physicalNameByModo('', 0)).toBe('');
  });
});

describe('parseSequenceStart', () => {
  it('numero inteiro', () => {
    expect(parseSequenceStart('1')).toBe(1n);
    expect(parseSequenceStart(42)).toBe(42n);
  });

  it('decimal trunca a parte fracionaria', () => {
    expect(parseSequenceStart('1.999')).toBe(1n);
    expect(parseSequenceStart('10.9')).toBe(10n);
  });

  it('valor vazio ou invalido retorna 1', () => {
    expect(parseSequenceStart('')).toBe(1n);
    expect(parseSequenceStart(undefined)).toBe(1n);
    expect(parseSequenceStart('abc')).toBe(1n);
  });
});

describe('translateMacros', () => {
  it('substitui ALIAS####??? pelo nome fisico da rotina', () => {
    const { sql, error } = translateMacros(
      'select ROTINA_X####???()',
      makeCtx()
    );
    expect(error).toBe(false);
    expect(sql).toBe('select rotina_x()');
  });

  it('substitui ALIAS####000 pelo nome fisico da rotina', () => {
    const { sql, error } = translateMacros(
      'select ROTINA_X####000()',
      makeCtx()
    );
    expect(error).toBe(false);
    expect(sql).toBe('select rotina_x()');
  });

  it('substitui #### pelo codigo da empresa', () => {
    const { sql, error } = translateMacros('select #### from t', makeCtx());
    expect(error).toBe(false);
    expect(sql).toBe('select 0000 from t');
  });

  it('substitui ??? pela mascara da filial apenas no modo 2', () => {
    const ctx2 = makeCtx({ modo: 2 });
    const { sql: sql2, error: err2 } = translateMacros('select ???', ctx2);
    expect(err2).toBe(false);
    expect(sql2).toBe('select 001');

    const ctx0 = makeCtx({ modo: 0 });
    const { sql: sql0, error: err0 } = translateMacros('select ???', ctx0);
    expect(err0).toBe(false);
    expect(sql0).toBe('select ???');
  });

  it('substitui [(ALIAS)] pelo nome fisico da tabela', () => {
    const { sql, error } = translateMacros(
      'select * from [(A001)]',
      makeCtx()
    );
    expect(error).toBe(false);
    expect(sql).toBe('select * from a0010000001');
  });

  it('rotina nao resolvida gera error=true e sentinela ERROR_COMPILE', () => {
    const { sql, error } = translateMacros(
      'select DESCONHECIDA####???()',
      makeCtx()
    );
    expect(error).toBe(true);
    expect(sql).toContain('DESCONHECIDA<#$%^>');
  });

  it('translateMacros nao protege literais entre aspas (comportamento real)', () => {
    const { sql, error } = translateMacros("select '#### ??? [(A001)]'", makeCtx());
    expect(error).toBe(false);
    // translateMacros nao usa mapOutsideSqlLiterals: substitui dentro de aspas
    expect(sql).toBe("select '0000 ??? a0010000001'");
  });
});

describe('translateViewSql', () => {
  it('substitui ALIAS####??? antes de parenteses', () => {
    const { sql, error } = translateViewSql(
      'select ROTINA_X####???(1)',
      makeViewCtx()
    );
    expect(error).toBe(false);
    expect(sql).toBe('select rotina_x(1)');
  });

  it('substitui ALIAS####000 antes de parenteses', () => {
    const { sql, error } = translateViewSql(
      'select ROTINA_X####000(1)',
      makeViewCtx()
    );
    expect(error).toBe(false);
    expect(sql).toBe('select rotina_x(1)');
  });

  it('??? vira 000 em modo diferente de 2', () => {
    const { sql, error } = translateViewSql(
      'select ???',
      makeViewCtx({ viewModo: 0 })
    );
    expect(error).toBe(false);
    expect(sql).toBe('select 000');
  });

  it('??? vira mascara da filial em modo 2', () => {
    const { sql, error } = translateViewSql(
      'select ???',
      makeViewCtx({ viewModo: 2 })
    );
    expect(error).toBe(false);
    expect(sql).toBe('select 001');
  });

  it('modo 0: [(ALIAS)] vira lower(nome) sem sufixo', () => {
    const { sql, error } = translateViewSql(
      'select * from [(A001)]',
      makeViewCtx()
    );
    expect(error).toBe(false);
    expect(sql).toBe('select * from a001');
  });

  it('tabela modo 1: [(ALIAS)] vira lower(nome) + companyCode + 000', () => {
    const { sql, error } = translateViewSql(
      'select * from [(A001)]',
      makeViewCtx({
        tableInfo: new Map<string, { physical: string; modo: number }>([
          ['A001', { physical: 'a0010000000', modo: 1 }],
        ]),
      })
    );
    expect(error).toBe(false);
    expect(sql).toBe('select * from a0010000000');
  });

  it('tabela modo 2: [(ALIAS)] vira lower(nome) + companyCode + branchMasked', () => {
    const { sql, error } = translateViewSql(
      'select * from [(A001)]',
      makeViewCtx({
        viewModo: 2,
        tableInfo: new Map<string, { physical: string; modo: number }>([
          ['A001', { physical: 'a0010000001', modo: 2 }],
        ]),
      })
    );
    expect(error).toBe(false);
    expect(sql).toBe('select * from a0010000001');
  });

  it('rotina nao resolvida gera error=true; #### vira companyCode', () => {
    const { sql, error } = translateViewSql(
      'select DESCONHECIDA####???(1)',
      makeViewCtx()
    );
    expect(error).toBe(true);
    expect(sql).toBe('select DESCONHECIDA0000000(1)');
  });

  it('nao altera literais entre aspas simples', () => {
    const { sql, error } = translateViewSql(
      "select '#### ??? [(A001)]'",
      makeViewCtx()
    );
    expect(error).toBe(false);
    expect(sql).toBe("select '#### ??? [(A001)]'");
  });
});
